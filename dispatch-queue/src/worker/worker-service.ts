import { randomUUID } from 'node:crypto';
import { jsonClient, parseAddr, type JsonClient, type JsonResponse } from '../common/protocol.js';
import { sleepUnlessAborted, waitWithin } from '../common/lifecycle.js';

export interface WorkerOptions {
  name?: string;
  queueAddr: { host: string; port: number };
  receiverAddr: { host: string; port: number };
  workerId?: string;
  pollMs?: number;
  leaseMs?: number;
  nodeFilter?: string;
  /** 领取后、写入前的延迟，模拟旧版卡在执行途中（夹具）。 */
  preWriteDelayMs?: number;
  /** 写入成功后立即硬退出、不汇报（夹具）。 */
  crashAfterWrite?: boolean;
  /** 写入成功后、汇报前的延迟（夹具，用于在“已写入未汇报”窗口内停止实例）。 */
  afterWriteDelayMs?: number;
  /** 停止续租，制造租约超时换手（夹具）。 */
  disableHeartbeat?: boolean;
  /** 处理一条（或发现无任务）后退出（夹具）。 */
  oneshot?: boolean;
  log?: (line: string) => void;
}

/**
 * 工作进程角色（可在宿主的同一事件循环中运行多套，彼此隔离）。
 *
 * 停止语义：stop() 立即 abort 内部 AbortController，
 *   - 休眠/延迟被立刻打断；
 *   - 到队列/接收端的在途请求立即 reject（即使对端一直不响应）；
 *   - 关闭两条连接，之后迟到的响应不会触发写入或汇报。
 * 整个过程有界（正常 < 800ms），远低于 1 秒要求。
 */
export class WorkerService {
  readonly workerId: string;
  private readonly opts: Required<Omit<WorkerOptions, 'name' | 'workerId'>> & {
    name: string;
    workerId: string;
  };
  private queue: JsonClient | null = null;
  private receiver: JsonClient | null = null;
  private keepAlive: NodeJS.Timeout | null = null;
  private heartbeat: NodeJS.Timeout | null = null;
  private abort = new AbortController();
  private loopPromise: Promise<void> | null = null;
  private started = false;
  private stopping = false;
  private stopPromise: Promise<void> | null = null;

  constructor(options: WorkerOptions) {
    const workerId = options.workerId ?? `worker-${randomUUID().slice(0, 8)}`;
    this.workerId = workerId;
    this.opts = {
      name: options.name ?? workerId,
      queueAddr: options.queueAddr,
      receiverAddr: options.receiverAddr,
      workerId,
      pollMs: options.pollMs ?? 200,
      leaseMs: options.leaseMs ?? 10000,
      nodeFilter: options.nodeFilter ?? '',
      preWriteDelayMs: options.preWriteDelayMs ?? 0,
      crashAfterWrite: options.crashAfterWrite ?? false,
      afterWriteDelayMs: options.afterWriteDelayMs ?? 0,
      disableHeartbeat: options.disableHeartbeat ?? false,
      oneshot: options.oneshot ?? false,
      log: options.log ?? ((line) => console.log(line)),
    };
  }

  get isRunning(): boolean {
    return this.started && !this.stopping;
  }

  start(): void {
    if (this.started) throw new Error(`worker ${this.workerId} 已启动`);
    this.started = true;
    this.stopping = false;
    this.stopPromise = null;
    this.abort = new AbortController();
    this.queue = jsonClient(this.opts.queueAddr.host, this.opts.queueAddr.port);
    this.receiver = jsonClient(this.opts.receiverAddr.host, this.opts.receiverAddr.port);
    // 非 ONESHOT 模式下保持角色存活：空队列轮询的定时器会被 unref，
    // 没有任务时不能自行退出，需要一个被引用的保活句柄。
    this.keepAlive = this.opts.oneshot ? null : setInterval(() => undefined, 60_000);
    this.opts.log(
      `[${this.workerId}] 启动 queue=${this.opts.queueAddr.host}:${this.opts.queueAddr.port} ` +
        `receiver=${this.opts.receiverAddr.host}:${this.opts.receiverAddr.port}` +
        `${this.opts.nodeFilter ? ` node=${this.opts.nodeFilter}` : ''}` +
        `${this.opts.crashAfterWrite ? ' CRASH_AFTER_WRITE' : ''}`,
    );
    const signal = this.abort.signal;
    this.loopPromise = this.loop(signal)
      .catch((err: unknown) => {
        if (!signal.aborted) this.opts.log(`[${this.workerId}] 致命错误: ${String(err)}`);
      })
      .finally(() => this.dispose());
  }

  /** 等待角色自然结束（ONESHOT 完成或致命错误）；常驻角色会一直等待。 */
  wait(): Promise<void> {
    return this.loopPromise ?? Promise.resolve();
  }

  stop(): Promise<void> {
    if (!this.stopPromise) this.stopPromise = this.doStop();
    return this.stopPromise;
  }

  private async doStop(): Promise<void> {
    this.stopping = true;
    if (this.heartbeat) {
      clearInterval(this.heartbeat);
      this.heartbeat = null;
    }
    this.abort.abort();
    this.queue?.close();
    this.receiver?.close();
    if (this.keepAlive) {
      clearInterval(this.keepAlive);
      this.keepAlive = null;
    }
    if (this.loopPromise) await waitWithin(this.loopPromise, 800);
    this.dispose();
    this.started = false;
  }

  private dispose(): void {
    if (this.heartbeat) {
      clearInterval(this.heartbeat);
      this.heartbeat = null;
    }
    if (this.keepAlive) {
      clearInterval(this.keepAlive);
      this.keepAlive = null;
    }
    this.queue?.close();
    this.receiver?.close();
    this.queue = null;
    this.receiver = null;
  }

  /** 请求与 abort 竞争：对端永不响应时，停止也能立即让在途请求失败。 */
  private request(client: JsonClient | null, req: Record<string, unknown>, signal: AbortSignal): Promise<JsonResponse> {
    if (!client) return Promise.reject(new Error('client-closed'));
    const pending = client.request<JsonResponse>(req as never);
    if (signal.aborted) return Promise.reject(new Error('worker-stopped'));
    return new Promise<JsonResponse>((resolve, reject) => {
      let done = false;
      const onAbort = (): void => {
        if (done) return;
        done = true;
        reject(new Error('worker-stopped'));
      };
      signal.addEventListener('abort', onAbort, { once: true });
      pending.then(
        (res) => {
          if (done) return; // 已停止：迟到的响应一律丢弃
          done = true;
          signal.removeEventListener('abort', onAbort);
          resolve(res);
        },
        (err: unknown) => {
          if (done) return;
          done = true;
          signal.removeEventListener('abort', onAbort);
          reject(err);
        },
      );
    });
  }

  private async loop(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      let claim: JsonResponse;
      try {
        claim = await this.request(
          this.queue,
          { op: 'claim', workerId: this.workerId, ...(this.opts.nodeFilter ? { node: this.opts.nodeFilter } : {}) },
          signal,
        );
      } catch (err) {
        if (signal.aborted) return;
        this.opts.log(`[${this.workerId}] 领取失败（队列可能正在重启），稍后重试: ${(err as Error).message}`);
        if (!(await sleepUnlessAborted(this.opts.pollMs * 5, signal))) return;
        continue;
      }

      if (!claim.ok || !claim.claimed) {
        if (this.opts.oneshot) {
          this.opts.log(`[${this.workerId}] ONESHOT：当前没有可领取任务，退出`);
          return;
        }
        if (!(await sleepUnlessAborted(this.opts.pollMs, signal))) return;
        continue;
      }

      const node = String(claim.node);
      const version = Number(claim.version);
      const leaseToken = String(claim.leaseToken);
      this.opts.log(`[${this.workerId}] 领取 ${node}@v${version} attempt=${String(claim.attempt)}`);

      // 执行期间定期续租；换手后旧持有者的心跳会被队列拒绝。
      // DISABLE_HEARTBEAT 模拟进程卡死/停止续租，租约到期后任务可被其他进程接手。
      if (!this.opts.disableHeartbeat) {
        this.heartbeat = setInterval(() => {
          if (signal.aborted) return;
          void this.request(this.queue, { op: 'heartbeat', workerId: this.workerId, leaseToken }, signal)
            .then((res) => {
              if (res.ok && res.renewed === false) {
                this.opts.log(`[${this.workerId}] 心跳被拒，已失去 ${node}@v${version} 的租约`);
              }
            })
            .catch(() => undefined);
        }, Math.max(100, Math.floor(this.opts.leaseMs / 3)));
        this.heartbeat.unref();
      }

      if (this.opts.preWriteDelayMs > 0) {
        this.opts.log(`[${this.workerId}] 按夹具延迟 ${this.opts.preWriteDelayMs}ms 后再写入 ${node}@v${version}`);
        if (!(await sleepUnlessAborted(this.opts.preWriteDelayMs, signal))) return;
      }

      // 停止后绝不能再写入或汇报（旧实例的迟到动作不得落地）。
      if (signal.aborted) return;

      let writeRes: JsonResponse;
      try {
        writeRes = await this.request(
          this.receiver,
          { op: 'write', node, version, config: claim.config, workerId: this.workerId },
          signal,
        );
      } catch (err) {
        this.clearHeartbeat();
        if (signal.aborted) return;
        this.opts.log(
          `[${this.workerId}] 接收端写入异常 ${node}@v${version}: ${(err as Error).message}，汇报 failed 等待重试`,
        );
        await this.safeReport(leaseToken, node, version, 'failed', signal);
        if (this.opts.oneshot) return;
        continue;
      }
      this.clearHeartbeat();
      if (signal.aborted) return;

      if (this.opts.crashAfterWrite) {
        this.opts.log(`[${this.workerId}] 夹具：写入 ${node}@v${version} 成功后硬退出（不汇报）`);
        process.exit(42);
      }

      // 接收端是防回退权威：以它的 becameEffective 决定汇报口径。
      const outcome = writeRes.becameEffective ? 'effective' : 'stale';
      this.opts.log(
        `[${this.workerId}] 写入完成 ${node}@v${version} becameEffective=${String(writeRes.becameEffective)} ` +
          `duplicate=${String(writeRes.duplicate)} current=v${String(writeRes.currentEffectiveVersion)} → 汇报 ${outcome}`,
      );
      if (this.opts.afterWriteDelayMs > 0) {
        this.opts.log(
          `[${this.workerId}] 按夹具延迟 ${this.opts.afterWriteDelayMs}ms 后汇报 ${node}@v${version}`,
        );
        if (!(await sleepUnlessAborted(this.opts.afterWriteDelayMs, signal))) return;
        // 停止后绝不能再汇报（旧实例的迟到动作不落地）。
        if (signal.aborted) return;
      }
      const reported = await this.safeReport(leaseToken, node, version, outcome, signal);
      if (reported?.accepted === false) {
        this.opts.log(
          `[${this.workerId}] 汇报被队列拒绝（${String(reported.reason)}），本轮执行交由当前领取者确认`,
        );
      }

      if (this.opts.oneshot) return;
    }
  }

  private clearHeartbeat(): void {
    if (this.heartbeat) {
      clearInterval(this.heartbeat);
      this.heartbeat = null;
    }
  }

  private async safeReport(
    leaseToken: string,
    node: string,
    version: number,
    outcome: 'effective' | 'stale' | 'failed',
    signal: AbortSignal,
  ): Promise<JsonResponse | null> {
    if (signal.aborted) return null;
    try {
      return await this.request(
        this.queue,
        { op: 'report', workerId: this.workerId, leaseToken, node, version, outcome },
        signal,
      );
    } catch (err) {
      if (signal.aborted) return null;
      // 汇报网络失败时不反复重试：租约超时/重启补查会依据接收端留痕兜底结案。
      this.opts.log(`[${this.workerId}] 汇报 ${node}@v${version} 网络失败: ${(err as Error).message}（依赖补查兜底）`);
      return null;
    }
  }
}

export function parseWorkerEnv(env: NodeJS.ProcessEnv): WorkerOptions {
  const queueAddr = parseAddr(env.QUEUE_ADDR ?? '127.0.0.1:7100');
  const receiverAddr = parseAddr(env.RECEIVER_ADDR ?? '127.0.0.1:7101');
  return {
    queueAddr,
    receiverAddr,
    workerId: env.WORKER_ID,
    pollMs: Number(env.POLL_MS ?? 200),
    leaseMs: Number(env.LEASE_MS ?? 10000),
    nodeFilter: env.NODE_FILTER,
    preWriteDelayMs: Number(env.PRE_WRITE_DELAY_MS ?? 0),
    crashAfterWrite: env.CRASH_AFTER_WRITE === '1',
    afterWriteDelayMs: Number(env.AFTER_WRITE_DELAY_MS ?? 0),
    disableHeartbeat: env.DISABLE_HEARTBEAT === '1',
    oneshot: env.ONESHOT === '1',
  };
}
