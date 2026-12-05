import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { QueueStore, type ReceiverProbe } from './queue-store.js';
import {
  startJsonServer,
  reconnectingClient,
  sendJson,
  type JsonRequest,
  type JsonResponse,
  type JsonServer,
} from '../common/protocol.js';
import { waitWithin } from '../common/lifecycle.js';

export interface QueueServiceOptions {
  /** 实例标识，仅用于日志（host 中即发布组名）。 */
  name?: string;
  /** 端口；传 0 表示自动选择，启动后通过 boundPort 读取实际端口。 */
  port: number;
  host?: string;
  dbPath: string;
  receiverAddr: { host: string; port: number };
  leaseMs?: number;
  sweepMs?: number;
  log?: (line: string) => void;
  /** 收到 TCP shutdown 后由调用方决定如何收尾（独立进程退出 / 停整组）。 */
  onShutdown?: () => void;
}

/**
 * 队列服务（可在一个 Node.js 进程内创建多个实例）。
 *
 * 启停约定：
 *   - start() 绑定监听；ready 由调用方（独立进程 / host）打印，二者均可等待；
 *   - stop() 幂等：先关闭到接收端的连接（挂起的 probe 立即失败），
 *     再停止接收新请求、销毁连接、打断在途补查，最后关闭 SQLite；
 *     全过程有界（正常路径 < 600ms），已发出但无响应的请求不会拖住停止。
 *   - 停止开始后，任何稍后才返回的 probe 结果都会被丢弃（不写库、不结案）。
 *   - 停止后不再执行任何 handler，迟到结果也不会写回。
 */
export class QueueService {
  readonly name: string;
  readonly host: string;
  readonly port: number;
  private readonly opts: Required<Omit<QueueServiceOptions, 'name' | 'host' | 'onShutdown'>> & {
    name: string;
    host: string;
  };
  /** 收到 TCP shutdown 时的回调；独立进程在此退出，host 可用来停整组。 */
  onShutdown?: () => void;
  private store: QueueStore | null = null;
  private receiver: ReturnType<typeof reconnectingClient> | null = null;
  private server: JsonServer | null = null;
  private boundPortValue: number | null = null;
  private sweepTimer: NodeJS.Timeout | null = null;
  private reconcileInFlight: Promise<void> | null = null;
  private readonly inflight = new Set<Promise<unknown>>();
  private started = false;
  private stopping = false;
  private stopPromise: Promise<void> | null = null;

  constructor(options: QueueServiceOptions) {
    this.name = options.name ?? 'queue';
    this.port = options.port;
    this.host = options.host ?? '127.0.0.1';
    this.opts = {
      name: this.name,
      host: this.host,
      port: this.port,
      dbPath: options.dbPath,
      receiverAddr: options.receiverAddr,
      leaseMs: options.leaseMs ?? 10000,
      sweepMs: options.sweepMs ?? 5000,
      log: options.log ?? ((line) => console.log(line)),
    };
    this.onShutdown = options.onShutdown;
  }

  /** 实际监听端口（port=0 自动选择时尤其有用）。 */
  get boundPort(): number {
    if (this.boundPortValue !== null) return this.boundPortValue;
    const addr = this.server?.server.address();
    return typeof addr === 'object' && addr !== null ? addr.port : this.port;
  }

  get isRunning(): boolean {
    return this.started && !this.stopping;
  }

  async start(): Promise<void> {
    if (this.started) throw new Error(`队列实例 ${this.name} 已启动`);
    const { dbPath, receiverAddr, leaseMs, sweepMs, port, host } = this.opts;
    mkdirSync(dirname(dbPath), { recursive: true });
    this.started = false;
    this.stopping = false;
    this.stopPromise = null;
    this.boundPortValue = null;
    this.store = new QueueStore(dbPath);
    this.receiver = reconnectingClient(receiverAddr.host, receiverAddr.port);
    this.server = startJsonServer((req, socket) => this.handle(req, socket));
    await this.server.listen(port, host);
    this.boundPortValue = this.boundPort;
    this.started = true;
    this.opts.log(
      `[queue:${this.name}] 队列服务已启动 ${host}:${this.boundPort} db=${dbPath} ` +
        `receiver=${receiverAddr.host}:${receiverAddr.port} lease=${leaseMs}ms sweep=${sweepMs}ms`,
    );
    // 启动补查不阻塞就绪；补查自身有界，且 stop() 会打断挂起的 probe。
    this.spawnReconcile('startup');
    this.sweepTimer = setInterval(() => this.spawnReconcile('periodic'), sweepMs);
    this.sweepTimer.unref();
  }

  /** 停止实例。幂等、可并发调用，正常路径 1 秒内完成。 */
  stop(): Promise<void> {
    if (!this.stopPromise) this.stopPromise = this.doStop();
    return this.stopPromise;
  }

  private async doStop(): Promise<void> {
    this.stopping = true;
    if (this.sweepTimer) {
      clearInterval(this.sweepTimer);
      this.sweepTimer = null;
    }
    // 先断开到接收端的连接：挂起的 probe 立即 reject，补查不再触碰数据库。
    this.receiver?.close();
    this.receiver = null;
    const closeTasks: Promise<unknown>[] = [];
    if (this.server) {
      closeTasks.push(this.server.close());
      this.server = null;
    }
    for (const task of [...this.inflight]) closeTasks.push(task.catch(() => undefined));
    if (this.reconcileInFlight) closeTasks.push(this.reconcileInFlight.catch(() => undefined));
    this.started = false;
    // handler / 补查均应因连接关闭而立即结束；上限保证停稳时间有界。
    await waitWithin(Promise.allSettled(closeTasks), 500);
    try {
      this.store?.close();
    } catch {
      /* 已关闭或从未打开 */
    }
    this.store = null;
    this.opts.log(`[queue:${this.name}] 已停止`);
  }

  private track<T>(promise: Promise<T>): Promise<T> {
    // 登记的是同一 promise 实例，便于 finally 中按引用移除。
    this.inflight.add(promise);
    void promise.catch(() => undefined).finally(() => this.inflight.delete(promise));
    return promise;
  }

  private handle(req: JsonRequest, socket: Parameters<typeof sendJson>[0]): unknown {
    const store = this.store;
    if (!store || this.stopping) return { ok: false, error: 'stopping' } satisfies JsonResponse;
    switch (req.op) {
      case 'publish': {
        const result = store.publish(String(req.node), Number(req.version), req.config);
        return { ok: true, ...result } satisfies JsonResponse;
      }
      case 'claim': {
        const result = store.claim(
          String(req.workerId),
          this.opts.leaseMs,
          req.node === undefined ? undefined : String(req.node),
        );
        if (!result.claimed || !result.release) return { ok: true, claimed: false } satisfies JsonResponse;
        return {
          ok: true,
          claimed: true,
          node: result.release.node,
          version: result.release.version,
          config: JSON.parse(result.release.config),
          leaseToken: result.leaseToken,
          attempt: result.release.attempt,
        } satisfies JsonResponse;
      }
      case 'heartbeat': {
        const ok = store.heartbeat(String(req.workerId), String(req.leaseToken), this.opts.leaseMs);
        return { ok: true, renewed: ok } satisfies JsonResponse;
      }
      case 'report':
        return this.track(this.handleReport(req, store));
      case 'progress': {
        const rows = store.progress(String(req.node), req.version === undefined ? undefined : Number(req.version));
        return { ok: true, rows } satisfies JsonResponse;
      }
      case 'reconcile': {
        // 测试与运维手工触发；常规周期补查自动进行。
        return this.spawnReconcile('manual').then(
          () => ({ ok: true, stats: store.stats() }) satisfies JsonResponse,
        );
      }
      case 'stats':
        return { ok: true, stats: store.stats() } satisfies JsonResponse;
      case 'shutdown': {
        sendJson(socket, { ok: true, bye: true } satisfies JsonResponse);
        this.opts.log(`[queue:${this.name}] 收到 shutdown`);
        // 让响应先 flush 到 socket，再交给调用方收尾（独立进程退出或停整组）。
        setTimeout(() => this.onShutdown?.(), 10).unref();
        return undefined;
      }
      default:
        return { ok: false, error: `unknown-op: ${String(req.op)}` } satisfies JsonResponse;
    }
  }

  private handleReport(req: JsonRequest, store: QueueStore): Promise<JsonResponse> {
    const outcome = req.outcome as 'effective' | 'stale' | 'failed';
    return store
      .report(String(req.workerId), String(req.leaseToken), String(req.node), Number(req.version), outcome, {
        probe: (entries) => this.probe(entries),
      }, () => this.stopping)
      .then((result) => ({ ok: true, ...result }) satisfies JsonResponse);
  }

  private async probe(entries: Array<{ node: string; version: number }>): Promise<ReceiverProbe[]> {
    const receiver = this.receiver;
    if (!receiver || this.stopping) throw new Error('queue-stopping');
    const res = await receiver.request<JsonResponse>({ op: 'probe', entries });
    // 停止开始后才返回的 probe 结果一律丢弃：旧实例不得再结案/写库。
    if (this.stopping) throw new Error('queue-stopping');
    if (!res.ok) throw new Error(res.error ?? 'probe-failed');
    return res.results as ReceiverProbe[];
  }

  private spawnReconcile(trigger: string): Promise<void> {
    // 合并并发补查：上一次未结束时复用同一个 promise，避免重复 probe。
    if (this.reconcileInFlight) return this.reconcileInFlight;
    const task: Promise<void> = this.doReconcile(trigger);
    this.reconcileInFlight = task;
    this.track(task);
    void task.finally(() => {
      if (this.reconcileInFlight === task) this.reconcileInFlight = null;
    });
    return task;
  }

  private async doReconcile(trigger: string): Promise<void> {
    const store = this.store;
    if (!store || this.stopping) return;
    const started = Date.now();
    try {
      const counters = await store.reconcile(
        { probe: (entries) => this.probe(entries) },
        () => this.stopping,
      );
      if (this.stopping) return;
      this.opts.log(
        `[queue:${this.name}] reconcile(${trigger}) open=${counters.checked} effective=${counters.effective} ` +
          `skipped=${counters.skipped} errors=${counters.errors} cost=${Date.now() - started}ms`,
      );
    } catch (err) {
      if (this.stopping) return; // 停止期间的失败是预期行为
      this.opts.log(`[queue:${this.name}] reconcile(${trigger}) 失败，下个周期重试: ${(err as Error).message}`);
    }
  }
}
