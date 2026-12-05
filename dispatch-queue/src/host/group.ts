import { QueueService } from '../queue/queue-service.js';
import { ReceiverService } from '../receiver/receiver-service.js';
import { WorkerService } from '../worker/worker-service.js';

export interface WorkerSpec {
  workerId?: string;
  pollMs?: number;
  leaseMs?: number;
  nodeFilter?: string;
  preWriteDelayMs?: number;
  afterWriteDelayMs?: number;
  crashAfterWrite?: boolean;
  disableHeartbeat?: boolean;
  oneshot?: boolean;
}

export interface GroupOptions {
  /** 发布组名，仅用于日志与 worker 默认前缀。 */
  name: string;
  /** 队列监听端口；0 表示自动选择。 */
  queuePort: number;
  /** 接收端监听端口；0 表示自动选择。 */
  receiverPort: number;
  host?: string;
  /** 队列 SQLite 路径。 */
  queueDbPath: string;
  /** 接收端 SQLite 路径。 */
  receiverDbPath: string;
  leaseMs?: number;
  sweepMs?: number;
  workers?: WorkerSpec[];
  log?: (line: string) => void;
}

/**
 * 一套相互隔离的派发服务：队列 + 接收端 + 若干 worker。
 * 同一个宿主进程里可以创建多套，全部组件运行在同一个事件循环中，
 * 但彼此使用独立的端口与 SQLite 路径，互不影响。
 *
 *   const a = await DispatchGroup.start({...});
 *   await a.stop();   // 1 秒内停稳，端口与数据库立即可复用
 *   const b = await DispatchGroup.start({... same ports/db ... });
 */
export class DispatchGroup {
  readonly name: string;
  readonly queue: QueueService;
  readonly receiver: ReceiverService;
  readonly workers: WorkerService[];
  private readonly log: (line: string) => void;
  private stopping: Promise<void> | null = null;

  constructor(options: GroupOptions) {
    this.name = options.name;
    this.log = options.log ?? ((line) => console.log(line));
    const host = options.host ?? '127.0.0.1';
    const leaseMs = options.leaseMs ?? 10000;
    const sweepMs = options.sweepMs ?? 500;
    this.queue = new QueueService({
      name: `${options.name}/queue`,
      port: options.queuePort,
      host,
      dbPath: options.queueDbPath,
      receiverAddr: { host, port: options.receiverPort },
      leaseMs,
      sweepMs,
      log: this.log,
    });
    this.receiver = new ReceiverService({
      name: `${options.name}/receiver`,
      port: options.receiverPort,
      host,
      dbPath: options.receiverDbPath,
      log: this.log,
    });
    this.workers = (options.workers ?? []).map((spec, index) => {
      const workerId = spec.workerId ?? `${options.name}-worker-${index + 1}`;
      return new WorkerService({
        name: workerId,
        queueAddr: { host, port: options.queuePort },
        receiverAddr: { host, port: options.receiverPort },
        workerId,
        pollMs: spec.pollMs ?? 100,
        leaseMs: spec.leaseMs ?? leaseMs,
        nodeFilter: spec.nodeFilter,
        preWriteDelayMs: spec.preWriteDelayMs,
        afterWriteDelayMs: spec.afterWriteDelayMs,
        crashAfterWrite: spec.crashAfterWrite,
        disableHeartbeat: spec.disableHeartbeat,
        oneshot: spec.oneshot,
        log: this.log,
      });
    });
  }

  /** 启动整组：先接收端、再队列、最后 worker。 */
  static async start(options: GroupOptions): Promise<DispatchGroup> {
    const group = new DispatchGroup(options);
    await group.start();
    return group;
  }

  async start(): Promise<void> {
    await this.receiver.start();
    await this.queue.start();
    for (const worker of this.workers) worker.start();
    this.log(`[group:${this.name}] 已启动 queue=:${this.queue.boundPort} receiver=:${this.receiver.boundPort}`);
  }

  /** 停止整组：并发停止全部角色，整个调用在 1 秒内完成。 */
  stop(): Promise<void> {
    if (!this.stopping) {
      this.stopping = Promise.all([
        ...this.workers.map((w) => w.stop()),
        this.queue.stop(),
        this.receiver.stop(),
      ]).then(() => {
        this.log(`[group:${this.name}] 已停止（全部角色与两个 SQLite 均已关闭）`);
      });
    }
    return this.stopping;
  }
}
