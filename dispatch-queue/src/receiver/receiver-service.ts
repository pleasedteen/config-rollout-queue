import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { ReceiverStore } from './receiver-store.js';
import {
  startJsonServer,
  sendJson,
  type JsonRequest,
  type JsonResponse,
  type JsonServer,
} from '../common/protocol.js';
import { waitWithin } from '../common/lifecycle.js';

export interface ReceiverServiceOptions {
  name?: string;
  port: number;
  host?: string;
  dbPath: string;
  log?: (line: string) => void;
  onShutdown?: () => void;
}

/**
 * 接收端服务（可在一个 Node.js 进程内创建多个实例）。
 * 停止时停止监听、销毁连接并关闭 SQLite；已排队但未处理的写请求不会被写入。
 */
export class ReceiverService {
  readonly name: string;
  readonly port: number;
  readonly host: string;
  private readonly opts: ReceiverServiceOptions & { log: (line: string) => void };
  /** 收到 TCP shutdown 时的回调；独立进程在此退出，host 可用来停整组。 */
  onShutdown?: () => void;
  private store: ReceiverStore | null = null;
  private server: JsonServer | null = null;
  private boundPortValue: number | null = null;
  private probeBatchCount = 0;
  private probeEntryTotal = 0;
  private probeBatchMax = 0;
  private started = false;
  private stopping = false;
  private stopPromise: Promise<void> | null = null;

  constructor(options: ReceiverServiceOptions) {
    this.name = options.name ?? 'receiver';
    this.port = options.port;
    this.host = options.host ?? '127.0.0.1';
    this.opts = { ...options, log: options.log ?? ((line) => console.log(line)) };
    this.onShutdown = options.onShutdown;
  }

  get isRunning(): boolean {
    return this.started && !this.stopping;
  }

  /** 实际监听端口（port=0 自动选择时尤其有用）。 */
  get boundPort(): number {
    if (this.boundPortValue !== null) return this.boundPortValue;
    const addr = this.server?.server.address();
    return typeof addr === 'object' && addr !== null ? addr.port : this.port;
  }

  async start(): Promise<void> {
    if (this.started) throw new Error(`接收端实例 ${this.name} 已启动`);
    const { dbPath, port } = this.opts;
    const host = this.host;
    this.stopping = false;
    this.stopPromise = null;
    this.boundPortValue = null;
    mkdirSync(dirname(dbPath), { recursive: true });
    this.store = new ReceiverStore(dbPath);
    this.server = startJsonServer((req, socket) => this.handle(req, socket));
    await this.server.listen(port, host);
    this.boundPortValue = this.boundPort;
    this.started = true;
    this.opts.log(`[receiver:${this.name}] 接收端服务已启动 ${host}:${this.boundPort} db=${dbPath}`);
  }

  stop(): Promise<void> {
    if (!this.stopPromise) this.stopPromise = this.doStop();
    return this.stopPromise;
  }

  private async doStop(): Promise<void> {
    this.stopping = true;
    const closeTask = this.server ? this.server.close() : Promise.resolve();
    this.server = null;
    this.started = false;
    await waitWithin(closeTask, 500);
    try {
      this.store?.close();
    } catch {
      /* 已关闭或从未打开 */
    }
    this.store = null;
    this.opts.log(`[receiver:${this.name}] 已停止`);
  }

  private handle(req: JsonRequest, socket: Parameters<typeof sendJson>[0]): unknown {
    const store = this.store;
    if (!store || this.stopping) return { ok: false, error: 'stopping' } satisfies JsonResponse;
    switch (req.op) {
      case 'write': {
        const result = store.write(
          String(req.node),
          Number(req.version),
          req.config,
          String(req.workerId ?? 'unknown'),
        );
        return { ok: true, ...result } satisfies JsonResponse;
      }
      case 'probe': {
        const entries = (req.entries as Array<{ node: string; version: number }>) ?? [];
        this.probeBatchCount += 1;
        this.probeEntryTotal += entries.length;
        if (entries.length > this.probeBatchMax) this.probeBatchMax = entries.length;
        return { ok: true, results: store.probe(entries) } satisfies JsonResponse;
      }
      case 'probe-metrics':
        // 测试/运维观测：补查（probe）的批次与条目数，用于证明补查量只随未结案版本增长。
        return {
          ok: true,
          metrics: {
            probeBatchCount: this.probeBatchCount,
            probeEntryTotal: this.probeEntryTotal,
            probeBatchMax: this.probeBatchMax,
          },
        } satisfies JsonResponse;
      case 'current':
        return { ok: true, current: store.getCurrent(String(req.node)) } satisfies JsonResponse;
      case 'history':
        return { ok: true, history: store.history(String(req.node)) } satisfies JsonResponse;
      case 'shutdown': {
        sendJson(socket, { ok: true, bye: true } satisfies JsonResponse);
        this.opts.log(`[receiver:${this.name}] 收到 shutdown`);
        setTimeout(() => this.onShutdown?.(), 10).unref();
        return undefined;
      }
      default:
        return { ok: false, error: `unknown-op: ${String(req.op)}` } satisfies JsonResponse;
    }
  }
}
