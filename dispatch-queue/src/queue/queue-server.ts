import { QueueService } from './queue-service.js';
import { parseAddr } from '../common/protocol.js';

/**
 * 独立队列进程（保留既有命令行与环境变量）。
 *
 *   QUEUE_PORT       监听端口（必填）
 *   QUEUE_DB         队列 SQLite 路径（默认 data/queue.db）
 *   RECEIVER_ADDR    接收端地址 host:port（默认 127.0.0.1:7101）
 *   LEASE_MS         租约时长（默认 10000）
 *   SWEEP_MS         周期补查间隔（默认 5000）
 *
 * 启动时对未结案版本执行一次 reconcile，之后周期性补查。
 * TCP shutdown 与 SIGINT/SIGTERM 均走同一条有界停止路径。
 */
const port = Number(process.env.QUEUE_PORT);
if (!Number.isInteger(port)) throw new Error('缺少 QUEUE_PORT');
const dbPath = process.env.QUEUE_DB ?? 'data/queue.db';
const receiverAddr = parseAddr(process.env.RECEIVER_ADDR ?? '127.0.0.1:7101');
const leaseMs = Number(process.env.LEASE_MS ?? 10000);
const sweepMs = Number(process.env.SWEEP_MS ?? 5000);

const service = new QueueService({
  name: 'queue',
  port,
  dbPath,
  receiverAddr,
  leaseMs,
  sweepMs,
});

let exiting: Promise<void> | null = null;
function exit(code: number): Promise<void> {
  if (!exiting) {
    exiting = service
      .stop()
      .catch(() => undefined)
      .then(() => process.exit(code));
    // 兜底：无论如何 1 秒内退出。
    setTimeout(() => process.exit(code), 1000).unref();
  }
  return exiting;
}

service.onShutdown = () => void exit(0);

await service.start();
console.log(JSON.stringify({ ready: true, service: 'queue', port: service.boundPort }));

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => void exit(0));
}
