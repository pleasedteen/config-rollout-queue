import { ReceiverService } from './receiver-service.js';

/**
 * 独立接收端进程（保留既有命令行与环境变量）。
 *
 *   RECEIVER_PORT  监听端口（必填）
 *   RECEIVER_DB    接收端 SQLite 路径（默认 data/receiver.db）
 */
const port = Number(process.env.RECEIVER_PORT);
if (!Number.isInteger(port)) throw new Error('缺少 RECEIVER_PORT');
const dbPath = process.env.RECEIVER_DB ?? 'data/receiver.db';
const service = new ReceiverService({ name: 'receiver', port, dbPath });

let exiting: Promise<void> | null = null;
function exit(code: number): Promise<void> {
  if (!exiting) {
    exiting = service
      .stop()
      .catch(() => undefined)
      .then(() => process.exit(code));
    setTimeout(() => process.exit(code), 1000).unref();
  }
  return exiting;
}

service.onShutdown = () => void exit(0);

await service.start();
console.log(JSON.stringify({ ready: true, service: 'receiver', port: service.boundPort }));

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => void exit(0));
}
