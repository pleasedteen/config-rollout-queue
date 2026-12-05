import { WorkerService, parseWorkerEnv } from './worker-service.js';

/**
 * 独立工作进程（保留既有命令行与环境变量）。
 *
 * 环境变量（均为夹具/部署可调项）：
 *   QUEUE_ADDR             队列地址（默认 127.0.0.1:7100）
 *   RECEIVER_ADDR          接收端地址（默认 127.0.0.1:7101）
 *   WORKER_ID              自定义 worker 标识（默认自动生成）
 *   POLL_MS                空队列轮询间隔（默认 200ms）
 *   LEASE_MS               租约时长，心跳间隔取其 1/3（默认 10000）
 *   NODE_FILTER            只领取指定节点（测试夹具）
 *   PRE_WRITE_DELAY_MS     领取后、写入前延迟（测试夹具，模拟旧版卡在执行途中）
 *   AFTER_WRITE_DELAY_MS   写入后、汇报前延迟（测试夹具）
 *   CRASH_AFTER_WRITE=1    接收端写入成功后立即硬退出，不向队列汇报（测试夹具）
 *   ONESHOT=1              成功处理一条（或发现无任务）后退出（测试夹具）
 */
const worker = new WorkerService(parseWorkerEnv(process.env));
worker.start();

let exiting: Promise<void> | null = null;
function exit(code: number): Promise<void> {
  if (!exiting) {
    exiting = worker
      .stop()
      .catch(() => undefined)
      .then(() => process.exit(code));
    setTimeout(() => process.exit(code), 1000).unref();
  }
  return exiting;
}

worker.wait().then(
  () => exit(0),
  () => exit(1),
);

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => void exit(0));
}
