import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { ReceiverStore } from './receiver-store.js';
import { startJsonServer, replyJson, type JsonRequest, type JsonResponse, type Socket } from '../common/protocol.js';

/**
 * 本地模拟接收端服务：
 *   环境变量
 *     RECEIVER_PORT      监听端口（必填）
 *     RECEIVER_DB        接收端 SQLite 路径（默认 data/receiver.db）
 *     RECEIVER_FIXTURE=1 启用测试夹具 op（probe-delay-*），生产环境不要开启
 */
const port = Number(process.env.RECEIVER_PORT);
if (!Number.isInteger(port)) throw new Error('缺少 RECEIVER_PORT');
const dbPath = process.env.RECEIVER_DB ?? 'data/receiver.db';
const fixtureEnabled = process.env.RECEIVER_FIXTURE === '1';

mkdirSync(dirname(dbPath), { recursive: true });
const store = new ReceiverStore(dbPath);
let probeBatchCount = 0;
let probeEntryTotal = 0;
let probeBatchMax = 0;

/**
 * 查证慢响应夹具：
 *   - nextDelayMs > 0：下一次 probe 延迟该毫秒数响应，随后自动清零（一次性）；
 *   - stickyDelayMs > 0：每次 probe 都延迟该毫秒数，直到显式 reset。
 * 延迟在 handler 层 await，不阻塞其他连接上的请求，也不干扰 SQLite 状态。
 */
let nextProbeDelayMs = 0;
let stickyProbeDelayMs = 0;

const server = startJsonServer(async (req: JsonRequest, socket) => {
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
      const delayMs = Math.max(nextProbeDelayMs, stickyProbeDelayMs);
      if (nextProbeDelayMs > 0) nextProbeDelayMs = 0;
      if (delayMs > 0) {
        console.log(`[receiver] 夹具：probe 延迟 ${delayMs}ms 响应`);
        await new Promise((resolve) => setTimeout(resolve, delayMs));
      }
      const entries = (req.entries as Array<{ node: string; version: number }>) ?? [];
      probeBatchCount += 1;
      probeEntryTotal += entries.length;
      if (entries.length > probeBatchMax) probeBatchMax = entries.length;
      return { ok: true, results: store.probe(entries) } satisfies JsonResponse;
    }
    case 'probe-metrics':
      // 测试/运维观测：补查（probe）的批次与条目数，用于证明补查量只随未结案版本增长。
      return {
        ok: true,
        metrics: { probeBatchCount, probeEntryTotal, probeBatchMax },
      } satisfies JsonResponse;
    case 'probe-delay-next':
    case 'probe-delay-sticky':
    case 'probe-delay-reset': {
      // 测试夹具：仅在显式开启时可用，避免生产环境被外部操纵响应时延。
      if (!fixtureEnabled) return { ok: false, error: 'fixture-disabled' } satisfies JsonResponse;
      if (req.op === 'probe-delay-next') nextProbeDelayMs = Number(req.delayMs ?? 0);
      if (req.op === 'probe-delay-sticky') stickyProbeDelayMs = Number(req.delayMs ?? 0);
      if (req.op === 'probe-delay-reset') {
        nextProbeDelayMs = 0;
        stickyProbeDelayMs = 0;
      }
      return {
        ok: true,
        delay: { nextDelayMs: nextProbeDelayMs, stickyDelayMs: stickyProbeDelayMs },
      } satisfies JsonResponse;
    }
    case 'current':
      return { ok: true, current: store.getCurrent(String(req.node)) } satisfies JsonResponse;
    case 'history':
      return { ok: true, history: store.history(String(req.node)) } satisfies JsonResponse;
    case 'shutdown':
      // 先把响应（带 reqId）排空再退出：process.exit 会立即销毁 socket，
      // 可能让对端在收到响应前先收到 close，把正常 shutdown 误判成连接失败。
      replyJson(socket, req, { ok: true, bye: true } satisfies JsonResponse);
      console.log('[receiver] 收到 shutdown，退出');
      shutdown(0, socket);
      return undefined;
    default:
      return { ok: false, error: `unknown-op: ${String(req.op)}` } satisfies JsonResponse;
  }
});

server.listen(port, '127.0.0.1', () => {
  console.log(`[receiver] 接收端服务已启动 127.0.0.1:${port} db=${dbPath}`);
  console.log(JSON.stringify({ ready: true, service: 'receiver', port }));
});

function shutdown(code: number, replySocket?: Socket): void {
  const doExit = (): void => {
    server.close(() => {
      try {
        store.close();
      } finally {
        process.exit(code);
      }
    });
  };
  if (replySocket && !replySocket.destroyed) {
    // 等 shutdown 响应真正写入内核缓冲区后再停服务，避免对端先见 close 后见响应。
    replySocket.end(() => doExit());
  } else {
    doExit();
  }
  // 防止存活连接让 server.close 回调迟迟不触发
  setTimeout(() => process.exit(code), 1000).unref();
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => shutdown(0));
}
