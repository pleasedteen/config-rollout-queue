import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { QueueStore, type ReceiverProbe } from './queue-store.js';
import { startJsonServer, reconnectingClient, parseAddr, sendJson, type JsonRequest, type JsonResponse } from '../common/protocol.js';

/**
 * 队列服务：
 *   环境变量
 *     QUEUE_PORT       监听端口（必填）
 *     QUEUE_DB         队列 SQLite 路径（默认 data/queue.db）
 *     RECEIVER_ADDR    接收端地址 host:port（默认 127.0.0.1:7101）
 *     LEASE_MS         租约时长（默认 10000）
 *     SWEEP_MS         周期补查间隔（默认 5000；测试可调短）
 *
 * 启动时对未结案版本执行一次 reconcile，之后周期性补查。
 * 补查只触碰未结案版本，工作量不随已结案历史增长。
 */
const port = Number(process.env.QUEUE_PORT);
if (!Number.isInteger(port)) throw new Error('缺少 QUEUE_PORT');
const dbPath = process.env.QUEUE_DB ?? 'data/queue.db';
const receiverAddr = parseAddr(process.env.RECEIVER_ADDR ?? '127.0.0.1:7101');
const leaseMs = Number(process.env.LEASE_MS ?? 10000);
const sweepMs = Number(process.env.SWEEP_MS ?? 5000);

mkdirSync(dirname(dbPath), { recursive: true });
const store = new QueueStore(dbPath);
const receiver = reconnectingClient(receiverAddr.host, receiverAddr.port);

async function runReconcile(trigger: string): Promise<void> {
  const started = Date.now();
  try {
    const counters = await store.reconcile({
      async probe(entries): Promise<ReceiverProbe[]> {
        const res = await receiver.request<JsonResponse>({ op: 'probe', entries });
        if (!res.ok) throw new Error(res.error ?? 'probe-failed');
        return res.results as ReceiverProbe[];
      },
    });
    console.log(
      `[queue] reconcile(${trigger}) open=${counters.checked} effective=${counters.effective} ` +
        `skipped=${counters.skipped} errors=${counters.errors} cost=${Date.now() - started}ms`,
    );
  } catch (err) {
    console.error(`[queue] reconcile(${trigger}) 失败，下个周期重试:`, (err as Error).message);
  }
}

const server = startJsonServer(async (req: JsonRequest, socket) => {
  switch (req.op) {
    case 'publish': {
      const result = store.publish(String(req.node), Number(req.version), req.config);
      return { ok: true, ...result } satisfies JsonResponse;
    }
    case 'claim': {
      const result = store.claim(String(req.workerId), leaseMs, req.node === undefined ? undefined : String(req.node));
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
      const ok = store.heartbeat(String(req.workerId), String(req.leaseToken), leaseMs);
      return { ok: true, renewed: ok } satisfies JsonResponse;
    }
    case 'report': {
      const outcome = req.outcome as 'effective' | 'stale' | 'failed';
      const result = await store.report(
        String(req.workerId),
        String(req.leaseToken),
        String(req.node),
        Number(req.version),
        outcome,
        {
          async probe(entries): Promise<ReceiverProbe[]> {
            const res = await receiver.request<JsonResponse>({ op: 'probe', entries });
            if (!res.ok) throw new Error(res.error ?? 'probe-failed');
            return res.results as ReceiverProbe[];
          },
        },
      );
      return { ok: true, ...result } satisfies JsonResponse;
    }
    case 'progress': {
      const rows = store.progress(String(req.node), req.version === undefined ? undefined : Number(req.version));
      return { ok: true, rows } satisfies JsonResponse;
    }
    case 'reconcile': {
      // 测试与运维手工触发；常规周期补查自动进行。
      await runReconcile('manual');
      return { ok: true, stats: store.stats() } satisfies JsonResponse;
    }
    case 'stats':
      return { ok: true, stats: store.stats() } satisfies JsonResponse;
    case 'shutdown':
      sendJson(socket, { ok: true, bye: true } satisfies JsonResponse);
      console.log('[queue] 收到 shutdown，退出');
      setTimeout(() => shutdown(0), 10).unref();
      return undefined;
    default:
      return { ok: false, error: `unknown-op: ${String(req.op)}` } satisfies JsonResponse;
  }
});

server.listen(port, '127.0.0.1', async () => {
  console.log(`[queue] 队列服务已启动 127.0.0.1:${port} db=${dbPath} lease=${leaseMs}ms`);
  await runReconcile('startup');
  const timer = setInterval(() => void runReconcile('periodic'), sweepMs);
  timer.unref();
  console.log(JSON.stringify({ ready: true, service: 'queue', port }));
});

function shutdown(code: number): void {
  try {
    receiver.close();
  } catch {
    /* ignore */
  }
  server.close(() => {
    try {
      store.close();
    } finally {
      process.exit(code);
    }
  });
  // 防止存活连接让 server.close 回调迟迟不触发
  setTimeout(() => process.exit(code), 1000).unref();
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => shutdown(0));
}
