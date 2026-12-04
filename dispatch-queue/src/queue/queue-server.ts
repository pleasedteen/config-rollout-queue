import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { QueueStore, type ReconcileCounters, type ReceiverProbe } from './queue-store.js';
import { startJsonServer, jsonClient, parseAddr, replyJson, type JsonRequest, type JsonResponse, type Socket } from '../common/protocol.js';

/**
 * 队列服务：
 *   环境变量
 *     QUEUE_PORT       监听端口（必填）
 *     QUEUE_DB         队列 SQLite 路径（默认 data/queue.db）
 *     RECEIVER_ADDR    接收端地址 host:port（默认 127.0.0.1:7101）
 *     LEASE_MS         租约时长（默认 10000）
 *     SWEEP_MS         周期补查间隔（默认 5000；测试可调短）
 *     PROBE_TIMEOUT_MS 单次查证请求超时（默认 8000）
 *
 * 查证调用链（周期补查 / 手工补查 / 汇报后连带查证）统一走一条到接收端的
 * 长连接，请求带 reqId 多路复用：
 *   - 周期补查有在途护栏：上一轮没结束时，新的定时触发直接跳过，
 *     既不启动新一轮，也不排队积压；
 *   - 手工补查不经过周期护栏，任何时刻都能独立发起，并对发起时全部未结案
 *     版本完成一次查证；
 *   - 查证失败（超时/连接关闭/服务端错误）与“查证为否定结论”严格区分：
 *     失败时任何版本都不会被结案，响应中带 failed=true 与原因；
 *   - 超时连接被协议层回收，迟到应答随旧连接销毁，恢复后每个请求只收到
 *     自己 reqId 对应的结果。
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
const probeTimeoutMs = Number(process.env.PROBE_TIMEOUT_MS ?? 8000);

mkdirSync(dirname(dbPath), { recursive: true });
const store = new QueueStore(dbPath);
// 单条长连接复用；reqId 多路复用允许查证与 worker 流量在同一连接上并行。
const receiver = jsonClient(receiverAddr.host, receiverAddr.port);

/**
 * 向接收端发起一次查证。失败显式抛出，调用方必须把“查证失败”与
 * “written/becameEffective=false 的否定结论”区别对待，绝不拿异常当结论结案。
 */
async function probeReceiver(entries: Array<{ node: string; version: number }>): Promise<ReceiverProbe[]> {
  const res = await receiver.request<JsonResponse>({ op: 'probe', entries }, { timeoutMs: probeTimeoutMs });
  if (!res.ok || !Array.isArray(res.results)) {
    throw new Error(!res.ok ? `probe-failed: ${res.error ?? 'unknown'}` : 'probe-failed: 响应缺少 results');
  }
  return res.results as ReceiverProbe[];
}

/** 周期补查在途标记：为 true 期间所有定时触发直接跳过，不排队、不并发。 */
let periodicInFlight = false;

interface ReconcileOutcome {
  ok: boolean;
  reason?: string;
  stats: ReturnType<QueueStore['stats']>;
  counters?: ReconcileCounters;
}

/**
 * 执行一轮补查。
 * @param trigger      日志/响应中的触发来源
 * @param independent  手工触发为 true：不受周期在途护栏限制，可与卡住的
 *                     周期轮并行（协议层按 reqId 各自取回自己的响应）。
 */
async function runReconcile(trigger: string, independent: boolean): Promise<ReconcileOutcome> {
  if (!independent && periodicInFlight) {
    console.log(`[queue] reconcile(${trigger}) 上一轮仍在途，跳过本次触发（不启动新一轮、不积压）`);
    return { ok: true, reason: 'skipped-in-flight', stats: store.stats() };
  }
  if (!independent) periodicInFlight = true;
  const started = Date.now();
  try {
    const counters = await store.reconcile({ probe: probeReceiver });
    console.log(
      `[queue] reconcile(${trigger}) open=${counters.checked} effective=${counters.effective} ` +
        `skipped=${counters.skipped} errors=${counters.errors} cost=${Date.now() - started}ms`,
    );
    return { ok: true, stats: store.stats(), counters };
  } catch (err) {
    // 查证不可用：全部未结案版本原样保留，下个触发继续兜底，绝不丢结论。
    const reason = (err as Error).message;
    console.error(`[queue] reconcile(${trigger}) 查证失败，未结案版本全部保留: ${reason}`);
    return { ok: false, reason, stats: store.stats() };
  } finally {
    if (!independent) periodicInFlight = false;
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
        { probe: probeReceiver },
      );
      return { ok: true, ...result } satisfies JsonResponse;
    }
    case 'progress': {
      const rows = store.progress(String(req.node), req.version === undefined ? undefined : Number(req.version));
      return { ok: true, rows } satisfies JsonResponse;
    }
    case 'reconcile': {
      // 手工补查：独立于周期在途护栏，对发起时刻全部未结案版本查证一次。
      const outcome = await runReconcile('manual', true);
      return {
        ok: outcome.ok,
        ...(outcome.ok ? {} : { error: outcome.reason, failed: true }),
        stats: outcome.stats,
        ...(outcome.counters ? { counters: outcome.counters } : {}),
      } satisfies JsonResponse;
    }
    case 'stats':
      return { ok: true, stats: store.stats() } satisfies JsonResponse;
    case 'shutdown':
      // 先排空带 reqId 的响应再退出，避免对端先收到 close 把 shutdown 误判成连接失败。
      replyJson(socket, req, { ok: true, bye: true } satisfies JsonResponse);
      console.log('[queue] 收到 shutdown，退出');
      shutdown(0, socket);
      return undefined;
    default:
      return { ok: false, error: `unknown-op: ${String(req.op)}` } satisfies JsonResponse;
  }
});

server.listen(port, '127.0.0.1', async () => {
  console.log(`[queue] 队列服务已启动 127.0.0.1:${port} db=${dbPath} lease=${leaseMs}ms`);
  // 启动补查同样受在途护栏保护；失败只记录，周期触发继续兜底。
  await runReconcile('startup', false);
  const timer = setInterval(() => {
    void runReconcile('periodic', false);
  }, sweepMs);
  timer.unref();
  console.log(JSON.stringify({ ready: true, service: 'queue', port }));
});

function shutdown(code: number, replySocket?: Socket): void {
  try {
    receiver.close();
  } catch {
    /* ignore */
  }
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
