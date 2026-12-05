import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { QueueStore, type MigrationRow, type ProbeFn, type ReceiverProbe } from './queue-store.js';
import { startJsonServer, reconnectingClient, parseAddr, sendJson, listenWithRetry, type JsonRequest, type JsonResponse } from '../common/protocol.js';

/**
 * 队列服务：
 *   环境变量
 *     QUEUE_PORT       监听端口（必填）
 *     QUEUE_DB         队列 SQLite 路径（默认 data/queue.db）
 *     RECEIVER_ADDR    默认（旧）接收端地址 host:port（默认 127.0.0.1:7101）
 *     LEASE_MS         租约时长（默认 10000）
 *     SWEEP_MS         周期补查间隔（默认 5000；测试可调短）
 *
 * 启动时对未结案版本执行一次 reconcile，之后周期性补查；同时驱动未完成的节点迁移续跑。
 * 补查只触碰未结案版本，工作量不随已结案历史增长。
 */
const port = Number(process.env.QUEUE_PORT);
if (!Number.isInteger(port)) throw new Error('缺少 QUEUE_PORT');
const dbPath = process.env.QUEUE_DB ?? 'data/queue.db';
const defaultReceiverAddr = process.env.RECEIVER_ADDR ?? '127.0.0.1:7101';
parseAddr(defaultReceiverAddr); // 启动期校验地址格式
const leaseMs = Number(process.env.LEASE_MS ?? 10000);
const sweepMs = Number(process.env.SWEEP_MS ?? 5000);

mkdirSync(dirname(dbPath), { recursive: true });
const store = new QueueStore(dbPath, defaultReceiverAddr);

/** 接收端连接池：默认端 + 各迁移目标端，按 host:port 懒加载长连接。 */
const receiverPool = new Map<string, ReturnType<typeof reconnectingClient>>();
function receiverFor(addr: string): ReturnType<typeof reconnectingClient> {
  let client = receiverPool.get(addr);
  if (!client) {
    const { host, port: p } = parseAddr(addr);
    client = reconnectingClient(host, p);
    receiverPool.set(addr, client);
  }
  return client;
}

/** 供 QueueStore 使用的查证函数：按地址路由到对应接收端。 */
const probeFn: ProbeFn = async (addr, entries) => {
  const res = await receiverFor(addr).request<JsonResponse>({ op: 'probe', entries });
  if (!res.ok) throw new Error(res.error ?? 'probe-failed');
  return res.results as ReceiverProbe[];
};

async function runReconcile(trigger: string): Promise<void> {
  const started = Date.now();
  try {
    const counters = await store.reconcile(probeFn);
    console.log(
      `[queue] reconcile(${trigger}) open=${counters.checked} effective=${counters.effective} ` +
        `skipped=${counters.skipped} errors=${counters.errors} cost=${Date.now() - started}ms`,
    );
  } catch (err) {
    console.error(`[queue] reconcile(${trigger}) 失败，下个周期重试:`, (err as Error).message);
  }
}

/**
 * 推进一次节点迁移（全流程幂等，队列任意时刻重启都能从断点继续）：
 *   preparing：冻结旧端 → 收集迁移前未结案版本在旧端的查证事实 → 把“当前生效版本+事实”
 *              种子投递到新端（只传未结案，传输量与已结案历史无关）→ 原子切换 cutover；
 *   cutover ：等待补查/汇报把迁移前未结案版本全部结案后置 done，旧端随后可彻底退出。
 */
async function driveMigration(migration: MigrationRow): Promise<void> {
  const node = migration.node;
  const target = migration.target_addr;

  if (migration.state === 'preparing') {
    // 1) 持久化冻结旧端：此后旧端在途/迟到写入一律被拒，不能生效。
    const freezeRes = await receiverFor(defaultReceiverAddr).request<JsonResponse>({
      op: 'freeze-node',
      migrationId: migration.migration_id,
      node,
    });
    if (!freezeRes.ok) throw new Error(`freeze-node 失败: ${freezeRes.error ?? 'unknown'}`);

    // 2) 记录切换上界（仍处 preparing，claim 还路由旧端；旧端已冻结，新写入会 failed 重试不丢）。
    const boundary = store.markCutoverBoundary(node)!;
    const cutoverVersion = boundary.cutover_version;

    // 3) 读取旧端当前生效版本（完整配置），新端据此接续原生效版本。
    const currentRes = await receiverFor(defaultReceiverAddr).request<JsonResponse>({
      op: 'current',
      node,
    });
    if (!currentRes.ok) throw new Error(`current 失败: ${currentRes.error ?? 'unknown'}`);
    const current = (currentRes.current as { version: number; config: unknown } | null) ?? null;

    // 4) 仅迁移前未结案版本向旧端查证，作为事实交给新端；已结案历史不传输，传输量与历史无关。
    const openBefore = store.listPreCutoverOpen(node);
    const oldProbes =
      openBefore.length > 0
        ? ((
            await receiverFor(defaultReceiverAddr).request<JsonResponse>({
              op: 'probe',
              entries: openBefore.map((r) => ({ node, version: r.version })),
            })
          ).results as ReceiverProbe[])
        : [];

    // 5) 种子投递新端（幂等，可随重试/重启重复投递）。失败则留在 preparing，下轮重试，不切路由。
    const seedRes = await receiverFor(target).request<JsonResponse>({
      op: 'migrate-seed',
      migrationId: migration.migration_id,
      node,
      current,
      facts: oldProbes.map((p) => ({
        node: p.node,
        version: p.version,
        written: p.written,
        becameEffective: p.becameEffective,
      })),
    });
    if (!seedRes.ok) throw new Error(`migrate-seed 失败: ${seedRes.error ?? 'unknown'}`);

    // 6) 种子确认落库后才原子切换：新 claim 自此路由新端。旧端已冻结，故此刻起仅新端可让新写入生效。
    store.markCutover(node);
    console.log(
      `[queue] 节点 ${node} 迁移切换 cutover → ${target}（cutover_version=${String(
        cutoverVersion,
      )}，种子事实 ${oldProbes.length} 条）`,
    );
  }

  // cutover/done：补查推进未结案版本结案，全部结案后置 done。
  const refreshed = store.refreshMigrationDone(node);
  if (refreshed?.state === 'done') {
    console.log(`[queue] 节点 ${node} 迁移完成 done，旧端 ${defaultReceiverAddr} 可退出`);
  }
}

/** 周期/启动时推进所有未完成迁移；单个迁移失败不影响其他节点与正常派发。 */
async function pumpMigrations(trigger: string): Promise<void> {
  const pending = store.listMigrations(false);
  for (const migration of pending) {
    try {
      await driveMigration(migration);
    } catch (err) {
      console.error(
        `[queue] 迁移 ${migration.node} → ${migration.target_addr} 推进失败(${trigger})，下个周期重试:`,
        (err as Error).message,
      );
    }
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
        receiverAddr: result.receiverAddr,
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
        probeFn,
      );
      // 汇报可能连带结案迁移前版本，顺手推进迁移完成判定。
      const migration = store.getMigration(String(req.node));
      if (migration && migration.state !== 'done') store.refreshMigrationDone(migration.node);
      return { ok: true, ...result } satisfies JsonResponse;
    }
    case 'progress': {
      const rows = store.progress(String(req.node), req.version === undefined ? undefined : Number(req.version));
      return { ok: true, rows } satisfies JsonResponse;
    }
    case 'reconcile': {
      // 测试与运维手工触发；常规周期补查自动进行。
      await runReconcile('manual');
      await pumpMigrations('manual');
      return { ok: true, stats: store.stats() } satisfies JsonResponse;
    }
    case 'migrate-begin': {
      // 迁移入口：把指定节点迁到独立空接收端。迁移期间该节点照常发布，其他节点照常派发。
      const node = String(req.node);
      const targetAddr = String(req.targetAddr);
      parseAddr(targetAddr);
      if (targetAddr === defaultReceiverAddr) {
        return { ok: false, error: 'target-addr-must-differ-from-default' } satisfies JsonResponse;
      }
      const begin = store.beginMigration(node, targetAddr);
      if (begin.reason === 'target-conflict') {
        return {
          ok: false,
          error: `migration-target-conflict: 节点 ${node} 已有指向 ${begin.migration.target_addr} 的迁移`,
          migration: begin.migration,
        } satisfies JsonResponse;
      }
      // 同步推进一次，让调用方立刻看到切换结果；失败则保留 preparing，由周期/重启续跑。
      let driveError: string | undefined;
      try {
        await driveMigration(begin.migration);
      } catch (err) {
        driveError = (err as Error).message;
      }
      return {
        ok: driveError === undefined,
        created: begin.created,
        migration: store.getMigration(node),
        ...(driveError ? { error: driveError, retryable: true } : {}),
      } satisfies JsonResponse;
    }
    case 'migrate-status': {
      const migration = store.getMigration(String(req.node));
      if (!migration) return { ok: true, migration: null } satisfies JsonResponse;
      return {
        ok: true,
        migration,
        preCutoverOpen: store.listPreCutoverOpen(migration.node).map((r) => ({ version: r.version, state: r.state })),
      } satisfies JsonResponse;
    }
    case 'migrate-list':
      return { ok: true, migrations: store.listMigrations(req.includeDone === true) } satisfies JsonResponse;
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

listenWithRetry(server, port, () => {
  void (async () => {
    console.log(
      `[queue] 队列服务已启动 127.0.0.1:${port} db=${dbPath} receiver=${defaultReceiverAddr} lease=${leaseMs}ms`,
    );
    await runReconcile('startup');
    // 用原库重启后，未完成（preparing/cutover）的同一次迁移在此续跑完成。
    await pumpMigrations('startup');
    const timer = setInterval(() => {
      void runReconcile('periodic').then(() => void pumpMigrations('periodic'));
    }, sweepMs);
    timer.unref();
    console.log(JSON.stringify({ ready: true, service: 'queue', port }));
  })();
});

function shutdown(code: number): void {
  for (const client of receiverPool.values()) {
    try {
      client.close();
    } catch {
      /* ignore */
    }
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
