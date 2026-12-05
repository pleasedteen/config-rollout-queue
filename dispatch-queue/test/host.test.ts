/**
 * 宿主内双实例验证：一条命令跑完卡住、停止、重开与另一套持续派发。
 *
 *   npm run test:host      （80 秒硬上限，通常 10 秒内完成）
 *
 * 场景：
 *   1. 同一个 Node.js 事件循环运行两套完全隔离的派发服务（各自队列/接收端/worker、
 *      各自端口与 SQLite），分别启停；停掉一套时另一套仍能完成派发。
 *   2. 队列已发出的 probe 一直没有响应（黑洞接收端）→ stop() 仍在 1 秒内停稳，
 *      原端口与 SQLite 路径立即可复用；黑洞在停止后迟到回包，不得结案。
 *   3. 某版本已写入接收端、但 worker 尚未来得及汇报时整组停止 →
 *      旧实例的迟到动作不落库；用原数据库重开后启动补查，按“曾经生效”结案为 effective。
 */
import { createServer, type Server, type Socket } from 'node:net';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import Database from 'better-sqlite3';
import { DispatchGroup } from '../src/host/group.js';
import { QueueService } from '../src/queue/queue-service.js';
import { WorkerService } from '../src/worker/worker-service.js';
import { jsonClient, sleep, type JsonClient, type JsonResponse } from '../src/common/protocol.js';

const STEP_BUDGET_MS = 1000; // 停稳预算：要求 1 秒内
const OVERALL_BUDGET_MS = 80_000;

function assert(condition: boolean, message: string): void {
  if (!condition) throw new Error(`断言失败: ${message}`);
}

async function req(client: JsonClient, payload: Record<string, unknown>): Promise<JsonResponse> {
  const res = await client.request<JsonResponse>(payload as never);
  if (!res.ok) throw new Error(`${String(payload.op)} 失败: ${res.error ?? 'unknown'}`);
  return res;
}

async function waitUntil(desc: string, fn: () => Promise<boolean> | boolean, timeoutMs = 8000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      if (await fn()) return;
    } catch (err) {
      lastErr = err;
    }
    await sleep(25);
  }
  throw new Error(`等待超时: ${desc}${lastErr ? ` (${(lastErr as Error).message})` : ''}`);
}

async function stateOf(client: JsonClient, node: string, version: number): Promise<string | undefined> {
  const rows = (await req(client, { op: 'progress', node, version })).rows as JsonResponse[];
  return rows[0]?.state as string | undefined;
}

async function assertStopFast(label: string, stop: () => Promise<void>): Promise<number> {
  const started = Date.now();
  await stop();
  const elapsed = Date.now() - started;
  assert(elapsed < STEP_BUDGET_MS, `${label} 停止耗时 ${elapsed}ms，应 < ${STEP_BUDGET_MS}ms`);
  console.log(`   ${label} 停止耗时 ${elapsed}ms（< ${STEP_BUDGET_MS}ms）`);
  return elapsed;
}

/** 接受连接但永不回包的 TCP 黑洞，用于制造“请求一直没响应”。 */
class BlackHole {
  private server: Server;
  private readonly sockets = new Set<Socket>();
  private received = 0;
  private readonly waiters: Array<() => void> = [];

  constructor(readonly port: number) {
    this.server = createServer((socket) => {
      this.sockets.add(socket);
      socket.setEncoding('utf8');
      socket.on('data', () => {
        this.received += 1;
        const waiter = this.waiters.shift();
        waiter?.();
      });
      socket.on('close', () => this.sockets.delete(socket));
      socket.on('error', () => undefined);
    });
  }

  async start(): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(this.port, '127.0.0.1', () => resolve());
    });
  }

  /** 等到客户端确实发了请求（说明请求已在途）。 */
  waitForRequest(timeoutMs = 5000): Promise<void> {
    if (this.received > 0) return Promise.resolve();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('黑洞未收到请求')), timeoutMs);
      this.waiters.push(() => {
        clearTimeout(timer);
        resolve();
      });
    });
  }

  /** 迟到的回包：向仍存活的连接写一行。 */
  respond(obj: unknown): void {
    for (const socket of this.sockets) {
      if (!socket.destroyed && socket.writable) socket.write(`${JSON.stringify(obj)}\n`);
    }
  }

  async close(): Promise<void> {
    for (const socket of this.sockets) socket.destroy();
    this.sockets.clear();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }
}

const results: Array<{ name: string; ok: boolean; detail?: string; ms: number }> = [];

async function test(name: string, fn: () => Promise<void>): Promise<void> {
  const started = Date.now();
  try {
    await fn();
    results.push({ name, ok: true, ms: Date.now() - started });
    console.log(`\n✅ ${name} (${Date.now() - started}ms)`);
  } catch (err) {
    results.push({ name, ok: false, detail: (err as Error).message, ms: Date.now() - started });
    console.log(`\n❌ ${name}: ${(err as Error).message}`);
  }
}

function quietLog(group: string): (line: string) => void {
  return (line) => {
    if (line.includes('已启动') || line.includes('已停止') || line.includes('收到 shutdown')) {
      console.log(`   ${group} | ${line}`);
    }
  };
}

async function main(): Promise<void> {
  const dir = await mkdtemp(join(tmpdir(), 'dispatch-host-'));
  const overall = setTimeout(() => {
    console.error('\n⏱ 宿主验证超过 80 秒，强制失败');
    process.exit(2);
  }, OVERALL_BUDGET_MS);
  overall.unref();

  const openGroups: DispatchGroup[] = [];
  const openServices: QueueService[] = [];
  const blackHoles: BlackHole[] = [];
  const clients: JsonClient[] = [];

  // 每套服务使用独立端口与 SQLite 路径。
  const A = { queue: 7600, receiver: 7601, name: 'A', qdb: join(dir, 'a-queue.db'), rdb: join(dir, 'a-receiver.db') };
  const B = { queue: 7610, receiver: 7611, name: 'B', qdb: join(dir, 'b-queue.db'), rdb: join(dir, 'b-receiver.db') };
  const C = { queue: 7620, receiver: 7621, name: 'C', qdb: join(dir, 'c-queue.db'), rdb: join(dir, 'c-receiver.db') };

  function client(port: number): JsonClient {
    const c = jsonClient('127.0.0.1', port);
    clients.push(c);
    return c;
  }

  async function startGroup(cfg: typeof A, workers: Parameters<typeof DispatchGroup.start>[0]['workers']): Promise<DispatchGroup> {
    const group = await DispatchGroup.start({
      name: cfg.name,
      queuePort: cfg.queue,
      receiverPort: cfg.receiver,
      queueDbPath: cfg.qdb,
      receiverDbPath: cfg.rdb,
      leaseMs: 800,
      sweepMs: 200,
      workers,
      log: quietLog(cfg.name),
    });
    openGroups.push(group);
    return group;
  }

  try {
    // ---- 1. 同一事件循环两套隔离服务，分别启停 ------------------------
    await test('1. 同一 Node.js 事件循环运行两套隔离服务，分别启停且另一套持续派发', async () => {
      const groupA = await startGroup(A, [{ workerId: 'A-w', pollMs: 40 }]);
      const groupB = await startGroup(B, [{ workerId: 'B-w', pollMs: 40 }]);
      const qa = client(A.queue);
      const qb = client(B.queue);

      // 两套各自完成一次派发，互不串库。
      await req(qa, { op: 'publish', node: 'A-1', version: 1, config: { owner: 'A' } });
      await waitUntil('A-1 生效', async () => (await stateOf(qa, 'A-1', 1)) === 'effective');
      await req(qb, { op: 'publish', node: 'B-1', version: 1, config: { owner: 'B' } });
      await waitUntil('B-1 生效', async () => (await stateOf(qb, 'B-1', 1)) === 'effective');

      // 停 A 的同时给 B 发新版本：A 停稳后，B 必须仍能完成派发。
      await req(qb, { op: 'publish', node: 'B-2', version: 2, config: { owner: 'B', v: 2 } });
      await assertStopFast('A 整组', () => groupA.stop());
      await waitUntil('A 停止后 B-2 仍生效', async () => (await stateOf(qb, 'B-2', 2)) === 'effective');
      await req(qb, { op: 'publish', node: 'B-3', version: 3, config: { owner: 'B', v: 3 } });
      await waitUntil('B-3 继续生效', async () => (await stateOf(qb, 'B-3', 3)) === 'effective');

      // A 用原端口与原数据库立即可复用，历史结案状态仍在。
      const groupA2 = await startGroup(A, [{ workerId: 'A-w2', pollMs: 40 }]);
      const qa2 = client(A.queue);
      assert((await stateOf(qa2, 'A-1', 1)) === 'effective', '重开 A 后原数据库中的结案状态应保留');
      await req(qa2, { op: 'publish', node: 'A-2', version: 2, config: { owner: 'A', v: 2 } });
      await waitUntil('重开 A 后继续派发', async () => (await stateOf(qa2, 'A-2', 2)) === 'effective');

      // B 的数据完全独立：看不到 A 的节点。
      const bRows = (await req(qb, { op: 'progress', node: 'A-1' })).rows as JsonResponse[];
      assert(bRows.length === 0, 'B 的数据库中不应出现 A 的发布');

      await groupA2.stop();
    });

    // ---- 2. 已发出的请求一直无响应仍能在 1 秒内停稳，端口/DB 立即复用 ----
    await test('2. 请求一直无响应时角色 1 秒内停稳，端口与 SQLite 立即复用，迟到回包不结案', async () => {
      const hole = new BlackHole(7630);
      blackHoles.push(hole);
      await hole.start();

      const victimDb = join(dir, 'stuck-queue.db');
      const victim = new QueueService({
        name: 'stuck',
        port: 7631,
        dbPath: victimDb,
        receiverAddr: { host: '127.0.0.1', port: hole.port },
        leaseMs: 500,
        sweepMs: 200,
        log: quietLog('stuck'),
      });
      openServices.push(victim);
      await victim.start();

      // 发布一条待派发版本；启动补查会立刻 probe 黑洞，请求就此挂住。
      const q = client(victim.boundPort);
      await req(q, { op: 'publish', node: 'S-1', version: 1, config: { s: 1 } });
      await hole.waitForRequest();
      await sleep(100); // 确保请求确已发出且未被应答

      // 停止：不能等待那个永不响应的 15s 请求超时。
      await assertStopFast(`队列 ${victim.name}`, () => victim.stop());

      // 黑洞在停止后迟到回包（若旧实例还在监听，会被误判为已生效）。
      hole.respond({
        ok: true,
        results: [{ node: 'S-1', version: 1, written: true, becameEffective: true }],
      });
      await sleep(150);

      // 直接读原库：旧实例没有因迟到回包触发结案。
      const raw = new Database(victimDb, { readonly: true });
      try {
        const row = raw.prepare('SELECT state FROM releases WHERE node=? AND version=?').get('S-1', 1) as
          | { state: string }
          | undefined;
        assert(row?.state === 'pending', `停止后原库状态应仍为 pending，实际 ${row?.state}`);
      } finally {
        raw.close();
      }

      // 原监听地址与 SQLite 路径立即复用：同端口、同库重新启动并照常发布/查询。
      const revived = new QueueService({
        name: 'stuck-revived',
        port: 7631,
        dbPath: victimDb,
        receiverAddr: { host: '127.0.0.1', port: hole.port },
        leaseMs: 500,
        sweepMs: 200,
        log: quietLog('revived'),
      });
      openServices.push(revived);
      await revived.start();
      const q2 = client(revived.boundPort);
      const before = (await req(q2, { op: 'progress', node: 'S-1', version: 1 })).rows as JsonResponse[];
      assert(before[0]?.state === 'pending', '原库中的未结案版本应可查询');
      await req(q2, { op: 'publish', node: 'S-2', version: 1, config: { s: 2 } });
      const after = (await req(q2, { op: 'progress', node: 'S-2', version: 1 })).rows as JsonResponse[];
      assert(after[0]?.state === 'pending', '复用同一路径后可继续写入发布');
      await assertStopFast('复用后的队列', () => revived.stop());
      await hole.close();

      // worker 角色同样要满足：在途请求永不响应时 1 秒内停稳，且停止后不再写入接收端。
      const stuckQueueHole = new BlackHole(7632);
      blackHoles.push(stuckQueueHole);
      await stuckQueueHole.start();
      const realReceiver = await DispatchGroup.start({
        name: 'R',
        queuePort: 7633,
        receiverPort: 7634,
        queueDbPath: join(dir, 'r-queue.db'),
        receiverDbPath: join(dir, 'r-receiver.db'),
        leaseMs: 800,
        sweepMs: 200,
        workers: [],
        log: quietLog('R'),
      });
      openGroups.push(realReceiver);
      const worker = new WorkerService({
        workerId: 'stuck-worker',
        queueAddr: { host: '127.0.0.1', port: stuckQueueHole.port },
        receiverAddr: { host: '127.0.0.1', port: 7634 },
        nodeFilter: 'W-1',
        pollMs: 40,
        leaseMs: 800,
        log: quietLog('stuck-worker'),
      });
      worker.start();
      // 直到黑洞收到 claim 请求，worker 处于“请求一直没响应”的状态。
      await stuckQueueHole.waitForRequest();
      await sleep(100);
      await assertStopFast('worker', () => worker.stop());
      // 迟到的“领取成功”回包不得让旧角色去写入接收端。
      stuckQueueHole.respond({
        ok: true,
        claimed: true,
        node: 'W-1',
        version: 1,
        config: { w: 1 },
        leaseToken: 'late-token',
        attempt: 1,
      });
      await sleep(150);
      const r2 = client(7634);
      const history = (await req(r2, { op: 'history', node: 'W-1' })).history as JsonResponse[];
      assert(history.length === 0, `停止后的 worker 不应写入接收端，实际留痕 ${history.length} 条`);
      await realReceiver.stop();
      await stuckQueueHole.close();
    });

    // ---- 3. 写入后未汇报 → 整组停止 → 原库重开补查按曾经生效结案 --------
    await test('3. 写入未汇报时整组停止；原端口/原库重开后补查按曾经生效结案', async () => {
      const group = await startGroup(C, [
        {
          workerId: 'C-w',
          pollMs: 40,
          nodeFilter: 'C-1',
          afterWriteDelayMs: 6000, // 写入后迟迟不汇报，制造“已写入未结案”窗口
          disableHeartbeat: true,
        },
      ]);
      const q = client(C.queue);
      const r = client(C.receiver);

      await req(q, { op: 'publish', node: 'C-1', version: 1, config: { c: 1 } });
      await waitUntil('C-1 已写入接收端', async () => {
        const history = (await req(r, { op: 'history', node: 'C-1' })).history as JsonResponse[];
        return history.length === 1 && history[0]!.becameEffective === true;
      });
      assert((await stateOf(q, 'C-1', 1)) === 'dispatched', '汇报前队列应停留 dispatched');

      // 整组停止（worker 仍在写入后的延迟里，且不再续租）。
      await assertStopFast('C 整组', () => group.stop());

      // 停止即刻：旧实例尚未汇报，原库中仍是 dispatched（不是被迟到动作结案）。
      const raw = new Database(C.qdb, { readonly: true });
      try {
        const row = raw.prepare('SELECT state FROM releases WHERE node=? AND version=?').get('C-1', 1) as
          | { state: string }
          | undefined;
        assert(row?.state === 'dispatched', `停止后原库应仍为 dispatched，实际 ${row?.state}`);
      } finally {
        raw.close();
      }

      // 用原端口、原数据库重开整组（不带 worker）：只有启动补查能结案，
      // 以此证明结论来自“查证接收端留痕”，而不是被重新派发后顺手汇报。
      const reopened = await startGroup(C, []);
      const q2 = client(C.queue);
      await waitUntil('重开后补查为 effective', async () => (await stateOf(q2, 'C-1', 1)) === 'effective', 10_000);

      // 曾经的写入没有被重复落库（幂等），当前配置仍是 v1。
      const history = (await req(r, { op: 'history', node: 'C-1' })).history as JsonResponse[];
      assert(history.length === 1, `接收端写入留痕应仍为 1 条，实际 ${history.length}`);
      const current = (await req(r, { op: 'current', node: 'C-1' })).current as JsonResponse;
      assert(current.version === 1, '当前生效版本应为 v1');
      await reopened.stop();
    });
  } finally {
    clearTimeout(overall);
    for (const group of openGroups) await group.stop().catch(() => undefined);
    for (const service of openServices) await service.stop().catch(() => undefined);
    for (const hole of blackHoles) await hole.close().catch(() => undefined);
    for (const c of clients) c.close();
    await rm(dir, { recursive: true, force: true });
  }

  console.log('\n================ 宿主双实例验证结果 ================');
  let failed = 0;
  for (const r of results) {
    console.log(`${r.ok ? 'PASS' : 'FAIL'}  ${r.name} (${r.ms}ms)${r.detail ? ` — ${r.detail}` : ''}`);
    if (!r.ok) failed += 1;
  }
  console.log('===================================================');
  console.log(`共 ${results.length} 项，失败 ${failed} 项`);
  process.exit(failed === 0 ? 0 : 1);
}

main().catch((err: unknown) => {
  console.error('宿主验证崩溃:', err);
  process.exit(1);
});
