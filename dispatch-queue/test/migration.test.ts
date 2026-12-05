/**
 * 节点迁移集成测试：一条命令启动 队列 + 两个独立接收端（旧端/新端）+ 多个夹具 worker，
 * 验证把指定节点从旧接收端迁到独立空接收端的全过程：
 *
 *   1. 迁移期间该节点照常提交发布，其他节点照常派发并生效
 *   2. 交接：新端接续原生效版本与完整配置；任意时刻最多一端能让该节点新写入生效
 *   3. 旧端持久化冻结，在途/迟到写入（含缓存旧端地址的 worker）不能生效，改由新端执行
 *   4. 切换后新端发布仍防回退（版本单调、迟到旧版不生效）
 *   5. 旧端退出后，迁移前未结案版本仍可凭新端迁移事实判定“曾生效/未生效”，已结案历史仍可查进度
 *   6. 迁移传输量只含当前生效版本 + 未结案事实，不随已结案历史增长
 *   7. 队列/接收端用原库重启后，同一次迁移能继续完成
 *
 * 运行：npm run test:migration   （硬上限 80 秒）
 */
import type { ChildProcess } from 'node:child_process';
import { Harness, req, assert, waitForState } from './harness.js';
import type { JsonResponse } from '../src/common/protocol.js';
import { sleep } from '../src/common/protocol.js';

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

async function waitForMigrationState(
  h: Harness,
  node: string,
  state: string,
  timeoutMs = 10_000,
): Promise<JsonResponse> {
  const q = h.queueClient();
  let migration: JsonResponse | undefined;
  await h.waitUntil(
    `migration ${node} -> ${state}`,
    async () => {
      const res = await req(q, { op: 'migrate-status', node });
      migration = res.migration as JsonResponse;
      return migration?.state === state;
    },
    timeoutMs,
  );
  return migration!;
}

/** 起一个一次性 worker 处理指定节点（默认跟随 claim 路由到当前接收端）。 */
function oneshot(h: Harness, name: string, node: string, extra: Record<string, string> = {}): void {
  h.startWorker(name, { NODE_FILTER: node, ONESHOT: '1', ...extra });
}

async function main(): Promise<void> {
  const h = await Harness.create();
  const globalTimer = setTimeout(() => {
    console.error('\n⏱ 迁移测试整体超过 80 秒，强制失败');
    process.exit(2);
  }, 80_000);
  globalTimer.unref();

  try {
    await h.startServer('receiver'); // 旧端 127.0.0.1:7101
    const newAddr = await h.startExtraReceiver('new'); // 新端（独立空库）
    await h.startServer('queue');

    const q = h.queueClient();
    const oldR = h.receiverClient();
    const newR = h.extraReceiverClient('new');

    // ---- 测试 1：迁移期间发布照常、其他节点照常派发生效 ----------------
    await test('1. 迁移期间该节点照常提交发布，其他节点照常派发并生效', async () => {
      // 其他节点 other-A 在整个迁移期间持续可用
      await req(q, { op: 'publish', node: 'other-A', version: 1, config: { routes: ['other-1'] } });
      oneshot(h, 'other-a1', 'other-A');
      await waitForState(h, 'other-A', 1, 'effective', 8000);

      // 被迁移节点先建立生效基线 v1，再积压 v2/v3
      await req(q, { op: 'publish', node: 'mig-node', version: 1, config: { routes: ['m1'] } });
      oneshot(h, 'm-v1', 'mig-node');
      await waitForState(h, 'mig-node', 1, 'effective', 8000);
      await req(q, { op: 'publish', node: 'mig-node', version: 2, config: { routes: ['m2'] } });
      await req(q, { op: 'publish', node: 'mig-node', version: 3, config: { routes: ['m3'] } });
      // 只领取最新 v3 并生效；v2 随后结案 skipped
      oneshot(h, 'm-v3', 'mig-node');
      await waitForState(h, 'mig-node', 3, 'effective', 8000);
      await h.waitUntil(
        'mig-node v2 skipped',
        async () => {
          const r = (await req(q, { op: 'progress', node: 'mig-node', version: 2 })).rows as JsonResponse[];
          return r[0]?.state === 'skipped';
        },
        5000,
      );

      // 迁移进行中再发布 v4，发布必须照常成功（不阻塞、不报错）
      const begin = await req(q, { op: 'migrate-begin', node: 'mig-node', targetAddr: newAddr });
      const beginState = (begin.migration as JsonResponse).state as string;
      assert(
        beginState === 'cutover' || beginState === 'done',
        `迁移应已切换（cutover/done），实际 ${beginState}`,
      );
      const during = await req(q, {
        op: 'publish',
        node: 'mig-node',
        version: 4,
        config: { routes: ['m4-during'] },
      });
      assert(during.created === true, '迁移期间发布照常创建');

      // 其他节点此刻仍正常派发并生效
      await req(q, { op: 'publish', node: 'other-A', version: 2, config: { routes: ['other-2'] } });
      oneshot(h, 'other-a2', 'other-A');
      await waitForState(h, 'other-A', 2, 'effective', 8000);
    });

    // ---- 测试 2：交接内容——新端接续生效版本与完整配置 ----------------
    await test('2. 交接：新端接续原生效版本和完整配置，旧端被冻结', async () => {
      const status = (await req(q, { op: 'migrate-status', node: 'mig-node' })).migration as JsonResponse;
      assert(status.state === 'cutover' || status.state === 'done', '迁移已完成切换');
      assert(status.target_addr === newAddr, '迁移目标地址正确');

      const oldInfo = (await req(oldR, { op: 'migration-info', node: 'mig-node' })).info as JsonResponse;
      assert(oldInfo.frozen === true, '旧端该节点应已持久化冻结');
      assert(oldInfo.frozenMigrationId === status.migration_id, '冻结归属本次迁移');

      const newInfo = (await req(newR, { op: 'migration-info', node: 'mig-node' })).info as JsonResponse;
      assert(newInfo.seeded === true, '新端应已接收迁移种子');
      assert(newInfo.effectiveVersion === 3, `新端接续生效版本应为 v3，实际 v${String(newInfo.effectiveVersion)}`);

      const current = (await req(newR, { op: 'current', node: 'mig-node' })).current as JsonResponse;
      assert(current.version === 3, '新端当前生效版本接续为 v3');
      assert(
        JSON.stringify(current.config) === JSON.stringify({ routes: ['m3'] }),
        '新端接续的是完整配置（m3）',
      );

      // 新端在种子阶段没有任何本地真实写入，只有迁移带入的接续记录
      assert(newInfo.localWriteCount === 1, `新端仅 1 条迁移接续写入，实际 ${String(newInfo.localWriteCount)}`);
    });

    // ---- 测试 3：旧端冻结，迟到/在途写入不能生效，改由新端执行 -------
    await test('3. 旧端冻结：在途/迟到写入不能生效，任务改由新端完成', async () => {
      // 直接打旧端：冻结后 write 被稳定拒绝
      const frozenWrite = await oldR.request({
        op: 'write',
        node: 'mig-node',
        version: 99,
        config: { routes: ['stale-99'] },
        workerId: 'direct-stale',
      });
      assert(frozenWrite.ok === false && frozenWrite.error === 'node-frozen', '旧端写入应返回 node-frozen');
      const oldCurrent = (await req(oldR, { op: 'current', node: 'mig-node' })).current as JsonResponse;
      assert(oldCurrent.version === 3, '旧端生效版本不受迟到写入影响');

      // 迁移期间发布的 v4：worker 跟随 claim 路由，应写入新端并生效
      oneshot(h, 'm-v4', 'mig-node');
      await waitForState(h, 'mig-node', 4, 'effective', 8000);
      const newCurrent = (await req(newR, { op: 'current', node: 'mig-node' })).current as JsonResponse;
      assert(newCurrent.version === 4, '新版本只在新端生效');
      assert(
        JSON.stringify(newCurrent.config) === JSON.stringify({ routes: ['m4-during'] }),
        '新端生效的是 v4 完整配置',
      );

      // 旧端历史留痕里没有 v4（v4 从未写过旧端）
      const oldHistory = (await req(oldR, { op: 'history', node: 'mig-node' })).history as JsonResponse[];
      assert(!oldHistory.some((x) => x.version === 4), 'v4 不应出现在旧端');
    });

    // ---- 测试 4：缓存旧端地址的在途 worker（PIN_RECEIVER）被冻结兜底 --
    await test('4. 缓存旧端地址的在途 worker 写入被冻结拒绝，重新派发后在新端生效', async () => {
      await req(q, { op: 'publish', node: 'pin-node', version: 1, config: { routes: ['pin1'] } });
      const begin = await req(q, { op: 'migrate-begin', node: 'pin-node', targetAddr: newAddr });
      assert((begin.migration as JsonResponse).state === 'cutover', 'pin-node 切换完成');

      // PIN_RECEIVER worker 无视 claim 路由，强行写旧端 → node-frozen → 汇报 failed
      h.startWorker('pin-stuck', { NODE_FILTER: 'pin-node', ONESHOT: '1', PIN_RECEIVER: '1' });
      await h.waitUntil(
        'PIN worker 撞上冻结',
        async () => {
          const proc = h.get('worker:pin-stuck');
          const logs = (proc as ChildProcess & { logs: string[] }).logs.join('\n');
          return logs.includes('node-frozen') || logs.includes('已冻结');
        },
        8000,
      );
      await h.waitForExit('worker:pin-stuck', 5000).catch(() => undefined);

      // 任务回到 pending，正常 worker 在新端完成
      const rowBefore = (await req(q, { op: 'progress', node: 'pin-node', version: 1 })).rows as JsonResponse[];
      assert(rowBefore[0]!.state === 'pending', 'failed 汇报后任务应回到 pending 等待重新派发');
      oneshot(h, 'pin-ok', 'pin-node');
      await waitForState(h, 'pin-node', 1, 'effective', 8000);
      const cur = (await req(newR, { op: 'current', node: 'pin-node' })).current as JsonResponse;
      assert(cur.version === 1, 'pin-node 仅在新端生效');
    });

    // ---- 测试 5：新端后续发布仍防回退 -------------------------------
    await test('5. 切换后新端接续防回退：迟到旧版写入留痕但不生效，版本单调', async () => {
      // mig-node 当前新端生效 v4；发布 v5 生效后，再迟到写入更低的 v4b 版本号
      await req(q, { op: 'publish', node: 'mig-node', version: 5, config: { routes: ['m5'] } });
      oneshot(h, 'm-v5', 'mig-node');
      await waitForState(h, 'mig-node', 5, 'effective', 8000);

      // 直接向新端迟到写入一个更旧版本（模拟重排），应留痕但不生效
      const stale = await req(newR, {
        op: 'write',
        node: 'mig-node',
        version: 2,
        config: { routes: ['late-old'] },
        workerId: 'late-writer',
      });
      assert(stale.becameEffective === false, '迟到旧版不能在新端生效（防回退）');
      const cur = (await req(newR, { op: 'current', node: 'mig-node' })).current as JsonResponse;
      assert(cur.version === 5, '新端当前生效版本保持 v5');
    });

    // ---- 测试 6：迁移事实可判未结案、历史可查、传输量有界 -----------
    await test('6. 旧端退出后未结案版本仍可判定曾生效，已结案历史可查，传输量不随历史增长', async () => {
      // 构造大量已结案历史 + 少量未结案版本
      for (let v = 1; v <= 12; v++) {
        await req(q, { op: 'publish', node: 'hist-node', version: v, config: { v } });
      }
      h.startWorker('hist-drain', { NODE_FILTER: 'hist-node' });
      await h.waitUntil(
        'hist-node 12 版全部结案',
        async () => {
          const rows = (await req(q, { op: 'progress', node: 'hist-node' })).rows as JsonResponse[];
          return rows.length === 12 && rows.every((r) => r.state === 'effective' || r.state === 'skipped');
        },
        15_000,
      );
      await h.kill('worker:hist-drain');

      // 两条未结案：v13 被崩溃 worker 写入生效但未汇报；v14 完全没派发
      await req(q, { op: 'publish', node: 'hist-node', version: 13, config: { v: 13 } });
      h.startWorker('hist-crash', {
        NODE_FILTER: 'hist-node',
        CRASH_AFTER_WRITE: '1',
        ONESHOT: '1',
        DISABLE_HEARTBEAT: '1',
      });
      await h.waitForExit('worker:hist-crash', 8000);
      await req(q, { op: 'publish', node: 'hist-node', version: 14, config: { v: 14 } });

      const begin = await req(q, { op: 'migrate-begin', node: 'hist-node', targetAddr: newAddr });
      assert((begin.migration as JsonResponse).state === 'cutover', 'hist-node 切换完成');

      // 种子只带：1 个当前生效版本 + 2 条未结案事实，与 12 条已结案历史无关
      const info = (await req(newR, { op: 'migration-info', node: 'hist-node' })).info as JsonResponse;
      assert(info.factCount === 2, `迁移事实应恰好 2 条（未结案数），实际 ${String(info.factCount)}`);
      assert(info.effectiveVersion === 13, '接续的生效版本为 v13');

      // 关键：旧端此刻退出，之后仅凭新端仍能判定迁移前未结案版本
      await req(oldR, { op: 'shutdown' });
      await h.waitForExit('receiver', 5000);

      // v13：新端凭迁移事实回答“写入且曾生效”；v14：无写入。先等租约过期再补查
      await sleep(2000);
      const probes = (
        await req(newR, {
          op: 'probe',
          entries: [
            { node: 'hist-node', version: 13 },
            { node: 'hist-node', version: 14 },
          ],
        })
      ).results as JsonResponse[];
      assert(probes[0]!.written === true && probes[0]!.becameEffective === true, 'v13 凭事实判定曾生效');
      assert(probes[1]!.written === false, 'v14 凭事实判定从未写入');

      // 队列补查（只连新端）：v13 → effective，v14 回 pending
      await req(q, { op: 'reconcile' });
      const v13 = (await req(q, { op: 'progress', node: 'hist-node', version: 13 })).rows as JsonResponse[];
      const v14 = (await req(q, { op: 'progress', node: 'hist-node', version: 14 })).rows as JsonResponse[];
      assert(v13[0]!.state === 'effective', '旧端退出后 v13 仍能补查结案为 effective');
      assert(v14[0]!.state === 'pending', 'v14 无写入回到 pending');

      // 已结案历史进度仍可在队列侧查询（进度是队列库状态，不依赖旧端）
      const historyRows = (await req(q, { op: 'progress', node: 'hist-node' })).rows as JsonResponse[];
      assert(historyRows.length === 14, '全部 14 个版本进度仍可查');
      assert(historyRows[0]!.state === 'effective' || historyRows[0]!.state === 'skipped', '历史结案状态保留');

      // v14 重新派发到新端完成，迁移随之 done
      oneshot(h, 'hist-v14', 'hist-node');
      await waitForState(h, 'hist-node', 14, 'effective', 8000);
      const done = await waitForMigrationState(h, 'hist-node', 'done', 8000);
      assert(done.state === 'done', '迁移前版本全部结案后迁移 done');

      // 旧端用原库重启：冻结是持久化的，重启后该节点在旧端依然不可写（供后续测试与运维验证）
      await h.restartServer('receiver');
      const oldAfterRestart = (
        await req(h.receiverClient(), { op: 'migration-info', node: 'hist-node' })
      ).info as JsonResponse;
      assert(oldAfterRestart.frozen === true, '旧端重启后冻结状态仍持久保留');
    });

    // ---- 测试 7：队列/接收端用原库重启，同一次迁移继续完成 -----------
    await test('7. 队列与接收端用原库重启后，同一次迁移能继续完成', async () => {
      // 7a. 队列重启：迁移状态持久化，重启后自动续跑
      await req(q, { op: 'publish', node: 'restart-q', version: 1, config: { routes: ['rq1'] } });
      const begin = await req(q, { op: 'migrate-begin', node: 'restart-q', targetAddr: newAddr });
      const migrationId = (begin.migration as JsonResponse).migration_id as string;
      assert((begin.migration as JsonResponse).state === 'cutover', 'restart-q 已切换');

      await req(q, { op: 'shutdown' });
      await h.waitForExit('queue', 5000);
      await h.restartServer('queue'); // 同库重启，启动即 pumpMigrations
      const q2 = h.queueClient();
      const after = (await req(q2, { op: 'migrate-status', node: 'restart-q' })).migration as JsonResponse;
      assert(after.migration_id === migrationId && after.state === 'cutover', '重启后是同一次迁移且状态保留');

      // 新端接续信息仍在（独立库未动），发布后在新端完成，迁移收尾 done
      await req(q2, { op: 'publish', node: 'restart-q', version: 2, config: { routes: ['rq2'] } });
      oneshot(h, 'rq-v2', 'restart-q');
      await waitForState(h, 'restart-q', 2, 'effective', 8000);
      // v1 在切换时未结案，补查/重新派发后也结案，迁移才能 done
      await h.waitUntil(
        'restart-q migration done',
        async () => {
          const m = (await req(q2, { op: 'migrate-status', node: 'restart-q' })).migration as JsonResponse;
          return m.state === 'done';
        },
        10_000,
      );

      // 7b. 新接收端重启：种子/冻结接续信息持久化，重启后仍能查证并继续接收写入
      await req(q2, { op: 'publish', node: 'restart-r', version: 1, config: { routes: ['rr1'] } });
      await req(q2, { op: 'migrate-begin', node: 'restart-r', targetAddr: newAddr });
      await h.restartExtraReceiver('new'); // 新端同库重启
      const info = (
        await req(h.extraReceiverClient('new'), { op: 'migration-info', node: 'restart-r' })
      ).info as JsonResponse;
      assert(info.seeded === true, '新端重启后迁移种子仍在');

      oneshot(h, 'rr-v1', 'restart-r');
      await waitForState(h, 'restart-r', 1, 'effective', 8000);
      const cur = (
        await req(h.extraReceiverClient('new'), { op: 'current', node: 'restart-r' })
      ).current as JsonResponse;
      assert(cur.version === 1, '新端重启后继续承接该节点写入并生效');
    });

    // ---- 测试 8：目标端不可达时不切路由，恢复后同一次迁移续跑完成 ----
    await test('8. 种子投递失败时迁移停在 preparing 不切路由，目标端恢复后自动续跑', async () => {
      const qc = h.queueClient();
      await req(qc, { op: 'publish', node: 'unreach', version: 1, config: { routes: ['u1'] } });
      oneshot(h, 'u-v1', 'unreach');
      await waitForState(h, 'unreach', 1, 'effective', 8000);

      // 选一个没有进程监听的端口作为“暂时不可达的目标端”
      const deadAddr = `127.0.0.1:${h.nextPort()}`;
      // 同步推进会因目标不可达而超时/报错，但迁移记录已落库为 preparing，由周期任务续跑。
      let begin: JsonResponse;
      try {
        begin = await req(qc, { op: 'migrate-begin', node: 'unreach', targetAddr: deadAddr });
      } catch {
        begin = { ok: false, retryable: true };
      }
      assert(begin.ok === false && begin.retryable === true, '目标不可达应返回可重试错误（或请求超时）');
      const stuck = (await req(h.queueClient(), { op: 'migrate-status', node: 'unreach' })).migration as JsonResponse;
      assert(stuck.state === 'preparing', '种子未成功前必须停在 preparing');

      // 关键：preparing 期间 claim 仍路由旧端（旧端虽冻结，新写入 failed 重试而非误投空端）
      const claim = await req(h.queueClient(), { op: 'claim', workerId: 'route-probe', node: 'unreach' });
      assert(claim.claimed === false || claim.receiverAddr === `127.0.0.1:${h.receiverPort}`,
        'preparing 阶段不得把写入路由到不可达的新端');

      // 旧端已冻结（冻结先于种子），但状态可查
      const oldInfo = (await req(h.receiverClient(), { op: 'migration-info', node: 'unreach' })).info as JsonResponse;
      assert(oldInfo.frozen === true, '旧端冻结已持久化，重启也不会放开写入');

      // 现在在 deadAddr 上真正拉起接收端（同地址），周期 pump 应自动续跑并完成同一次迁移。
      // 无未结案版本时可能直接走到 done，因此等待 cutover/done 任一已切换状态。
      const recoverName = 'recovered';
      const recoverPort = Number(deadAddr.split(':')[1]);
      await h.startExtraReceiverOnPort(recoverName, recoverPort);
      await h.waitUntil(
        'unreach migration cutover/done',
        async () => {
          const m = (await req(h.queueClient(), { op: 'migrate-status', node: 'unreach' })).migration as JsonResponse;
          return m.state === 'cutover' || m.state === 'done';
        },
        10_000,
      );
      const recovered = (await req(h.queueClient(), { op: 'migrate-status', node: 'unreach' })).migration as JsonResponse;
      assert(recovered.target_addr === deadAddr, '恢复后完成的是同一次迁移');

      // 后续发布在恢复的新端生效
      await req(qc, { op: 'publish', node: 'unreach', version: 2, config: { routes: ['u2'] } });
      oneshot(h, 'u-v2', 'unreach');
      await waitForState(h, 'unreach', 2, 'effective', 8000);
      const cur = (
        await req(h.extraReceiverClient(recoverName), { op: 'current', node: 'unreach' })
      ).current as JsonResponse;
      assert(cur.version === 2, '恢复后的新端承接写入并接续生效版本');
    });
  } finally {
    clearTimeout(globalTimer);
    await h.cleanup();
  }

  console.log('\n================ 节点迁移测试结果 ================');
  let failed = 0;
  for (const r of results) {
    console.log(`${r.ok ? 'PASS' : 'FAIL'}  ${r.name} (${r.ms}ms)${r.detail ? ` — ${r.detail}` : ''}`);
    if (!r.ok) failed += 1;
  }
  console.log('=================================================');
  console.log(`共 ${results.length} 项，失败 ${failed} 项`);
  process.exit(failed === 0 ? 0 : 1);
}

main().catch((err: unknown) => {
  console.error('迁移测试运行器崩溃:', err);
  process.exit(1);
});
