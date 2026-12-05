/**
 * 集成测试：一条命令启动全部组件（队列 + 接收端 + 多个 worker 子进程），
 * 覆盖：
 *   1. 提交幂等与进度查询
 *   2. 同节点积压只允许领取最新版
 *   3. 租约超时换手 + 只有当前领取者能确认
 *   4. 版本交错写入：旧版卡在途中，新版另进程领取且防回退
 *   5. 写入后失联（crash）→ 队列/接收端独立重启 → 补查正确区分曾经生效/跳过
 *   6. 补查工作量只随未结案版本增长，不随已结案历史增长
 *
 * 运行：npm run test:integration   （预算 80 秒，实际约 30 秒内）
 */
import type { ChildProcess } from 'node:child_process';
import { Harness, req, assert, waitForState, directWrite } from './harness.js';
import type { JsonClient, JsonResponse } from '../src/common/protocol.js';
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

async function main(): Promise<void> {
  const h = await Harness.create();
  const globalTimer = setTimeout(() => {
    console.error('\n⏱ 整体测试超过 110 秒，强制失败');
    process.exit(2);
  }, 110_000);
  globalTimer.unref();

  try {
    await h.startServer('receiver');
    await h.startServer('queue');

    // ---- 测试 1：提交幂等与进度查询 ------------------------------------
    await test('1. 提交幂等：同节点同版本重发是同一条发布，版本号递增', async () => {
      const q = h.queueClient();
      try {
        const first = await req(q, {
          op: 'publish',
          node: 'build-A',
          version: 1,
          config: { routes: ['cache-1'] },
        });
        assert(first.created === true, '首次提交应 created=true');
        const second = await req(q, {
          op: 'publish',
          node: 'build-A',
          version: 1,
          config: { routes: ['cache-1-重复'] },
        });
        assert(second.created === false, '同 node+version 重发应 created=false');

        await req(q, { op: 'publish', node: 'build-A', version: 2, config: { routes: ['cache-2'] } });
        const rows = (await req(q, { op: 'progress', node: 'build-A' })).rows as JsonResponse[];
        assert(rows.length === 2, `build-A 应有 2 条发布，实际 ${rows.length}`);
        assert(rows[0]!.version === 1 && rows[1]!.version === 2, '版本按递增排列');

        // 无节点过滤的 worker 应跨节点领取；build-A 两版积压时只拿最新 v2
        h.startWorker('A-drain', { NODE_FILTER: 'build-A', ONESHOT: '1' });
        await waitForState(h, 'build-A', 2, 'effective', 8000);
        // v2 生效后 v1 结案 skipped
        await h.waitUntil(
          'build-A v1 skipped',
          async () => {
            const r = (await req(q, { op: 'progress', node: 'build-A', version: 1 })).rows as JsonResponse[];
            return r[0]?.state === 'skipped';
          },
          5000,
        );
      } finally {
        q.close();
        await h.waitForExit('worker:A-drain', 3000).catch(() => undefined);
      }
    });

    // ---- 测试 2：积压时只允许领取最新版 --------------------------------
    await test('2. 同节点积压多版本时，只允许领取最新版', async () => {
      const q = h.queueClient();
      try {
        for (const v of [1, 2, 3]) {
          await req(q, { op: 'publish', node: 'build-B', version: v, config: { v } });
        }
        // 用专用 worker 领取 build-B 最新版，但延迟处理，先观察 claim 返回
        h.startWorker('b-stuck', {
          NODE_FILTER: 'build-B',
          PRE_WRITE_DELAY_MS: '3000',
          ONESHOT: '1',
        });
        await h.waitUntil(
          'build-B v3 被领取',
          async () => {
            const row = (await req(q, { op: 'progress', node: 'build-B', version: 3 })).rows as JsonResponse[];
            return row[0]?.state === 'dispatched';
          },
          5000,
        );
        // v3 在途时，其他 worker 不能领取 v1/v2
        const claim = await req(q, { op: 'claim', workerId: 'probe-worker' });
        assert(claim.claimed === false || claim.node !== 'build-B', 'build-B 旧版不得被领取');
        const v1 = (await req(q, { op: 'progress', node: 'build-B', version: 1 })).rows as JsonResponse[];
        assert(v1[0]!.state === 'pending', '旧版保持 pending');
      } finally {
        q.close();
      }
      // 等卡住的 worker 自然完成并退出
      await h.waitForExit('worker:b-stuck', 8000).catch(() => undefined);
      await waitForState(h, 'build-B', 3, 'effective');
      // v3 生效后，更老的未结案版本结案为 skipped（从未生效）
      await h.waitUntil(
        'build-B v1/v2 skipped',
        async () => {
          const c = h.queueClient();
          try {
            const rows = (await req(c, { op: 'progress', node: 'build-B' })).rows as JsonResponse[];
            return rows[0]!.state === 'skipped' && rows[1]!.state === 'skipped';
          } finally {
            c.close();
          }
        },
        5000,
      );
    });

    // ---- 测试 3：租约超时换手 + 旧领取者的授权失效 ---------------------
    await test('3. 领取超时可换手：旧授权立刻失效，新领取者凭新授权生效，旧写入被闸门拒绝', async () => {
      const q = h.queueClient();
      try {
        await req(q, { op: 'publish', node: 'build-C', version: 1, config: { routes: ['c1'] } });

        // worker-C1 领取但停止续租（模拟卡死），且延迟超过租约时长
        h.startWorker('C1', {
          NODE_FILTER: 'build-C',
          DISABLE_HEARTBEAT: '1',
          PRE_WRITE_DELAY_MS: '4000',
        });
        await h.waitUntil(
          'C1 领取 build-C',
          async () => {
            const row = (await req(q, { op: 'progress', node: 'build-C', version: 1 })).rows as JsonResponse[];
            return row[0]?.state === 'dispatched' && row[0]?.leaseOwner === 'C1';
          },
          5000,
        );
        const c1Row = (await req(q, { op: 'progress', node: 'build-C', version: 1 })).rows as JsonResponse[];
        const c1WriteAttempt = c1Row[0]!.writeAttempt as number;

        // 接收端已登记 C1 的授权，绑定 worker/token/轮次/完整配置/租约有效期
        const r0 = h.receiverClient();
        const grantBefore = (await req(r0, { op: 'grant', node: 'build-C', version: 1 })).grant as JsonResponse;
        assert(grantBefore.workerId === 'C1', '接收端应登记 C1 的写入授权');
        assert(grantBefore.writeAttempt === c1WriteAttempt, '授权轮次与队列 writeAttempt 一致');
        r0.close();

        // 等租约（1.5s）超时后再启动接手者，避免 ONESHOT 空轮询退出
        await sleep(2000);
        h.startWorker('C2', { NODE_FILTER: 'build-C', ONESHOT: '1' });

        // 等 C1 的延迟结束：它的迟到写入被授权闸门拒绝（旧授权过期且已被换手撤销）
        await h.waitUntil(
          'C1 迟到写入被授权闸门拒绝',
          async () => {
            const proc = h.get('worker:C1');
            const logs = (proc as ChildProcess & { logs: string[] }).logs.join('\n');
            return logs.includes('stale-grant') && logs.includes('授权闸门拒绝');
          },
          8000,
        );

        await waitForState(h, 'build-C', 1, 'effective', 10_000);

        const finalRow = (await req(q, { op: 'progress', node: 'build-C', version: 1 })).rows as JsonResponse[];
        assert(finalRow[0]!.state === 'effective', 'C2 接手后应生效');
        assert(
          (finalRow[0]!.writeAttempt as number) > c1WriteAttempt,
          '换手后 writeAttempt 递增',
        );

        // 新授权已替换旧授权：授权持有者变为 C2
        const r1 = h.receiverClient();
        try {
          const grantAfter = (await req(r1, { op: 'grant', node: 'build-C', version: 1 })).grant as JsonResponse;
          assert(grantAfter.workerId === 'C2', '换手后接收端授权应属于 C2');
          assert(grantAfter.revokedAt === null, '当前授权未被撤销');
        } finally {
          r1.close();
        }

        const stillEffective = (await req(q, { op: 'progress', node: 'build-C', version: 1 }))
          .rows as JsonResponse[];
        assert(stillEffective[0]!.state === 'effective', '旧领取者的迟到写入不能改变结案状态');
      } finally {
        q.close();
        await h.kill('worker:C1');
        await h.waitForExit('worker:C2', 3000).catch(() => undefined);
      }

      // 接收端留痕：C1 的写入被拒未落地，只有 C2 的一条有效 write 记录；拒绝审计可查
      const r = h.receiverClient();
      try {
        const history = (await req(r, { op: 'history', node: 'build-C' })).history as JsonResponse[];
        assert(history.length === 1 && history[0]!.becameEffective === true, '被拒写入不得落地，仅保留一条有效写入');
        assert(history[0]!.writerWorker === 'C2', '落地写入来自新领取者 C2');
        const rejections = (await req(r, { op: 'rejections', node: 'build-C' })).rejections as JsonResponse[];
        assert(rejections.length >= 1, '授权闸门拒绝必须持久留痕');
        assert(rejections.every((x) => x.reason === 'stale-grant'), '旧领取者的拒绝原因是 stale-grant');
      } finally {
        r.close();
      }
    });

    // ---- 测试 4：版本交错，旧版卡途中新版并行生效，防回退 + 授权闸门 ----
    await test('4. 版本交错：旧版卡途中授权过期被闸门拒绝，新版先生效，重派后的旧版不回退配置', async () => {
      const q = h.queueClient();
      try {
        await req(q, { op: 'publish', node: 'build-D', version: 1, config: { routes: ['d-old'] } });
        h.startWorker('D1', { NODE_FILTER: 'build-D', PRE_WRITE_DELAY_MS: '3500', DISABLE_HEARTBEAT: '1' });
        await h.waitUntil(
          'D1 领取 v1',
          async () => {
            const row = (await req(q, { op: 'progress', node: 'build-D', version: 1 })).rows as JsonResponse[];
            return row[0]?.state === 'dispatched';
          },
          5000,
        );

        // v1 租约超时后发布 v2，另一个 worker 领取并率先完成
        await req(q, { op: 'publish', node: 'build-D', version: 2, config: { routes: ['d-new'] } });
        await sleep(2000); // 等 v1 租约超时，避免 ONESHOT worker 空轮询退出
        h.startWorker('D2', { NODE_FILTER: 'build-D', ONESHOT: '1' });

        // D1 的迟到写入被授权闸门拒绝（旧授权过期且已被撤销），未在接收端落地
        await h.waitUntil(
          'D1 迟到写入被闸门拒绝',
          async () => {
            const proc = h.get('worker:D1');
            const logs = (proc as ChildProcess & { logs: string[] }).logs.join('\n');
            return logs.includes('授权闸门拒绝') && logs.includes('stale-grant');
          },
          8000,
        );
        await waitForState(h, 'build-D', 2, 'effective', 10_000);

        const r = h.receiverClient();
        try {
          const current = (await req(r, { op: 'current', node: 'build-D' })).current as JsonResponse;
          assert(current.version === 2, `当前生效必须停留在 v2，实际 v${String(current.version)}`);
          // 被拒的旧版写入没有落地：history 里暂时只有 v2
          const historyBefore = (await req(r, { op: 'history', node: 'build-D' })).history as JsonResponse[];
          assert(
            historyBefore.every((x) => x.version !== 1),
            '授权闸门拒绝的旧版写入不得落地',
          );
          const rejections = (await req(r, { op: 'rejections', node: 'build-D' })).rejections as JsonResponse[];
          assert(rejections.some((x) => x.version === 1 && x.reason === 'stale-grant'), 'v1 拒绝记录可审计');
        } finally {
          r.close();
        }
        // D1 汇报 failed 后 v1 回到 pending；由另一个 worker 凭新一轮授权重写。
        // 此时 v2 已生效，v1 写入留痕但 becameEffective=false，配置仍然不回退。
        h.startWorker('D3', { NODE_FILTER: 'build-D' });
        await h.waitUntil(
          'v1 重派后写入留痕',
          async () => {
            const c = h.receiverClient();
            try {
              const history = (await req(c, { op: 'history', node: 'build-D' })).history as JsonResponse[];
              return history.some((x) => x.version === 1);
            } finally {
              c.close();
            }
          },
          10_000,
        );

        const r2 = h.receiverClient();
        try {
          const current = (await req(r2, { op: 'current', node: 'build-D' })).current as JsonResponse;
          assert(current.version === 2, `重派后的旧版写入不能回退配置，当前仍为 v2，实际 v${String(current.version)}`);
          const history = (await req(r2, { op: 'history', node: 'build-D' })).history as JsonResponse[];
          const v1 = history.find((x) => x.version === 1)!;
          const v2 = history.find((x) => x.version === 2)!;
          assert(v1.becameEffective === false, '迟到旧版写入不得生效（防回退）');
          assert(v2.becameEffective === true, '新版应生效');
        } finally {
          r2.close();
        }

        // 队列侧：v2 effective，v1 skipped
        await h.waitUntil(
          'build-D v1 结案 skipped',
          async () => {
            const rows = (await req(q, { op: 'progress', node: 'build-D' })).rows as JsonResponse[];
            return rows[0]!.state === 'skipped' && rows[1]!.state === 'effective';
          },
          8000,
        );
      } finally {
        q.close();
        await h.kill('worker:D1');
        await h.kill('worker:D3');
        await h.waitForExit('worker:D2', 3000).catch(() => undefined);
      }
    });

    // ---- 测试 5：写入后失联 + 双端独立重启 + 补查结案 ------------------
    await test('5. 写入后失联：独立重启队列与接收端，补查区分“曾经生效”与“跳过”', async () => {
      const q = h.queueClient();
      try {
        // 节点 E：v1 会被崩溃 worker 写入并生效，然后硬退出（未汇报）
        await req(q, { op: 'publish', node: 'build-E', version: 1, config: { routes: ['e1'] } });
        h.startWorker('E-crash', {
          NODE_FILTER: 'build-E',
          CRASH_AFTER_WRITE: '1',
          ONESHOT: '1',
          DISABLE_HEARTBEAT: '1',
        });
        const code = await h.waitForExit('worker:E-crash', 8000);
        assert(code === 42, `崩溃夹具应以 42 退出，实际 ${String(code)}`);

        // 队列仍显示 dispatched（未汇报）
        const stuck = (await req(q, { op: 'progress', node: 'build-E', version: 1 })).rows as JsonResponse[];
        assert(stuck[0]!.state === 'dispatched', '汇报前队列应停留在 dispatched');

        // 节点 F：发布但从不派发，验证未写入的超时任务重启后回 pending 重试
        await req(q, { op: 'publish', node: 'build-F', version: 1, config: { routes: ['f1'] } });

        // 先独立重启接收端，再独立重启队列（两端数据库均持久化）
        const rConn = h.receiverClient();
        await req(rConn, { op: 'shutdown' });
        await h.waitForExit('receiver', 5000);
        await req(q, { op: 'shutdown' });
        await h.waitForExit('queue', 5000);

        await h.startServer('receiver');
        await h.startServer('queue'); // 启动即对未结案版本执行 reconcile
      } finally {
        q.close();
      }

      const q2 = h.queueClient();
      try {
        await h.waitUntil(
          'build-E v1 补查为 effective（曾经生效可查证）',
          async () => {
            const row = (await req(q2, { op: 'progress', node: 'build-E', version: 1 })).rows as JsonResponse[];
            return row[0]?.state === 'effective';
          },
          15_000,
        );

        // build-F 无写入记录 → 回到 pending，随后正常 worker 完成
        const fBefore = (await req(q2, { op: 'progress', node: 'build-F', version: 1 })).rows as JsonResponse[];
        assert(fBefore[0]!.state === 'pending', '无写入的超时任务应回到 pending 等待重新派发');
        h.startWorker('F-fix', { NODE_FILTER: 'build-F', ONESHOT: '1' });
        await waitForState(h, 'build-F', 1, 'effective', 8000);
      } finally {
        q2.close();
      }

      // 另一个分支：写入过但从未生效 → 补查为 skipped
      const q3 = h.queueClient();
      try {
        // 先让 v2 生效，再让崩溃 worker 写 v1（v1 写入留痕但不生效）
        await req(q3, { op: 'publish', node: 'build-G', version: 2, config: { routes: ['g2'] } });
        h.startWorker('G-v2', { NODE_FILTER: 'build-G', ONESHOT: '1' });
        await waitForState(h, 'build-G', 2, 'effective', 8000);
        await req(q3, { op: 'publish', node: 'build-G', version: 1, config: { routes: ['g1'] } });
        h.startWorker('G-crash', {
          NODE_FILTER: 'build-G',
          CRASH_AFTER_WRITE: '1',
          ONESHOT: '1',
          DISABLE_HEARTBEAT: '1',
        });
        await h.waitForExit('worker:G-crash', 8000);
        // 直接向接收端确认 v1 写入但未生效
        const r = h.receiverClient();
        try {
          const probe = (
            await req(r, { op: 'probe', entries: [{ node: 'build-G', version: 1 }] })
          ).results as JsonResponse[];
          assert(probe[0]!.written === true && probe[0]!.becameEffective === false, 'v1 写入留痕但未生效');
        } finally {
          r.close();
        }
        // 手工触发补查：租约（1.5s）过期后，v1 应被补查为 skipped
        await sleep(2000);
        await req(q3, { op: 'reconcile' });
        const row = (await req(q3, { op: 'progress', node: 'build-G', version: 1 })).rows as JsonResponse[];
        assert(row[0]!.state === 'skipped', '写入过但从未生效的版本补查后应为 skipped');
      } finally {
        q3.close();
        await h.waitForExit('worker:G-v2', 3000).catch(() => undefined);
      }
    });

    // ---- 测试 6：补查工作量不随已结案历史增长 --------------------------
    await test('6. 补查跨进程数据量只随未结案版本增长，不随已结案历史增长', async () => {
      const q = h.queueClient();
      try {
        for (let v = 1; v <= 20; v++) {
          await req(q, { op: 'publish', node: 'build-H', version: v, config: { v } });
        }
        h.startWorker('H-rest', { NODE_FILTER: 'build-H' });
        await h.waitUntil(
          'build-H 20 个版本全部结案',
          async () => {
            const hStats = (await req(q, { op: 'progress', node: 'build-H' })).rows as JsonResponse[];
            return (
              hStats.length === 20 && hStats.every((r) => r.state === 'effective' || r.state === 'skipped')
            );
          },
          30_000,
        );
        await h.kill('worker:H-rest');

        // 制造 1 个未结案版本，然后触发补查：probe 批次应只含未结案版本
        await req(q, { op: 'publish', node: 'build-I', version: 1, config: { routes: ['i1'] } });
        const before = (await req(q, { op: 'stats' })).stats as JsonResponse;

        // 记录接收端侧的补查指标，手工触发一次 reconcile
        const rMetrics = h.receiverClient();
        const baseline = (await req(rMetrics, { op: 'probe-metrics' })).metrics as JsonResponse;
        const reconcileRes = await req(q, { op: 'reconcile' });
        const after = reconcileRes.stats as JsonResponse;
        const afterMetrics = (await req(rMetrics, { op: 'probe-metrics' })).metrics as JsonResponse;
        assert(
          (before.total as number) >= 25 && (after.open as number) >= 1,
          `历史已结案 ${String(before.total)} 条，仍有未结案 ${String(after.open)} 条`,
        );
        const batchEntries = (afterMetrics.probeEntryTotal as number) - (baseline.probeEntryTotal as number);
        assert(
          batchEntries === (after.open as number),
          `补查跨进程条目数 ${batchEntries} 应等于当前未结案数 ${String(after.open)}，与 25+ 条已结案历史无关`,
        );

        // build-I 从未写入，补查后仍保持 pending（open 不减少）
        const iRow = (await req(q, { op: 'progress', node: 'build-I', version: 1 })).rows as JsonResponse[];
        assert(iRow[0]!.state === 'pending', '无写入记录的版本补查后保持 pending');

        // 最后把它处理掉，验证系统仍可继续
        h.startWorker('I-fix', { NODE_FILTER: 'build-I', ONESHOT: '1' });
        await waitForState(h, 'build-I', 1, 'effective', 8000);
        const finalStats = (await req(q, { op: 'stats' })).stats as JsonResponse;
        assert((finalStats.open as number) === 0, '全部结案后 open=0');
      } finally {
        q.close();
      }
    });

    // ---- 测试 7：写入授权闸门（伪造/篡改/幂等/换手即失效） -------------
    await test('7. 接收端只接受有效授权且节点/版本/完整原配置匹配的写入，同授权重写幂等', async () => {
      const q = h.newQueueConnection();
      try {
        await req(q, { op: 'publish', node: 'build-J', version: 1, config: { routes: ['j1'], ttl: 60 } });

        // 7.1 未登记授权的裸写入直接拒绝
        const bare = await directWrite(h, {
          node: 'build-J',
          version: 1,
          config: { routes: ['j1'], ttl: 60 },
          workerId: 'intruder',
        });
        assert(bare.ok === false && bare.error === 'unauthorized-write', `裸写入应被拒绝，实际 ${String(bare.error)}`);

        // 7.2 真实领取：用带延迟的 worker 占住租约，拿到授权参数后由测试直接验证闸门
        h.startWorker('J-hold', {
          NODE_FILTER: 'build-J',
          PRE_WRITE_DELAY_MS: '60000',
          DISABLE_HEARTBEAT: '1',
        });
        await h.waitUntil(
          'J-hold 领取 build-J v1',
          async () => {
            const row = (await req(q, { op: 'progress', node: 'build-J', version: 1 })).rows as JsonResponse[];
            return row[0]?.state === 'dispatched' && row[0]?.leaseOwner === 'J-hold';
          },
          5000,
        );
        const held = (await req(q, { op: 'progress', node: 'build-J', version: 1 })).rows as JsonResponse[];
        const rc = h.newReceiverConnection();
        const grant = (await req(rc, { op: 'grant', node: 'build-J', version: 1 })).grant as JsonResponse;
        const validPayload = {
          node: 'build-J',
          version: 1,
          config: { routes: ['j1'], ttl: 60 },
          workerId: 'J-hold',
          leaseToken: grant.leaseToken,
          writeAttempt: grant.writeAttempt,
        };
        try {
          // 7.3 伪造 token / 轮次 / worker 均被拒
          const forgedToken = await directWrite(h, { ...validPayload, leaseToken: 'forged-token' });
          assert(forgedToken.ok === false && forgedToken.error === 'stale-grant', '伪造 leaseToken 必须被拒');
          const forgedAttempt = await directWrite(h, { ...validPayload, writeAttempt: 99 });
          assert(forgedAttempt.ok === false && forgedAttempt.error === 'stale-grant', '伪造 writeAttempt 必须被拒');
          const forgedWorker = await directWrite(h, { ...validPayload, workerId: 'somebody-else' });
          assert(forgedWorker.ok === false && forgedWorker.error === 'stale-grant', 'worker 不匹配必须被拒');

          // 7.4 节点/版本不匹配：授权只对 build-J@v1 有效
          const wrongNode = await directWrite(h, { ...validPayload, node: 'build-JX' });
          assert(wrongNode.ok === false && wrongNode.error === 'unauthorized-write', '节点不匹配必须被拒');
          const wrongVersion = await directWrite(h, { ...validPayload, version: 2 });
          assert(wrongVersion.ok === false && wrongVersion.error === 'unauthorized-write', '版本不匹配必须被拒');

          // 7.5 完整原配置必须一致：任何字段篡改都被拒
          const tampered = await directWrite(h, { ...validPayload, config: { routes: ['j1'], ttl: 999 } });
          assert(tampered.ok === false && tampered.error === 'config-mismatch', '配置被篡改必须被拒');
          const missingField = await directWrite(h, { ...validPayload, config: { routes: ['j1'] } });
          assert(missingField.ok === false && missingField.error === 'config-mismatch', '配置缺字段必须被拒');

          // 7.6 有效授权写入成功；同授权同版本重写幂等（duplicate=true，结论不变，仅一条留痕）
          const first = await directWrite(h, validPayload);
          assert(first.ok === true && first.becameEffective === true && first.duplicate === false, '有效授权首次写入应生效');
          const second = await directWrite(h, validPayload);
          assert(
            second.ok === true && second.duplicate === true && second.becameEffective === true,
            '同版本授权重写必须幂等',
          );
          const history = (await req(rc, { op: 'history', node: 'build-J' })).history as JsonResponse[];
          assert(history.length === 1, '幂等重写不得产生第二条写入留痕');
        } finally {
          rc.close();
        }

        // 被拒写入均未落地：history 仍只有 7.6 的一条
        const rc3 = h.newReceiverConnection();
        try {
          const history = (await req(rc3, { op: 'history', node: 'build-J' })).history as JsonResponse[];
          assert(history.length === 1 && history[0]!.writerWorker === 'J-hold', '被拒写入不得落地');
        } finally {
          rc3.close();
        }
        // 防止未使用变量告警
        assert(held[0]!.leaseOwner === 'J-hold', '占用期间持有者为 J-hold');

        // 7.7 换手即失效（在独立节点 build-J2 上进行，保证该版本仍未结案可被重新领取）：
        // 旧持有者停续租 → 租约超时 → 新 worker 领取并登记新一轮授权，旧授权立即不能写入。
        await req(q, { op: 'publish', node: 'build-J2', version: 1, config: { routes: ['j2'] } });
        h.startWorker('J2-old', {
          NODE_FILTER: 'build-J2',
          DISABLE_HEARTBEAT: '1',
          PRE_WRITE_DELAY_MS: '60000',
        });
        await h.waitUntil(
          'J2-old 领取 build-J2',
          async () => {
            const row = (await req(q, { op: 'progress', node: 'build-J2', version: 1 })).rows as JsonResponse[];
            return row[0]?.state === 'dispatched' && row[0]?.leaseOwner === 'J2-old';
          },
          5000,
        );
        const rcOld = h.newReceiverConnection();
        const oldGrantJ2 = (await req(rcOld, { op: 'grant', node: 'build-J2', version: 1 })).grant as JsonResponse;
        rcOld.close();
        const oldPayload = {
          node: 'build-J2',
          version: 1,
          config: { routes: ['j2'] },
          workerId: 'J2-old',
          leaseToken: oldGrantJ2.leaseToken,
          writeAttempt: oldGrantJ2.writeAttempt,
        };
        await h.kill('worker:J2-old');
        await sleep(2000); // 租约 1.5s 超时
        h.startWorker('J2-new', { NODE_FILTER: 'build-J2' }); // 常驻轮询，接手后完成
        await waitForState(h, 'build-J2', 1, 'effective', 10_000);
        const rc4 = h.newReceiverConnection();
        try {
          const newGrant = (await req(rc4, { op: 'grant', node: 'build-J2', version: 1 })).grant as JsonResponse;
          assert(
            newGrant.workerId === 'J2-new' &&
              (newGrant.writeAttempt as number) > (oldGrantJ2.writeAttempt as number),
            '换手后授权应属于新领取者且轮次递增',
          );
          // 旧 token 即便节点/版本/配置全对，也因授权被撤销而被拒
          const staleOld = await directWrite(h, oldPayload);
          assert(staleOld.ok === false && staleOld.error === 'stale-grant', '换手后旧授权必须立即失效');
          const rejections = (await req(rc4, { op: 'rejections', node: 'build-J' })).rejections as JsonResponse[];
          const reasons = new Set(rejections.map((x) => x.reason));
          assert(
            reasons.has('unauthorized-write') && reasons.has('stale-grant') && reasons.has('config-mismatch'),
            `三类拒绝都应留痕，实际 ${[...reasons].join(',')}`,
          );
        } finally {
          rc4.close();
        }
      } finally {
        q.close();
        await h.kill('worker:J-hold');
        await h.kill('worker:J2-old');
        await h.kill('worker:J2-new');
      }
    });

    // ---- 测试 8：离线窗口、重启与授权生命周期 --------------------------
    await test('8. 队列/接收端短暂离线与重启：有效授权可补登写入，队列重启不恢复过期授权，换手后新领取可写', async () => {
      const q = h.newQueueConnection();
      let q2: JsonClient | null = null;
      try {
        // 8.1 接收端短暂离线：发布并让 worker 开始领取后停掉接收端，
        // claim 的授权登记在退避重试；接收端恢复后有效领取仍能完成写入。
        await req(q, { op: 'publish', node: 'build-K', version: 1, config: { routes: ['k1'] } });
        const rConn0 = h.newReceiverConnection();
        await req(rConn0, { op: 'shutdown' });
        rConn0.close();
        await h.waitForExit('receiver', 5000);
        h.resetConnections();
        h.startWorker('K-wait', { NODE_FILTER: 'build-K' }); // 接收端离线期间启动，claim 会等待授权登记
        await sleep(800);
        await h.startServer('receiver'); // 接收端恢复
        h.resetConnections();
        await waitForState(h, 'build-K', 1, 'effective', 12_000);
        const r1 = h.newReceiverConnection();
        try {
          const current = (await req(r1, { op: 'current', node: 'build-K' })).current as JsonResponse;
          assert(current.version === 1, '接收端离线窗口后，有效领取仍应写入生效');
        } finally {
          r1.close();
        }
        await h.kill('worker:K-wait');

        // 8.2 队列重启不恢复过期授权：制造一个已过期且已换手的旧授权
        await req(q, { op: 'publish', node: 'build-L', version: 1, config: { routes: ['l1'] } });
        h.startWorker('L-old', {
          NODE_FILTER: 'build-L',
          DISABLE_HEARTBEAT: '1',
          PRE_WRITE_DELAY_MS: '60000',
        });
        await h.waitUntil(
          'L-old 领取 build-L',
          async () => {
            const row = (await req(q, { op: 'progress', node: 'build-L', version: 1 })).rows as JsonResponse[];
            return row[0]?.state === 'dispatched' && row[0]?.leaseOwner === 'L-old';
          },
          5000,
        );
        const r2 = h.newReceiverConnection();
        const oldGrant = (await req(r2, { op: 'grant', node: 'build-L', version: 1 })).grant as JsonResponse;
        r2.close();
        await sleep(2000); // 租约过期
        h.startWorker('L-new', { NODE_FILTER: 'build-L', ONESHOT: '1' });
        await waitForState(h, 'build-L', 1, 'effective', 8000);

        // 重启队列（接收端不动）：重启后周期补查会重登“当前有效租约”，但旧授权早已被换手撤销
        const qRestart = h.newQueueConnection();
        await req(qRestart, { op: 'shutdown' });
        qRestart.close();
        await h.waitForExit('queue', 5000);
        await h.restartServer('queue');
        q2 = h.newQueueConnection();
        const r3 = h.newReceiverConnection();
        try {
          const grantAfter = (await req(r3, { op: 'grant', node: 'build-L', version: 1 })).grant as JsonResponse;
          assert(grantAfter.workerId === 'L-new', '队列重启后授权仍属于换手后的新领取者');
          const oldStillRejected = await directWrite(h, {
            node: 'build-L',
            version: 1,
            config: { routes: ['l1'] },
            workerId: 'L-old',
            leaseToken: oldGrant.leaseToken,
            writeAttempt: oldGrant.writeAttempt,
          });
          assert(oldStillRejected.ok === false && oldStillRejected.error === 'stale-grant',
            '队列重启不得让过期/已换手的旧授权复活');
        } finally {
          r3.close();
        }

        // 8.3 接收端重启后，队列补查重登有效授权，合法续租/在途领取仍可写入
        await req(q2!, { op: 'publish', node: 'build-M', version: 1, config: { routes: ['m1'] } });
        h.startWorker('M-slow', { NODE_FILTER: 'build-M', PRE_WRITE_DELAY_MS: '4000' });
        await h.waitUntil(
          'M-slow 领取 build-M',
          async () => {
            const row = (await req(q2!, { op: 'progress', node: 'build-M', version: 1 })).rows as JsonResponse[];
            return row[0]?.state === 'dispatched';
          },
          5000,
        );
        await h.restartServer('receiver'); // 接收端内存外的授权全部丢失，等待队列周期补查重登
        // 队列 SWEEP_MS=500，会在 worker 4s 延迟窗口内把有效租约重新登记
        await waitForState(h, 'build-M', 1, 'effective', 12_000);
        const r4 = h.newReceiverConnection();
        try {
          const current = (await req(r4, { op: 'current', node: 'build-M' })).current as JsonResponse;
          assert(current.version === 1, '接收端重启后，合法续租中的在途领取经补登授权仍应写入生效');
          const grant = (await req(r4, { op: 'grant', node: 'build-M', version: 1 })).grant as JsonResponse;
          assert(grant.workerId === 'M-slow' && grant.revokedAt === null, '补登的授权与当前领取一致');
        } finally {
          r4.close();
        }
        await h.kill('worker:M-slow');
        await h.kill('worker:L-old');
        await h.waitForExit('worker:L-new', 3000).catch(() => undefined);

        // 8.4 队列短暂离线：写入只依赖接收端已登记的授权，不经过队列。
        // worker 领取后队列停摆，worker 仍能直接写接收端；队列恢复后由补查依据持久历史结案。
        await req(q2!, { op: 'publish', node: 'build-N', version: 1, config: { routes: ['n1'] } });
        h.startWorker('N-slow', { NODE_FILTER: 'build-N', PRE_WRITE_DELAY_MS: '700' });
        await h.waitUntil(
          'N-slow 领取 build-N',
          async () => {
            const row = (await req(q2!, { op: 'progress', node: 'build-N', version: 1 })).rows as JsonResponse[];
            return row[0]?.state === 'dispatched';
          },
          5000,
        );
        // 领取（含授权登记）完成后立即停掉队列：worker 的写入与汇报都联系不上队列，
        // 但 700ms 延迟仍在 1.5s 租约窗口内，授权有效。
        const qStop = h.newQueueConnection();
        await req(qStop, { op: 'shutdown' });
        qStop.close();
        await h.waitForExit('queue', 5000);
        const r5 = h.newReceiverConnection();
        try {
          await h.waitUntil(
            '队列离线期间 build-N 仍写入接收端',
            async () => {
              const cur = (await req(r5, { op: 'current', node: 'build-N' })).current as JsonResponse | null;
              return cur !== null && cur.version === 1;
            },
            8000,
          );
          const hist = (await req(r5, { op: 'history', node: 'build-N' })).history as JsonResponse[];
          assert(hist.length === 1 && hist[0]!.becameEffective === true, '有效领取在队列离线时仍应持久写入');
        } finally {
          r5.close();
        }
        // 队列恢复：启动补查依据接收端持久历史把失联期间的写入查证结案
        await h.restartServer('queue');
        const q3 = h.newQueueConnection();
        try {
          await h.waitUntil(
            'build-N 经持久历史查证结案 effective',
            async () => {
              const row = (await req(q3, { op: 'progress', node: 'build-N', version: 1 })).rows as JsonResponse[];
              return row[0]?.state === 'effective';
            },
            10_000,
          );
        } finally {
          q3.close();
        }
        await h.kill('worker:N-slow');
      } finally {
        q.close();
        q2?.close();
      }
    });
  } finally {
    clearTimeout(globalTimer);
    await h.cleanup();
  }

  console.log('\n================ 集成测试结果 ================');
  let failed = 0;
  for (const r of results) {
    console.log(`${r.ok ? 'PASS' : 'FAIL'}  ${r.name} (${r.ms}ms)${r.detail ? ` — ${r.detail}` : ''}`);
    if (!r.ok) failed += 1;
  }
  console.log('=============================================');
  console.log(`共 ${results.length} 项，失败 ${failed} 项`);
  process.exit(failed === 0 ? 0 : 1);
}

main().catch((err: unknown) => {
  console.error('测试运行器崩溃:', err);
  process.exit(1);
});
