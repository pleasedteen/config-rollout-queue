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

async function main(): Promise<void> {
  const h = await Harness.create();
  const globalTimer = setTimeout(() => {
    console.error('\n⏱ 整体测试超过 80 秒，强制失败');
    process.exit(2);
  }, 80_000);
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

    // ---- 测试 3：租约超时换手 + 旧领取者不能确认 -----------------------
    await test('3. 领取超时可换手，换手后只有当前领取者能确认本轮执行', async () => {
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

        // 租约 1.5s，C1 不续租 → C2 可在约 1.5s 后接手并完成
        h.startWorker('C2', { NODE_FILTER: 'build-C', ONESHOT: '1' });
        await waitForState(h, 'build-C', 1, 'effective', 10_000);

        const finalRow = (await req(q, { op: 'progress', node: 'build-C', version: 1 })).rows as JsonResponse[];
        assert(finalRow[0]!.state === 'effective', 'C2 接手后应生效');

        // 等 C1 的延迟结束：它的迟到写入会被接收端幂等吸收，汇报会被拒绝
        await h.waitUntil(
          'C1 汇报被拒（日志或重试）',
          async () => {
            const proc = h.get('worker:C1');
            const logs = (proc as ChildProcess & { logs: string[] }).logs.join('\n');
            return logs.includes('stale-owner') || logs.includes('心跳被拒') || logs.includes('汇报被队列拒绝');
          },
          8000,
        );
        const stillEffective = (await req(q, { op: 'progress', node: 'build-C', version: 1 }))
          .rows as JsonResponse[];
        assert(stillEffective[0]!.state === 'effective', '旧领取者的迟到汇报不能改变结案状态');
      } finally {
        q.close();
        await h.kill('worker:C1');
      }

      // 接收端留痕：写入幂等，只保留一条 write 记录
      const r = h.receiverClient();
      try {
        const history = (await req(r, { op: 'history', node: 'build-C' })).history as JsonResponse[];
        assert(history.length === 1 && history[0]!.becameEffective === true, '接收端写入应幂等且标记生效');
      } finally {
        r.close();
      }
    });

    // ---- 测试 4：版本交错，旧版卡途中新版并行生效，防回退 --------------
    await test('4. 版本交错：旧版卡在执行途中，新版由另一进程领取并写入，旧版不能回退配置', async () => {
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
        h.startWorker('D2', { NODE_FILTER: 'build-D', ONESHOT: '1' });
        await waitForState(h, 'build-D', 2, 'effective', 10_000);

        // 等 D1 的迟到写入落地
        await h.waitUntil(
          'D1 完成迟到写入',
          async () => {
            const c = h.receiverClient();
            try {
              const history = (await req(c, { op: 'history', node: 'build-D' })).history as JsonResponse[];
              return history.some((x) => x.version === 1);
            } finally {
              c.close();
            }
          },
          8000,
        );

        const r = h.receiverClient();
        try {
          const current = (await req(r, { op: 'current', node: 'build-D' })).current as JsonResponse;
          assert(current.version === 2, `当前生效必须停留在 v2，实际 v${String(current.version)}`);
          const history = (await req(r, { op: 'history', node: 'build-D' })).history as JsonResponse[];
          const v1 = history.find((x) => x.version === 1)!;
          const v2 = history.find((x) => x.version === 2)!;
          assert(v1.becameEffective === false, '迟到旧版写入不得生效（防回退）');
          assert(v2.becameEffective === true, '新版应生效');
        } finally {
          r.close();
        }

        // 队列侧：v2 effective，v1 skipped
        const rows = (await req(q, { op: 'progress', node: 'build-D' })).rows as JsonResponse[];
        assert(rows[0]!.state === 'skipped' && rows[1]!.state === 'effective', '队列结案区分 skipped/effective');
      } finally {
        q.close();
        await h.kill('worker:D1');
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

    // ---- 测试 7：查证调用链在慢响应/重连下不串结果 ---------------------
    await test('7. 慢响应/重连下查证不串结果：周期补查不叠加不积压，手工补查独立，失败可辨别，领取续租照常', async () => {
      // 计时基准：SWEEP_MS=500、PROBE_TIMEOUT_MS=800、LEASE_MS=1500
      const ctl = h.receiverClient();
      const raw = h.queueClient();
      try {
        // ===== 阶段 1：一轮周期补查卡在慢响应上 =====
        await req(raw, { op: 'publish', node: 'build-J', version: 1, config: { routes: ['j1'] } });
        h.startWorker('J-crash', {
          NODE_FILTER: 'build-J',
          CRASH_AFTER_WRITE: '1',
          ONESHOT: '1',
          DISABLE_HEARTBEAT: '1',
        });
        await h.waitForExit('worker:J-crash', 8000);
        // 随后一次性放慢下一条 probe：下一轮周期补查（500ms 内）必然命中并卡在途。
        await req(ctl, { op: 'probe-delay-next', delayMs: 3000 });
        await h.waitForLog('receiver', 'probe 延迟 3000ms', 5000);

        // 周期轮在慢响应上在途（800ms 后才超时回收）：v1 仍未结案
        const stuckRow = (await req(raw, { op: 'progress', node: 'build-J', version: 1 })).rows as JsonResponse[];
        assert(stuckRow[0]!.state === 'dispatched', '慢响应在途期间 v1 保持 dispatched');

        // 周期轮在途期间，手工补查必须独立完成：同一长连接上凭借 reqId
        // 各取各的响应，手工请求不等周期轮的慢应答
        const t0 = Date.now();
        const manual = await raw.request({ op: 'reconcile' });
        const cost = Date.now() - t0;
        assert(manual.ok === true, `手工补查应独立成功，不被卡住的周期轮阻塞: ${String(manual.error)}`);
        assert(cost < 2000, `手工补查不能排队等待慢响应，实际耗时 ${cost}ms`);
        assert(
          (manual.counters as JsonResponse)?.checked === 1,
          '手工补查必须覆盖发起时全部待结案项（恰好 build-J v1 一项）',
        );
        const j1 = (await req(raw, { op: 'progress', node: 'build-J', version: 1 })).rows as JsonResponse[];
        assert(j1[0]!.state === 'effective', '查证为曾经生效 → 手工补查结案 effective');

        // 周期轮在途时，后续定时触发只跳过，不启动新一轮、不积压
        await h.waitForLog('queue', '上一轮仍在途，跳过本次触发', 5000);

        // 卡住期间任务领取与续租照常：发布 v2 并由独立 worker 正常做完
        await req(raw, { op: 'publish', node: 'build-J', version: 2, config: { routes: ['j2'] } });
        h.startWorker('J-drain', { NODE_FILTER: 'build-J', ONESHOT: '1' });
        await waitForState(h, 'build-J', 2, 'effective', 8000);
        await h.waitForExit('worker:J-drain', 5000).catch(() => undefined);

        // 周期轮最终查证超时，失败被显式记录，且没有任何版本被错误结案
        await h.waitForLog('queue', 'request-timeout: probe', 5000);
        // 等慢响应落地（其 socket 已在超时时销毁，迟到应答不可能进入后续调用）
        await sleep(1500);
        const jRows = (await req(raw, { op: 'progress', node: 'build-J' })).rows as JsonResponse[];
        assert(
          jRows[0]!.state === 'effective' && jRows[1]!.state === 'effective',
          '迟到应答到达后结案状态不得被改写或串号',
        );
        // 一次性延迟已消费：连接恢复后新一轮周期补查应正常成功
        await h.waitUntil(
          '周期补查恢复成功',
          async () => h.logs('queue').includes('reconcile(periodic) open=0'),
          6000,
        );
        const recover = await raw.request({ op: 'reconcile' });
        assert(recover.ok === true, '连接恢复后各请求应收到自己的结果，手工补查恢复正常');

        // ===== 阶段 2：在途期间接收端重连 =====
        await req(raw, { op: 'publish', node: 'build-K', version: 1, config: { routes: ['k1'] } });
        h.startWorker('K-crash', {
          NODE_FILTER: 'build-K',
          CRASH_AFTER_WRITE: '1',
          ONESHOT: '1',
          DISABLE_HEARTBEAT: '1',
        });
        await h.waitForExit('worker:K-crash', 8000);
        await req(ctl, { op: 'probe-delay-next', delayMs: 3000 });
        await h.waitForLog('receiver', 'probe 延迟 3000ms', 5000);

        // 在途请求还挂着时重启接收端：在途请求被连接关闭事件立即拒绝，
        // 队列自动重连，不把旧连接的任何残留响应当成新请求的结果
        const shutClient = h.receiverClient();
        await shutClient.request({ op: 'shutdown' });
        await h.waitForExit('receiver', 5000);
        await h.waitForLog('queue', '查证失败', 5000);
        await h.startServer('receiver');
        // 新接收端默认不带夹具延迟，重连后手工补查应成功且结果归属正确
        let kManual: JsonResponse | null = null;
        await h.waitUntil(
          '重连后手工补查成功',
          async () => {
            const res = await raw.request({ op: 'reconcile' });
            if (res.ok) kManual = res;
            return res.ok === true;
          },
          8000,
        );
        assert(kManual !== null, '接收端恢复后手工补查应成功');
        const k1 = (await req(raw, { op: 'progress', node: 'build-K', version: 1 })).rows as JsonResponse[];
        assert(k1[0]!.state === 'effective', '重连后查证结果必须正确归属到 build-K v1');

        // ===== 阶段 3：查证失败可从响应中辨别，且不产生错误结案 =====
        await req(raw, { op: 'publish', node: 'build-L', version: 1, config: { routes: ['l1'] } });
        const downClient = h.receiverClient();
        await downClient.request({ op: 'shutdown' });
        await h.waitForExit('receiver', 5000);
        const failed = await raw.request({ op: 'reconcile' });
        assert(failed.ok === false && failed.failed === true, '查证失败必须在响应中显式可辨别');
        assert(typeof failed.error === 'string' && failed.error.length > 0, '失败响应应带原因');
        const lPending = (await req(raw, { op: 'progress', node: 'build-L', version: 1 })).rows as JsonResponse[];
        assert(lPending[0]!.state === 'pending', '查证失败时未结案版本必须原样保留，不得误判结案');

        await h.startServer('receiver');
        await h.waitUntil(
          '接收端恢复后补查恢复',
          async () => (await raw.request({ op: 'reconcile' })).ok === true,
          8000,
        );
        const lStill = (await req(raw, { op: 'progress', node: 'build-L', version: 1 })).rows as JsonResponse[];
        assert(lStill[0]!.state === 'pending', '从无写入记录的版本补查后保持 pending，等待正常派发');
        h.startWorker('L-fix', { NODE_FILTER: 'build-L', ONESHOT: '1' });
        await waitForState(h, 'build-L', 1, 'effective', 8000);
        await h.waitForExit('worker:L-fix', 5000).catch(() => undefined);
      } finally {
        raw.close();
        ctl.close();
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
