import { randomUUID } from 'node:crypto';
import { jsonClient, parseAddr, sleep, type JsonResponse } from '../common/protocol.js';

/**
 * 工作进程：从队列领取任务 → 写入本地接收端 → 向队列汇报。
 *
 * 环境变量（均为夹具/部署可调项）：
 *   QUEUE_ADDR             队列地址（默认 127.0.0.1:7100）
 *   RECEIVER_ADDR          接收端地址（默认 127.0.0.1:7101）
 *   WORKER_ID              自定义 worker 标识（默认自动生成）
 *   POLL_MS                空队列轮询间隔（默认 200ms）
 *   LEASE_MS               租约时长，心跳间隔取其 1/3（默认 10000）
 *   NODE_FILTER            只领取指定节点（测试夹具）
 *   PRE_WRITE_DELAY_MS     领取后、写入前延迟（测试夹具，模拟旧版卡在执行途中）
 *   CRASH_AFTER_WRITE=1    接收端写入成功后立即硬退出，不向队列汇报（测试夹具）
 *   ONESHOT=1              成功处理一条任务后退出（测试夹具）
 */
const queueAddr = parseAddr(process.env.QUEUE_ADDR ?? '127.0.0.1:7100');
const receiverAddr = parseAddr(process.env.RECEIVER_ADDR ?? '127.0.0.1:7101');
const workerId = process.env.WORKER_ID ?? `worker-${process.pid}-${randomUUID().slice(0, 8)}`;
const pollMs = Number(process.env.POLL_MS ?? 200);
const leaseMs = Number(process.env.LEASE_MS ?? 10000);
const nodeFilter = process.env.NODE_FILTER;
const preWriteDelay = Number(process.env.PRE_WRITE_DELAY_MS ?? 0);
const crashAfterWrite = process.env.CRASH_AFTER_WRITE === '1';
const disableHeartbeat = process.env.DISABLE_HEARTBEAT === '1';
const oneshot = process.env.ONESHOT === '1';

const queue = jsonClient(queueAddr.host, queueAddr.port);
const receiver = jsonClient(receiverAddr.host, receiverAddr.port);

function log(msg: string): void {
  console.log(`[${workerId}] ${msg}`);
}

// 非 ONESHOT 模式下保持事件循环存活：空队列轮询的定时器会被 unref，
// 没有任务时进程不能自行退出，需要一个被引用的保活句柄。
const keepAlive = oneshot ? null : setInterval(() => undefined, 60_000);

async function loop(): Promise<void> {
  // eslint-disable-next-line no-constant-condition
  while (true) {
    let claim: JsonResponse;
    try {
      claim = await queue.request({
        op: 'claim',
        workerId,
        ...(nodeFilter ? { node: nodeFilter } : {}),
      });
    } catch (err) {
      log(`领取失败（队列可能正在重启），稍后重试: ${(err as Error).message}`);
      await sleep(pollMs * 5);
      continue;
    }

    if (!claim.ok) {
      if (claim.claimed === true) {
        // 队列已完成领取但接收端授权登记失败并释放了租约：稍后重新领取即可。
        log(`领取后授权登记未完成（${String(claim.error)}），稍后重新领取`);
        await sleep(pollMs * 2);
        continue;
      }
      if (oneshot) {
        log('ONESHOT：当前没有可领取任务，退出');
        return;
      }
      await sleep(pollMs);
      continue;
    }
    if (!claim.claimed) {
      if (oneshot) {
        log('ONESHOT：当前没有可领取任务，退出');
        return;
      }
      await sleep(pollMs);
      continue;
    }

    const node = String(claim.node);
    const version = Number(claim.version);
    const leaseToken = String(claim.leaseToken);
    const writeAttempt = Number(claim.writeAttempt ?? 1);
    log(`领取 ${node}@v${version} attempt=${String(claim.attempt)} writeAttempt=${writeAttempt}`);

    // 执行期间定期续租；换手后旧持有者的心跳会被队列拒绝。
    // DISABLE_HEARTBEAT=1 模拟进程卡死/停止续租，租约到期后任务可被其他进程接手。
    const heartbeat = disableHeartbeat
      ? null
      : setInterval(() => {
          queue
            .request({ op: 'heartbeat', workerId, leaseToken })
            .then((res) => {
              if (res.ok && res.renewed === false) log(`心跳被拒，已失去 ${node}@v${version} 的租约`);
            })
            .catch(() => undefined);
        }, Math.max(100, Math.floor(leaseMs / 3)));
    heartbeat?.unref();

    if (preWriteDelay > 0) {
      log(`按夹具延迟 ${preWriteDelay}ms 后再写入 ${node}@v${version}`);
      await sleep(preWriteDelay);
    }

    let writeRes: JsonResponse;
    try {
      writeRes = await writeWithAuth(node, version, claim.config, leaseToken, writeAttempt);
    } catch (err) {
      if (heartbeat) clearInterval(heartbeat);
      log(`接收端写入异常 ${node}@v${version}: ${(err as Error).message}，汇报 failed 等待重试`);
      await safeReport(leaseToken, node, version, 'failed');
      if (oneshot) return;
      continue;
    }
    if (heartbeat) clearInterval(heartbeat);

    // 授权闸门拒绝（旧授权过期/换手/配置不符）：本轮不能让配置生效，交回队列重新派发。
    if (writeRes.ok === false) {
      log(
        `写入被接收端授权闸门拒绝 ${node}@v${version}: ${String(writeRes.error)} ` +
          `(${String(writeRes.detail ?? '')})，汇报 failed 等待重新派发`,
      );
      await safeReport(leaseToken, node, version, 'failed');
      if (oneshot) return;
      continue;
    }

    if (crashAfterWrite) {
      log(`夹具：写入 ${node}@v${version} 成功后硬退出（不汇报）`);
      process.exit(42);
    }

    // 接收端是防回退权威：以它的 becameEffective 决定汇报口径。
    const outcome = writeRes.becameEffective ? 'effective' : 'stale';
    log(
      `写入完成 ${node}@v${version} becameEffective=${String(writeRes.becameEffective)} ` +
        `duplicate=${String(writeRes.duplicate)} current=v${String(writeRes.currentEffectiveVersion)} → 汇报 ${outcome}`,
    );
    const reported = await safeReport(leaseToken, node, version, outcome);
    if (reported?.accepted === false) {
      log(`汇报被队列拒绝（${String(reported.reason)}），本轮执行交由当前领取者确认`);
    }

    if (oneshot) return;
  }
}

/**
 * 携带本轮领取授权（leaseToken + writeAttempt）写入接收端。
 * 接收端短暂离线（连接失败）时在租约窗口内退避重试；
 * 授权被明确拒绝（ok=false，如 stale-grant/config-mismatch）不重试，直接交回调用方处理。
 */
async function writeWithAuth(
  node: string,
  version: number,
  config: unknown,
  leaseToken: string,
  writeAttempt: number,
): Promise<JsonResponse> {
  let lastErr: unknown;
  for (let attempt = 1; attempt <= 30; attempt++) {
    try {
      return await receiver.request({
        op: 'write',
        node,
        version,
        config,
        workerId,
        leaseToken,
        writeAttempt,
      });
    } catch (err) {
      lastErr = err;
      await sleep(Math.min(500, 50 * attempt));
    }
  }
  throw lastErr instanceof Error ? lastErr : new Error('write-with-auth 重试耗尽');
}

async function safeReport(
  leaseToken: string,
  node: string,
  version: number,
  outcome: 'effective' | 'stale' | 'failed',
): Promise<JsonResponse | null> {
  try {
    return await queue.request({ op: 'report', workerId, leaseToken, node, version, outcome });
  } catch (err) {
    // 汇报网络失败时不反复重试：租约超时/重启补查会依据接收端留痕兜底结案。
    log(`汇报 ${node}@v${version} 网络失败: ${(err as Error).message}（依赖补查兜底）`);
    return null;
  }
}

log(
  `启动 queue=${process.env.QUEUE_ADDR ?? '127.0.0.1:7100'} receiver=${process.env.RECEIVER_ADDR ?? '127.0.0.1:7101'}` +
    `${nodeFilter ? ` node=${nodeFilter}` : ''}${crashAfterWrite ? ' CRASH_AFTER_WRITE' : ''}`,
);

loop()
  .then(() => {
    if (keepAlive) clearInterval(keepAlive);
    queue.close();
    receiver.close();
    process.exit(0);
  })
  .catch((err: unknown) => {
    console.error(`[${workerId}] 致命错误:`, err);
    process.exit(1);
  });

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => process.exit(0));
}
