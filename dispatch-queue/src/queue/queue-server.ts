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

/**
 * 把某轮领取登记为接收端写入授权。接收端短暂离线时按退避重试，
 * 租约仍有效则持续重试；租约已超时则放弃（该版本会被重新领取并登记新授权）。
 * 返回 false 表示最终未能登记。
 */
async function registerGrant(
  release: {
    node: string;
    version: number;
    config: string;
    lease_owner: string | null;
    lease_token: string | null;
    lease_expires_at: number | null;
    lease_issued_at: number | null;
    write_attempt: number;
  },
): Promise<boolean> {
  if (
    !release.lease_owner ||
    !release.lease_token ||
    release.lease_expires_at === null ||
    release.lease_issued_at === null
  ) {
    return false;
  }
  let config: unknown;
  try {
    config = JSON.parse(release.config);
  } catch {
    config = release.config;
  }
  const payload = {
    op: 'register-grant',
    node: release.node,
    version: release.version,
    workerId: release.lease_owner,
    leaseToken: release.lease_token,
    writeAttempt: release.write_attempt,
    config,
    issuedAt: release.lease_issued_at,
    expiresAt: release.lease_expires_at,
  };
  for (let attempt = 1; attempt <= 40; attempt++) {
    try {
      const res = await receiver.request<JsonResponse>(payload);
      if (res.ok) return true;
      throw new Error(res.error ?? 'register-grant-failed');
    } catch (err) {
      if (Date.now() >= (release.lease_expires_at ?? 0)) {
        console.error(
          `[queue] register-grant ${release.node}@v${release.version} 在租约内始终失败，放弃:`,
          (err as Error).message,
        );
        return false;
      }
      await new Promise((resolve) => setTimeout(resolve, Math.min(500, 50 * attempt)));
    }
  }
  return false;
}

async function runReconcile(trigger: string): Promise<void> {
  const started = Date.now();
  try {
    // 先把当前仍有效租约的写入授权重新登记一遍：
    // 接收端短暂离线/重启导致登记缺失时，有效领取仍能写入；这也兜底 claim 时登记失败的场景。
    const active = store.listActiveLeases(Date.now());
    let grantsRestored = 0;
    for (const release of active) {
      if (await registerGrant(release)) grantsRestored += 1;
    }

    const counters = await store.reconcile({
      async probe(entries): Promise<ReceiverProbe[]> {
        const res = await receiver.request<JsonResponse>({ op: 'probe', entries });
        if (!res.ok) throw new Error(res.error ?? 'probe-failed');
        return res.results as ReceiverProbe[];
      },
    });
    console.log(
      `[queue] reconcile(${trigger}) activeLeases=${active.length} grantsRestored=${grantsRestored} ` +
        `open=${counters.checked} effective=${counters.effective} ` +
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
      const release = result.release;
      // 把生产 claim 的写入权限绑定到本轮领取：接收端只接受持有该授权的写入。
      const granted = await registerGrant(release);
      if (!granted) {
        // 接收端在整个租约窗口内都不可达：仅当调用方仍是当前持有者时释放租约，
        // 让该版本立即回到可领取状态，由后续领取重试整套授权+写入。
        store.clearLeaseIfOwner(release.node, release.version, result.leaseToken!);
        return {
          ok: false,
          claimed: true,
          error: 'grant-unavailable',
          detail: '写入授权登记失败（接收端不可用），租约已释放请重新领取',
        } satisfies JsonResponse;
      }
      return {
        ok: true,
        claimed: true,
        node: release.node,
        version: release.version,
        config: JSON.parse(release.config),
        leaseToken: result.leaseToken,
        writeAttempt: release.write_attempt,
        leaseExpiresAt: release.lease_expires_at,
        attempt: release.attempt,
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
