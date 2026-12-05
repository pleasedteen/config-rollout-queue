import { mkdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { DispatchGroup, type GroupOptions } from './group.js';

/**
 * 宿主进程：在同一个 Node.js 事件循环里运行多套相互隔离的派发服务。
 *
 *   HOST_GROUPS='a,b'  DOMAINS_DIR=data node dist/host/host.js
 *
 * 每套域名（如 `a`）使用独立端口与 SQLite：
 *   QUEUE_PORT_<域名大写>    / RECEIVER_PORT_<域名大写>   （必填，缺一即跳过/报错）
 *   QUEUE_DB_<域名大写>      / RECEIVER_DB_<域名大写>     （默认 <DOMAINS_DIR>/<域名>-queue.db 等）
 *   WORKERS_<域名大写>       worker 数量（默认 2）
 *   LEASE_MS_<域名大写>      / SWEEP_MS_<域名大写>        （默认 800 / 200）
 *
 * 监听进程级 SIGINT/SIGTERM，或任一进程收到该域名的 TCP `shutdown`，
 * 都在 1 秒内停稳对应一套（其它套不受影响）。
 */
const domains = (process.env.HOST_GROUPS ?? '')
  .split(',')
  .map((d) => d.trim())
  .filter(Boolean);
if (domains.length === 0) throw new Error('缺少 HOST_GROUPS（逗号分隔的域名列表）');
const domainsDir = process.env.DOMAINS_DIR ?? 'data';
mkdirSync(domainsDir, { recursive: true });

function envInt(name: string, fallback?: number): number {
  const raw = process.env[name];
  if (raw === undefined) {
    if (fallback === undefined) throw new Error(`缺少 ${name}`);
    return fallback;
  }
  const value = Number(raw);
  if (!Number.isInteger(value) || value < 0) throw new Error(`${name} 应为非负整数，实际 ${raw}`);
  return value;
}

const groups: DispatchGroup[] = [];

for (const domain of domains) {
  const key = domain.toUpperCase().replace(/[^A-Z0-9]/g, '_');
  const queuePort = envInt(`QUEUE_PORT_${key}`);
  const receiverPort = envInt(`RECEIVER_PORT_${key}`);
  const workerCount = envInt(`WORKERS_${key}`, 2);
  const leaseMs = envInt(`LEASE_MS_${key}`, 800);
  const sweepMs = envInt(`SWEEP_MS_${key}`, 200);
  const options: GroupOptions = {
    name: domain,
    queuePort,
    receiverPort,
    queueDbPath: process.env[`QUEUE_DB_${key}`] ?? join(domainsDir, `${domain}-queue.db`),
    receiverDbPath: process.env[`RECEIVER_DB_${key}`] ?? join(domainsDir, `${domain}-receiver.db`),
    leaseMs,
    sweepMs,
    workers: Array.from({ length: workerCount }, (_, i) => ({
      workerId: `${domain}-worker-${i + 1}`,
      pollMs: 100,
    })),
    log: (line) => console.log(line),
  };
  mkdirSync(dirname(options.queueDbPath), { recursive: true });
  mkdirSync(dirname(options.receiverDbPath), { recursive: true });
  const group = await DispatchGroup.start(options);
  groups.push(group);
  console.log(
    JSON.stringify({
      ready: true,
      service: 'host',
      domain,
      queuePort: group.queue.boundPort,
      receiverPort: group.receiver.boundPort,
      workers: workerCount,
    }),
  );
}

let stopping: Promise<void> | null = null;
function stopAll(code: number): Promise<void> {
  if (!stopping) {
    stopping = Promise.all(groups.map((g) => g.stop()))
      .catch(() => undefined)
      .then(() => process.exit(code));
    setTimeout(() => process.exit(code), 1000).unref();
  }
  return stopping;
}

for (const group of groups) {
  // 单个域名的 TCP shutdown 只停该组，然后进程若无其它组则退出。
  group.queue.onShutdown = () => {
    void group.stop().then(() => {
      if (groups.every((g) => !g.queue.isRunning)) void stopAll(0);
    });
  };
  group.receiver.onShutdown = () => {
    void group.stop().then(() => {
      if (groups.every((g) => !g.queue.isRunning)) void stopAll(0);
    });
  };
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => void stopAll(0));
}
