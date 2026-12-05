import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { ReceiverStore } from './receiver-store.js';
import { startJsonServer, sendJson, listenWithRetry, type JsonRequest, type JsonResponse } from '../common/protocol.js';

/**
 * 本地模拟接收端服务：
 *   环境变量
 *     RECEIVER_PORT  监听端口（必填）
 *     RECEIVER_DB    接收端 SQLite 路径（默认 data/receiver.db）
 */
const port = Number(process.env.RECEIVER_PORT);
if (!Number.isInteger(port)) throw new Error('缺少 RECEIVER_PORT');
const dbPath = process.env.RECEIVER_DB ?? 'data/receiver.db';

mkdirSync(dirname(dbPath), { recursive: true });
const store = new ReceiverStore(dbPath);
let probeBatchCount = 0;
let probeEntryTotal = 0;
let probeBatchMax = 0;

const server = startJsonServer((req: JsonRequest, socket) => {
  switch (req.op) {
    case 'write': {
      try {
        const result = store.write(
          String(req.node),
          Number(req.version),
          req.config,
          String(req.workerId ?? 'unknown'),
        );
        return { ok: true, ...result } satisfies JsonResponse;
      } catch (err) {
        // 节点已迁移冻结：返回稳定错误码，worker 据此汇报 failed 触发重新派发（新端执行）。
        if (err instanceof Error && err.message.startsWith('node-frozen')) {
          return { ok: false, error: 'node-frozen' } satisfies JsonResponse;
        }
        throw err;
      }
    }
    case 'probe': {
      const entries = (req.entries as Array<{ node: string; version: number }>) ?? [];
      probeBatchCount += 1;
      probeEntryTotal += entries.length;
      if (entries.length > probeBatchMax) probeBatchMax = entries.length;
      return { ok: true, results: store.probe(entries) } satisfies JsonResponse;
    }
    case 'probe-metrics':
      // 测试/运维观测：补查（probe）的批次与条目数，用于证明补查量只随未结案版本增长。
      return {
        ok: true,
        metrics: { probeBatchCount, probeEntryTotal, probeBatchMax },
      } satisfies JsonResponse;
    case 'current':
      return { ok: true, current: store.getCurrent(String(req.node)) } satisfies JsonResponse;
    case 'history':
      return { ok: true, history: store.history(String(req.node)) } satisfies JsonResponse;
    case 'migrate-seed': {
      // 队列在切换前把“生效版本 + 未结案查证事实”种子投递给新接收端，整包幂等可重试。
      const result = store.applyMigrationSeed({
        migrationId: String(req.migrationId),
        node: String(req.node),
        current: (req.current as { version: number; config: unknown } | null) ?? null,
        facts: (req.facts as Array<{ node: string; version: number; written: boolean; becameEffective: boolean }>) ?? [],
      });
      return { ok: result.accepted, ...result } satisfies JsonResponse;
    }
    case 'freeze-node': {
      // 迁移切换：持久化冻结，旧端在途/迟到写入从此不能生效，重启后冻结仍在。
      const result = store.freezeNode(String(req.migrationId), String(req.node));
      return { ok: result.frozen, ...result } satisfies JsonResponse;
    }
    case 'migration-info':
      return { ok: true, info: store.getMigrationInfo(String(req.node)) } satisfies JsonResponse;
    case 'shutdown':
      sendJson(socket, { ok: true, bye: true } satisfies JsonResponse);
      console.log('[receiver] 收到 shutdown，退出');
      setTimeout(() => shutdown(0), 10).unref();
      return undefined;
    default:
      return { ok: false, error: `unknown-op: ${String(req.op)}` } satisfies JsonResponse;
  }
});

listenWithRetry(server, port, () => {
  console.log(`[receiver] 接收端服务已启动 127.0.0.1:${port} db=${dbPath}`);
  console.log(JSON.stringify({ ready: true, service: 'receiver', port }));
});

function shutdown(code: number): void {
  server.close(() => {
    try {
      store.close();
    } finally {
      process.exit(code);
    }
  });
  setTimeout(() => process.exit(code), 1000).unref();
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => shutdown(0));
}
