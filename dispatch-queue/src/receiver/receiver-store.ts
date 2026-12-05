import { createHash } from 'node:crypto';
import Database from 'better-sqlite3';
import type { Database as DB } from 'better-sqlite3';

export interface ReceiverWriteResult {
  node: string;
  version: number;
  becameEffective: boolean;
  duplicate: boolean;
  currentEffectiveVersion: number | null;
  writeAttempt: number;
}

export interface ReceiverProbeResult {
  node: string;
  version: number;
  written: boolean;
  becameEffective: boolean;
}

export interface WriteGrant {
  node: string;
  version: number;
  workerId: string;
  leaseToken: string;
  writeAttempt: number;
  config: unknown;
  issuedAt: number;
  expiresAt: number;
  revokedAt: number | null;
}

export interface WriteRejection {
  node: string;
  version: number;
  workerId: string;
  reason: string;
  detail: string;
  writeAttempt: number | null;
  rejectedAt: number;
}

interface CurrentRow {
  current_version: number | null;
}
interface WriteRow {
  became_effective: number;
  write_attempt: number | null;
}
interface GrantRow {
  worker_id: string;
  lease_token: string;
  write_attempt: number;
  config_json: string;
  issued_at: number;
  expires_at: number;
  revoked_at: number | null;
}

/** 写入被接收端授权闸门拒绝时抛出，error 码即拒绝原因。 */
export class WriteRejectedError extends Error {
  readonly code: string;
  constructor(code: string, detail: string) {
    super(detail);
    this.name = 'WriteRejectedError';
    this.code = code;
  }
}

/** 递归深度比较两个已解析的 JSON 值（配置只可能是 JSON 可序列化数据）。 */
function deepEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (typeof a !== typeof b) return false;
  if (a === null || b === null) return a === b;
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
    return a.every((item, i) => deepEqual(item, b[i]));
  }
  if (typeof a === 'object' && typeof b === 'object') {
    const ka = Object.keys(a as Record<string, unknown>).sort();
    const kb = Object.keys(b as Record<string, unknown>).sort();
    if (ka.length !== kb.length || ka.some((k, i) => k !== kb[i])) return false;
    return ka.every((k) =>
      deepEqual((a as Record<string, unknown>)[k], (b as Record<string, unknown>)[k]),
    );
  }
  return false;
}

/**
 * 模拟节点上的“接收端”：独立 SQLite 持久化，可独立重启。
 *
 * 写入授权闸门：每次 write 必须携带某轮领取的（leaseToken + writeAttempt），
 * 且接收端已由队列登记过匹配的授权（节点、版本、完整原配置、worker、租约有效期）。
 * - 未登记授权 / 伪造 token：unauthorized-write
 * - 租约已超时或已被新一轮换手撤销：stale-grant
 * - 节点、版本、配置任一项与授权不符：stale-grant / config-mismatch
 * 所有拒绝都在 write_rejections 留痕，可用于审计结案。
 *
 * 防回退规则：只有更高版本能替换当前生效配置；迟到的旧版写入即便授权有效，
 * 也只会留痕（became_effective=0），当前生效配置不回退。
 */
export class ReceiverStore {
  private readonly db: DB;

  constructor(path: string) {
    this.db = new Database(path);
    this.db.pragma('journal_mode = WAL');
    this.db.pragma('foreign_keys = ON');
    this.db.pragma('busy_timeout = 5000');
    this.db.exec(SCHEMA);
    this.migrate();
  }

  close(): void {
    this.db.close();
  }

  /** 旧库平滑升级：writes 表补齐 write_attempt 列（历史留痕为 NULL）。 */
  private migrate(): void {
    const cols = new Set((this.db.prepare('PRAGMA table_info(writes)').all() as Array<{ name: string }>).map((c) => c.name));
    if (!cols.has('write_attempt')) {
      this.db.exec('ALTER TABLE writes ADD COLUMN write_attempt INTEGER');
    }
  }

  /**
   * 由队列在每轮 claim 成功后登记写入授权。同一 node+version 的新一轮领取
   * 会撤销（revoke）上一轮授权：即使新领取者尚未写入，旧授权也立即失效。
   * 队列重启不会让已过期/已撤销的授权复活。
   */
  registerGrant(input: {
    node: string;
    version: number;
    workerId: string;
    leaseToken: string;
    writeAttempt: number;
    config: unknown;
    issuedAt: number;
    expiresAt: number;
  }): void {
    const now = Date.now();
    const configJson = JSON.stringify(input.config ?? null);
    const tx = this.db.transaction(() => {
      this.db
        .prepare(
          `UPDATE write_grants SET revoked_at = ?
           WHERE node = ? AND version = ? AND revoked_at IS NULL`,
        )
        .run(now, input.node, input.version);
      this.db
        .prepare(
          `INSERT INTO write_grants(
             node, version, worker_id, lease_token, write_attempt, config_json,
             issued_at, expires_at, revoked_at, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
           ON CONFLICT(node, version) DO UPDATE SET
             worker_id = excluded.worker_id,
             lease_token = excluded.lease_token,
             write_attempt = excluded.write_attempt,
             config_json = excluded.config_json,
             issued_at = excluded.issued_at,
             expires_at = excluded.expires_at,
             revoked_at = NULL,
             created_at = excluded.created_at`,
        )
        .run(
          input.node,
          input.version,
          input.workerId,
          input.leaseToken,
          input.writeAttempt,
          configJson,
          input.issuedAt,
          input.expiresAt,
          now,
        );
    });
    tx.immediate();
  }

  /** 查询某轮版本当前登记的授权（调试/审计用）。 */
  getGrant(node: string, version: number): WriteGrant | null {
    const row = this.db
      .prepare('SELECT * FROM write_grants WHERE node = ? AND version = ?')
      .get(node, version) as GrantRow | undefined;
    if (!row) return null;
    return {
      node,
      version,
      workerId: row.worker_id,
      leaseToken: row.lease_token,
      writeAttempt: row.write_attempt,
      config: JSON.parse(row.config_json),
      issuedAt: row.issued_at,
      expiresAt: row.expires_at,
      revokedAt: row.revoked_at,
    };
  }

  /**
   * 带授权校验的写入。
   * 同一 node+version 的有效授权重复写入保持幂等，返回首次写入时是否生效；
   * 授权无效时抛出 WriteRejectedError 并在 write_rejections 留痕，不产生任何写入。
   *
   * 校验阶段不持有写事务：拒绝时用独立事务写审计表并抛出，
   * 保证“拒绝留痕”不会随任何回滚丢失；只有通过闸门的真正写入才进入写事务。
   */
  write(
    node: string,
    version: number,
    config: unknown,
    workerId: string,
    leaseToken?: string,
    writeAttempt?: number,
  ): ReceiverWriteResult {
    const json = JSON.stringify(config ?? null);
    const now = Date.now();

    const grant = this.db
      .prepare('SELECT * FROM write_grants WHERE node = ? AND version = ?')
      .get(node, version) as GrantRow | undefined;

    // ---- 授权闸门：节点、版本、worker、租约 token、轮次、有效期、完整原配置逐一匹配 ----
    if (!grant) {
      this.reject(node, version, workerId, writeAttempt ?? null, 'unauthorized-write', '接收端没有该 node+version 的登记授权');
      throw new WriteRejectedError('unauthorized-write', `未登记写入授权: ${node}@v${version}`);
    }
    if (grant.revoked_at !== null) {
      this.reject(node, version, workerId, writeAttempt ?? null, 'stale-grant', `授权已被第 ${grant.write_attempt} 轮换手撤销`);
      throw new WriteRejectedError('stale-grant', `授权已被新一轮换手撤销: ${node}@v${version}`);
    }
    if (grant.expires_at <= now) {
      this.reject(node, version, workerId, writeAttempt ?? null, 'stale-grant', `授权已于 ${new Date(grant.expires_at).toISOString()} 过期`);
      throw new WriteRejectedError('stale-grant', `授权已过期: ${node}@v${version}`);
    }
    if (
      grant.worker_id !== workerId ||
      grant.lease_token !== leaseToken ||
      grant.write_attempt !== writeAttempt
    ) {
      this.reject(
        node,
        version,
        workerId,
        writeAttempt ?? null,
        'stale-grant',
        `授权身份不匹配：登记 worker=${grant.worker_id} attempt=${grant.write_attempt}，请求 worker=${workerId} attempt=${String(writeAttempt)}`,
      );
      throw new WriteRejectedError('stale-grant', `授权身份不匹配: ${node}@v${version}`);
    }
    let authorizedConfig: unknown;
    try {
      authorizedConfig = JSON.parse(grant.config_json);
    } catch {
      authorizedConfig = grant.config_json;
    }
    if (!deepEqual(authorizedConfig, config ?? null)) {
      const wanted = createHash('sha256').update(grant.config_json).digest('hex').slice(0, 12);
      const got = createHash('sha256').update(json).digest('hex').slice(0, 12);
      this.reject(node, version, workerId, writeAttempt ?? null, 'config-mismatch', `配置与授权不符：授权=${wanted} 请求=${got}`);
      throw new WriteRejectedError('config-mismatch', `写入配置与领取时的完整原配置不一致: ${node}@v${version}`);
    }

    const tx = this.db.transaction((): ReceiverWriteResult => {
      const current = (this.db
        .prepare('SELECT current_version FROM node_current WHERE node = ?')
        .get(node) as CurrentRow | undefined) ?? { current_version: null };

      const existing = this.db
        .prepare('SELECT became_effective, write_attempt FROM writes WHERE node = ? AND version = ?')
        .get(node, version) as WriteRow | undefined;

      if (existing) {
        // 同版本授权重写：幂等返回首次结论，不重复留痕、不改变当前生效版本。
        return {
          node,
          version,
          becameEffective: existing.became_effective === 1,
          duplicate: true,
          currentEffectiveVersion: current.current_version,
          writeAttempt: existing.write_attempt ?? grant.write_attempt,
        };
      }

      const becameEffective = current.current_version === null || version > current.current_version;
      this.db
        .prepare(
          `INSERT INTO writes(node, version, config, became_effective, writer_worker, write_attempt, written_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(node, version, json, becameEffective ? 1 : 0, workerId, grant.write_attempt, now);

      if (becameEffective) {
        this.db
          .prepare(
            `INSERT INTO node_current(node, current_version, updated_at) VALUES (?, ?, ?)
             ON CONFLICT(node) DO UPDATE SET current_version = excluded.current_version, updated_at = excluded.updated_at`,
          )
          .run(node, version, now);
      }
      return {
        node,
        version,
        becameEffective,
        duplicate: false,
        currentEffectiveVersion: becameEffective ? version : current.current_version,
        writeAttempt: grant.write_attempt,
      };
    });
    return tx.immediate();
  }

  /** 写入一条拒绝审计（独立事务立即提交，不受调用方后续回滚影响）。 */
  private reject(
    node: string,
    version: number,
    workerId: string,
    writeAttempt: number | null,
    reason: string,
    detail: string,
  ): void {
    const insert = this.db.transaction(() => {
      this.db
        .prepare(
          `INSERT INTO write_rejections(node, version, worker_id, write_attempt, reason, detail, rejected_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(node, version, workerId, writeAttempt, reason, detail, Date.now());
    });
    insert.immediate();
  }

  /** 授权闸门拒绝记录（审计用），可按节点过滤。 */
  listRejections(node?: string): WriteRejection[] {
    const rows = (
      node === undefined
        ? (this.db
            .prepare('SELECT * FROM write_rejections ORDER BY rejected_at')
            .all() as Array<{
              node: string;
              version: number;
              worker_id: string;
              reason: string;
              detail: string;
              write_attempt: number | null;
              rejected_at: number;
            }>)
        : (this.db
            .prepare('SELECT * FROM write_rejections WHERE node = ? ORDER BY rejected_at')
            .all(node) as Array<{
              node: string;
              version: number;
              worker_id: string;
              reason: string;
              detail: string;
              write_attempt: number | null;
              rejected_at: number;
            }>)
    ).map((r) => ({
      node: r.node,
      version: r.version,
      workerId: r.worker_id,
      reason: r.reason,
      detail: r.detail,
      writeAttempt: r.write_attempt,
      rejectedAt: r.rejected_at,
    }));
    return rows;
  }

  /** 查证一批版本是否写入过、是否曾经成为生效版。 */
  probe(entries: Array<{ node: string; version: number }>): ReceiverProbeResult[] {
    const result: ReceiverProbeResult[] = [];
    for (const { node, version } of entries) {
      const row = this.db
        .prepare('SELECT became_effective FROM writes WHERE node = ? AND version = ?')
        .get(node, version) as WriteRow | undefined;
      result.push({
        node,
        version,
        written: row !== undefined,
        becameEffective: row?.became_effective === 1,
      });
    }
    return result;
  }

  /** 读取某节点当前生效配置（进度/演示用）。 */
  getCurrent(node: string): { version: number; config: unknown } | null {
    const row = this.db
      .prepare(
        `SELECT w.version AS version, w.config AS config
         FROM node_current c JOIN writes w ON w.node = c.node AND w.version = c.current_version
         WHERE c.node = ?`,
      )
      .get(node) as { version: number; config: string } | undefined;
    if (!row) return null;
    return { version: row.version, config: JSON.parse(row.config) };
  }

  /** 某节点全部写入留痕（排查用，含被跳过的迟到写入及其授权轮次）。 */
  history(node: string): Array<{ version: number; becameEffective: boolean; writerWorker: string; writeAttempt: number | null; writtenAt: number }> {
    return (this.db
      .prepare('SELECT version, became_effective, writer_worker, write_attempt, written_at FROM writes WHERE node = ? ORDER BY version')
      .all(node) as Array<{ version: number; became_effective: number; writer_worker: string; write_attempt: number | null; written_at: number }>).map(
      (r) => ({
        version: r.version,
        becameEffective: r.became_effective === 1,
        writerWorker: r.writer_worker,
        writeAttempt: r.write_attempt,
        writtenAt: r.written_at,
      }),
    );
  }
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS writes (
  node             TEXT NOT NULL,
  version          INTEGER NOT NULL,
  config           TEXT NOT NULL,
  became_effective INTEGER NOT NULL CHECK (became_effective IN (0, 1)),
  writer_worker    TEXT NOT NULL,
  write_attempt    INTEGER,
  written_at       INTEGER NOT NULL,
  PRIMARY KEY (node, version)
);
CREATE TABLE IF NOT EXISTS node_current (
  node            TEXT PRIMARY KEY,
  current_version INTEGER NOT NULL,
  updated_at      INTEGER NOT NULL
);
-- 每轮领取对应一条写入授权；新一轮领取 upsert 同一行并撤销旧授权。
CREATE TABLE IF NOT EXISTS write_grants (
  node          TEXT NOT NULL,
  version       INTEGER NOT NULL,
  worker_id     TEXT NOT NULL,
  lease_token   TEXT NOT NULL,
  write_attempt INTEGER NOT NULL,
  config_json   TEXT NOT NULL,
  issued_at     INTEGER NOT NULL,
  expires_at    INTEGER NOT NULL,
  revoked_at    INTEGER,
  created_at    INTEGER NOT NULL,
  PRIMARY KEY (node, version)
);
-- 授权闸门的每次拒绝都持久留痕，供队列补查与人工审计。
CREATE TABLE IF NOT EXISTS write_rejections (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  node          TEXT NOT NULL,
  version       INTEGER NOT NULL,
  worker_id     TEXT NOT NULL,
  write_attempt INTEGER,
  reason        TEXT NOT NULL,
  detail        TEXT NOT NULL,
  rejected_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rejections_node ON write_rejections(node, version);
`;
