import Database from 'better-sqlite3';
import type { Database as DB } from 'better-sqlite3';

export interface ReceiverWriteResult {
  node: string;
  version: number;
  becameEffective: boolean;
  duplicate: boolean;
  currentEffectiveVersion: number | null;
}

export interface ReceiverProbeResult {
  node: string;
  version: number;
  written: boolean;
  becameEffective: boolean;
}

interface CurrentRow {
  current_version: number | null;
}
interface WriteRow {
  became_effective: number;
}

/** 迁移种子：新接收端接续的原生效版本与完整配置。 */
export interface MigrationSeedCurrent {
  version: number;
  config: unknown;
}

/** 迁移种子：迁移前未结案版本在旧接收端的查证事实（只传未结案，不拷贝历史）。 */
export interface MigrationSeedFact {
  node: string;
  version: number;
  written: boolean;
  becameEffective: boolean;
}

export interface MigrationInfo {
  seeded: boolean;
  migrationId: string | null;
  effectiveVersion: number | null;
  factCount: number;
  frozen: boolean;
  frozenMigrationId: string | null;
  localWriteCount: number;
}

/**
 * 模拟节点上的“接收端”：独立 SQLite 持久化，可独立重启。
 * 防回退规则：只有更高版本能替换当前生效配置；迟到的旧版写入会被拒绝生效，
 * 但写入动作本身留痕（became_effective=0），队列补查时可区分“曾经生效”与“跳过”。
 */
export class ReceiverStore {
  private readonly db: DB;

  constructor(path: string) {
    this.db = new Database(path);
    this.db.pragma('journal_mode = WAL');
    this.db.pragma('foreign_keys = ON');
    this.db.pragma('busy_timeout = 5000');
    this.db.exec(SCHEMA);
  }

  close(): void {
    this.db.close();
  }

  /**
   * 写入某版本的配置。同一 node+version 重复写入幂等，返回首次写入时是否生效。
   * 当且仅当 version 大于节点当前生效版本时 becameEffective=true。
   * 节点被迁移冻结后（migrate-freeze），任何新写入一律拒绝：旧端在途/迟到写入不能再生效。
   */
  write(node: string, version: number, config: unknown, workerId: string): ReceiverWriteResult {
    const json = JSON.stringify(config ?? null);
    const now = Date.now();
    const tx = this.db.transaction((): ReceiverWriteResult => {
      const frozen = this.db
        .prepare('SELECT 1 FROM frozen_nodes WHERE node = ?')
        .get(node);
      if (frozen) {
        throw new Error(`node-frozen: 节点 ${node} 已迁出本接收端，写入被拒绝`);
      }

      const current = (this.db
        .prepare('SELECT current_version FROM node_current WHERE node = ?')
        .get(node) as CurrentRow | undefined) ?? { current_version: null };

      const existing = this.db
        .prepare('SELECT became_effective FROM writes WHERE node = ? AND version = ?')
        .get(node, version) as WriteRow | undefined;

      if (existing) {
        return {
          node,
          version,
          becameEffective: existing.became_effective === 1,
          duplicate: true,
          currentEffectiveVersion: current.current_version,
        };
      }

      const becameEffective = current.current_version === null || version > current.current_version;
      this.db
        .prepare(
          `INSERT INTO writes(node, version, config, became_effective, writer_worker, written_at)
           VALUES (?, ?, ?, ?, ?, ?)`,
        )
        .run(node, version, json, becameEffective ? 1 : 0, workerId, now);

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
      };
    });
    return tx.immediate();
  }

  /**
   * 查证一批版本是否写入过、是否曾经成为生效版。
   * 本地 writes 优先；本地没有时回退到迁移事实表（迁移前未结案版本由队列种子带入），
   * 使旧接收端退出后仍能判定这些版本迁移前是否曾生效。
   */
  probe(entries: Array<{ node: string; version: number }>): ReceiverProbeResult[] {
    const result: ReceiverProbeResult[] = [];
    for (const { node, version } of entries) {
      const row = this.db
        .prepare('SELECT became_effective FROM writes WHERE node = ? AND version = ?')
        .get(node, version) as WriteRow | undefined;
      if (row) {
        result.push({ node, version, written: true, becameEffective: row.became_effective === 1 });
        continue;
      }
      const fact = this.db
        .prepare('SELECT written, became_effective FROM migration_facts WHERE node = ? AND version = ?')
        .get(node, version) as { written: number; became_effective: number } | undefined;
      result.push({
        node,
        version,
        written: fact?.written === 1,
        becameEffective: fact?.became_effective === 1,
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

  /** 某节点全部写入留痕（排查用，含被跳过的迟到写入）。 */
  history(node: string): Array<{ version: number; becameEffective: boolean; writerWorker: string; writtenAt: number }> {
    return (this.db
      .prepare('SELECT version, became_effective, writer_worker, written_at FROM writes WHERE node = ? ORDER BY version')
      .all(node) as Array<{ version: number; became_effective: number; writer_worker: string; written_at: number }>).map(
      (r) => ({
        version: r.version,
        becameEffective: r.became_effective === 1,
        writerWorker: r.writer_worker,
        writtenAt: r.written_at,
      }),
    );
  }

  /**
   * 迁移种子（由队列在切换前发给空的新接收端），整包幂等：
   * 同一 migrationId 重复投递只认首次内容；不同 migrationId 对同一节点是冲突。
   * 只接续当前生效版本（完整配置）+ 未结案版本查证事实，不拷贝已结案历史，传输量与历史无关。
   */
  applyMigrationSeed(input: {
    migrationId: string;
    node: string;
    current: MigrationSeedCurrent | null;
    facts: MigrationSeedFact[];
  }): { accepted: boolean; reason?: string; info: MigrationInfo } {
    const { migrationId, node, current, facts } = input;
    const tx = this.db.transaction((): { accepted: boolean; reason?: string; info: MigrationInfo } => {
      const existing = this.db
        .prepare('SELECT migration_id FROM node_migrations WHERE node = ?')
        .get(node) as { migration_id: string } | undefined;
      if (existing && existing.migration_id !== migrationId) {
        return { accepted: false, reason: 'migration-conflict', info: this.getMigrationInfo(node)! };
      }
      const now = Date.now();
      if (!existing) {
        this.db
          .prepare('INSERT INTO node_migrations(migration_id, node, effective_version, seeded_at) VALUES (?, ?, ?, ?)')
          .run(migrationId, node, current ? current.version : null, now);
      }

      if (current) {
        // 接续原生效版本与完整配置：作为一次迁移写入留痕，防回退基线随之建立。
        const already = this.db
          .prepare('SELECT 1 FROM writes WHERE node = ? AND version = ?')
          .get(node, current.version);
        if (!already) {
          this.db
            .prepare(
              `INSERT INTO writes(node, version, config, became_effective, writer_worker, written_at)
               VALUES (?, ?, ?, 1, ?, ?)`,
            )
            .run(node, current.version, JSON.stringify(current.config ?? null), `migration:${migrationId}`, now);
        }
        // 单调接续：只有高于本地当前版本才抬升基线，任何重试/乱序都不能让生效版本回退。
        const curRow = (this.db
          .prepare('SELECT current_version FROM node_current WHERE node = ?')
          .get(node) as CurrentRow | undefined) ?? { current_version: null };
        if (curRow.current_version === null || current.version > curRow.current_version) {
          this.db
            .prepare(
              `INSERT INTO node_current(node, current_version, updated_at) VALUES (?, ?, ?)
               ON CONFLICT(node) DO UPDATE SET current_version = excluded.current_version, updated_at = excluded.updated_at`,
            )
            .run(node, current.version, now);
        }
      }

      for (const fact of facts) {
        this.db
          .prepare(
            `INSERT INTO migration_facts(migration_id, node, version, written, became_effective, created_at)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT(node, version) DO NOTHING`,
          )
          .run(
            migrationId,
            node,
            fact.version,
            fact.written ? 1 : 0,
            fact.becameEffective ? 1 : 0,
            now,
          );
      }
      return { accepted: true, info: this.getMigrationInfo(node)! };
    });
    return tx.immediate();
  }

  /**
   * 持久化冻结节点（迁移切换时由队列调用）。冻结后 write 一律拒绝，
   * 保证旧端在途/迟到写入不能生效；接收端重启后冻结仍然有效。
   * 幂等：同 migrationId 重复冻结返回 frozen=true；不同 migrationId 冲突。
   */
  freezeNode(migrationId: string, node: string): { frozen: boolean; reason?: string } {
    const tx = this.db.transaction((): { frozen: boolean; reason?: string } => {
      const existing = this.db
        .prepare('SELECT migration_id FROM frozen_nodes WHERE node = ?')
        .get(node) as { migration_id: string } | undefined;
      if (existing) {
        return existing.migration_id === migrationId
          ? { frozen: true }
          : { frozen: false, reason: 'migration-conflict' };
      }
      this.db
        .prepare('INSERT INTO frozen_nodes(node, migration_id, frozen_at) VALUES (?, ?, ?)')
        .run(node, migrationId, Date.now());
      return { frozen: true };
    });
    return tx.immediate();
  }

  /** 查询节点的迁移接续/冻结状态（测试与运维用）。 */
  getMigrationInfo(node: string): MigrationInfo | null {
    const mig = this.db
      .prepare('SELECT migration_id, effective_version FROM node_migrations WHERE node = ?')
      .get(node) as { migration_id: string; effective_version: number | null } | undefined;
    const freeze = this.db
      .prepare('SELECT migration_id FROM frozen_nodes WHERE node = ?')
      .get(node) as { migration_id: string } | undefined;
    if (!mig && !freeze) return null;
    const factCount = (
      this.db.prepare('SELECT COUNT(*) AS n FROM migration_facts WHERE node = ?').get(node) as { n: number }
    ).n;
    const localWriteCount = (
      this.db.prepare('SELECT COUNT(*) AS n FROM writes WHERE node = ?').get(node) as { n: number }
    ).n;
    return {
      seeded: mig !== undefined,
      migrationId: mig?.migration_id ?? null,
      effectiveVersion: mig?.effective_version ?? null,
      factCount,
      frozen: freeze !== undefined,
      frozenMigrationId: freeze?.migration_id ?? null,
      localWriteCount,
    };
  }
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS writes (
  node             TEXT NOT NULL,
  version          INTEGER NOT NULL,
  config           TEXT NOT NULL,
  became_effective INTEGER NOT NULL CHECK (became_effective IN (0, 1)),
  writer_worker    TEXT NOT NULL,
  written_at       INTEGER NOT NULL,
  PRIMARY KEY (node, version)
);
CREATE TABLE IF NOT EXISTS node_current (
  node            TEXT PRIMARY KEY,
  current_version INTEGER NOT NULL,
  updated_at      INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS node_migrations (
  node              TEXT PRIMARY KEY,
  migration_id      TEXT NOT NULL UNIQUE,
  effective_version INTEGER,
  seeded_at         INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS migration_facts (
  migration_id     TEXT NOT NULL,
  node             TEXT NOT NULL,
  version          INTEGER NOT NULL,
  written          INTEGER NOT NULL CHECK (written IN (0, 1)),
  became_effective INTEGER NOT NULL CHECK (became_effective IN (0, 1)),
  created_at       INTEGER NOT NULL,
  PRIMARY KEY (node, version)
);
CREATE TABLE IF NOT EXISTS frozen_nodes (
  node         TEXT PRIMARY KEY,
  migration_id TEXT NOT NULL,
  frozen_at    INTEGER NOT NULL
);
`;
