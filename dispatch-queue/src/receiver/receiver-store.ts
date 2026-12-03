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
   */
  write(node: string, version: number, config: unknown, workerId: string): ReceiverWriteResult {
    const json = JSON.stringify(config ?? null);
    const now = Date.now();
    const tx = this.db.transaction((): ReceiverWriteResult => {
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
`;
