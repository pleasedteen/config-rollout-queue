import { randomUUID } from 'node:crypto';
import Database from 'better-sqlite3';
import type { Database as DB } from 'better-sqlite3';

/** 发布生命周期状态。 */
export type ReleaseState = 'pending' | 'dispatched' | 'effective' | 'skipped';

export interface ReleaseRow {
  node: string;
  version: number;
  config: string;
  state: ReleaseState;
  attempt: number;
  lease_owner: string | null;
  lease_token: string | null;
  lease_expires_at: number | null;
  created_at: number;
  updated_at: number;
}

export interface ClaimResult {
  claimed: boolean;
  release?: ReleaseRow;
  leaseToken?: string;
}

export interface ReconcileCounters {
  checked: number;
  effective: number;
  skipped: number;
  errors: number;
}

/** 接收端对某版本的查证结果（由 receiver 服务返回）。 */
export interface ReceiverProbe {
  node: string;
  version: number;
  written: boolean;
  becameEffective: boolean;
}

interface ReceiverProbeClient {
  probe(entries: Array<{ node: string; version: number }>): Promise<ReceiverProbe[]>;
}

/**
 * 队列持久化层。全部状态保存在 SQLite，WAL 模式；
 * 关键操作（claim / report）使用单条 BEGIN IMMEDIATE 事务串行化。
 */
export class QueueStore {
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

  /** 提交发布。同一 node+version 重发返回 created=false，仍指向同一条发布。 */
  publish(node: string, version: number, config: unknown): { created: boolean; state: ReleaseState } {
    if (!Number.isInteger(version) || version < 1) {
      throw new Error('version 必须是 >= 1 的整数');
    }
    const json = JSON.stringify(config ?? null);
    const now = Date.now();
    const result = this.db
      .prepare(
        `INSERT INTO releases(node, version, config, state, attempt, created_at, updated_at)
         VALUES (?, ?, ?, 'pending', 0, ?, ?)
         ON CONFLICT(node, version) DO NOTHING`,
      )
      .run(node, version, json, now, now);
    const row = this.getRelease(node, version)!;
    return { created: result.changes === 1, state: row.state };
  }

  getRelease(node: string, version: number): ReleaseRow | null {
    return (
      (this.db
        .prepare('SELECT * FROM releases WHERE node = ? AND version = ?')
        .get(node, version) as ReleaseRow | undefined) ?? null
    );
  }

  /**
   * 领取任务。只领取“该节点所有未结案版本中的最大版本”，且其租约空闲/已超时。
   * 旧版卡在 dispatched 不阻塞新版被另一个进程领取。
   */
  claim(workerId: string, leaseMs: number, nodeFilter?: string): ClaimResult {
    const now = Date.now();
    const tx = this.db.transaction(() => {
      const row = this.db
        .prepare(
          `SELECT * FROM releases
           WHERE state IN ('pending', 'dispatched')
             AND (? IS NULL OR node = ?)
             AND (node, version) IN (
               SELECT node, MAX(version) AS version FROM releases
               WHERE state IN ('pending', 'dispatched')
               GROUP BY node
             )
             AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
           ORDER BY created_at
           LIMIT 1`,
        )
        .get(nodeFilter ?? null, nodeFilter ?? null, now) as ReleaseRow | undefined;

      if (!row) return { claimed: false } satisfies ClaimResult;

      const leaseToken = randomUUID();
      const expiresAt = now + leaseMs;
      this.db
        .prepare(
          `UPDATE releases
           SET state = 'dispatched',
               attempt = attempt + 1,
               lease_owner = ?,
               lease_token = ?,
               lease_expires_at = ?,
               updated_at = ?
           WHERE node = ? AND version = ?`,
        )
        .run(workerId, leaseToken, expiresAt, now, row.node, row.version);

      return {
        claimed: true,
        leaseToken,
        release: this.getRelease(row.node, row.version)!,
      } satisfies ClaimResult;
    });
    return tx.immediate();
  }

  /** 续租。只有当前领取者（worker + token 双因子）可以续。 */
  heartbeat(workerId: string, leaseToken: string, leaseMs: number): boolean {
    const result = this.db
      .prepare(
        `UPDATE releases
         SET lease_expires_at = ?, updated_at = ?
         WHERE state = 'dispatched' AND lease_owner = ? AND lease_token = ?`,
      )
      .run(Date.now() + leaseMs, Date.now(), workerId, leaseToken);
    return result.changes === 1;
  }

  /**
   * 汇报执行结果。只有当前有效领取者能确认本轮执行；
   * 换手后旧领取者的汇报会被拒绝（stale-owner）。
   * 生效汇报会把该节点更老的未结案版本一并结案：先向接收端查证，
   * 曾经生效的记 effective，否则 skipped；查证不可用则保留，交给周期补查。
   */
  async report(
    workerId: string,
    leaseToken: string,
    node: string,
    version: number,
    outcome: 'effective' | 'stale' | 'failed',
    probeOlder?: ReceiverProbeClient,
    isCancelled?: () => boolean,
  ): Promise<{ accepted: boolean; reason?: string; state: ReleaseState }> {
    const now = Date.now();
    const tx = this.db.transaction((): {
      accepted: boolean;
      reason?: string;
      state: ReleaseState;
      olderOpen: ReleaseRow[];
    } => {
      if (isCancelled?.()) return { accepted: false, reason: 'stopping', state: 'skipped', olderOpen: [] };
      const row = this.getRelease(node, version);
      if (!row) return { accepted: false, reason: 'not-found', state: 'skipped', olderOpen: [] };
      if (row.state === 'effective' || row.state === 'skipped') {
        return { accepted: false, reason: 'already-closed', state: row.state, olderOpen: [] };
      }
      const ownerValid =
        row.lease_owner === workerId &&
        row.lease_token === leaseToken &&
        row.lease_expires_at !== null &&
        row.lease_expires_at > now;
      if (!ownerValid) return { accepted: false, reason: 'stale-owner', state: row.state, olderOpen: [] };

      if (outcome === 'effective' || outcome === 'stale') {
        this.db
          .prepare(
            `UPDATE releases SET state = ?, updated_at = ?
             WHERE node = ? AND version = ?`,
          )
          .run(outcome === 'effective' ? 'effective' : 'skipped', now, node, version);

        const olderOpen = this.db
          .prepare(
            `SELECT * FROM releases
             WHERE node = ? AND version < ? AND state IN ('pending', 'dispatched')
             ORDER BY version`,
          )
          .all(node, version) as ReleaseRow[];
        return { accepted: true, state: outcome === 'effective' ? 'effective' : 'skipped', olderOpen };
      }

      // failed：释放租约，回到 pending 等待重试，attempt 保留。
      this.db
        .prepare(
          `UPDATE releases
           SET state = 'pending', lease_owner = NULL, lease_token = NULL,
               lease_expires_at = NULL, updated_at = ?
           WHERE node = ? AND version = ?`,
        )
        .run(now, node, version);
      return { accepted: true, state: 'pending', olderOpen: [] };
    });

    const result = tx.immediate();
    if (result.accepted && outcome === 'effective' && result.olderOpen.length > 0 && probeOlder) {
      await this.closeOlderAfterProbe(node, result.olderOpen, probeOlder, isCancelled);
    }
    return { accepted: result.accepted, reason: result.reason, state: result.state };
  }

  /** 向接收端查证老版本后再结案：曾经生效 → effective，其余 → skipped/保留。 */
  private async closeOlderAfterProbe(
    node: string,
    olderOpen: ReleaseRow[],
    probeClient: ReceiverProbeClient,
    isCancelled?: () => boolean,
  ): Promise<void> {
    let probes: ReceiverProbe[];
    try {
      probes = await probeClient.probe(olderOpen.map((r) => ({ node, version: r.version })));
    } catch {
      // 查证不可用时保留未结案状态，周期补查/重启补查会兜底。
      return;
    }
    // 停止开始后才返回的查证结果不得再触发结案（旧实例的迟到响应）。
    if (isCancelled?.()) return;
    const byVersion = new Map(probes.map((p) => [p.version, p]));
    const apply = this.db.transaction((rows: ReleaseRow[]) => {
      if (isCancelled?.()) return;
      for (const row of rows) {
        const probe = byVersion.get(row.version);
        if (!probe) continue;
        if (probe.becameEffective) {
          this.db
            .prepare(`UPDATE releases SET state='effective', updated_at=? WHERE node=? AND version=?`)
            .run(Date.now(), node, row.version);
        } else {
          this.db
            .prepare(`UPDATE releases SET state='skipped', updated_at=? WHERE node=? AND version=?`)
            .run(Date.now(), node, row.version);
        }
      }
    });
    apply.immediate(olderOpen);
  }

  /** 进度查询：按节点+版本，或按节点列出全部。 */
  progress(node: string, version?: number): { node: string; version: number; state: ReleaseState; everEffective: boolean; superseded: boolean; attempt: number; leaseOwner: string | null }[] {
    const rows = (
      version === undefined
        ? (this.db
            .prepare('SELECT * FROM releases WHERE node = ? ORDER BY version')
            .all(node) as ReleaseRow[])
        : ([this.getRelease(node, version)].filter(Boolean) as ReleaseRow[])
    ).map((row) => ({
      node: row.node,
      version: row.version,
      state: row.state,
      everEffective: row.state === 'effective',
      superseded: row.state === 'skipped',
      attempt: row.attempt,
      leaseOwner: row.lease_owner,
    }));
    return rows;
  }

  /** 列出当前仍未结案（pending/dispatched，含租约已过期）的发布。扫描成本只与未结案量相关。 */
  listOpenReleases(includeActiveLeases: boolean, now: number): ReleaseRow[] {
    if (includeActiveLeases) {
      return this.db
        .prepare(`SELECT * FROM releases WHERE state IN ('pending','dispatched')`)
        .all() as ReleaseRow[];
    }
    return this.db
      .prepare(
        `SELECT * FROM releases
         WHERE state IN ('pending','dispatched')
           AND (lease_expires_at IS NULL OR lease_expires_at <= ?)`,
      )
      .all(now) as ReleaseRow[];
  }

  /**
   * 重启补查：只针对未结案版本向接收端查证，不触碰已结案历史。
   * - 接收端确认该版本曾经生效（becameEffective=true）→ 结案 effective
   * - 接收端有写入但被更高版本覆盖 → skipped（该版本从未成为生效版）
   * - 完全无写入记录：dispatched 且租约已过期 → 回到 pending 等待重新派发；
   *   pending 保持 pending；租约仍有效的 dispatched 跳过（进程可能还活着）。
   *
   * 应用阶段再检查一次是否已被并发/停止打断：拿到的 probe 结果若已过期
   * （例如旧实例停止后才返回），则放弃写库，避免迟到结果触发结案。
   */
  async reconcile(receiver: ReceiverProbeClient, isCancelled?: () => boolean): Promise<ReconcileCounters> {
    const counters: ReconcileCounters = { checked: 0, effective: 0, skipped: 0, errors: 0 };
    const now = Date.now();
    const open = this.listOpenReleases(true, now);
    if (open.length === 0) return counters;

    const probes = await receiver.probe(open.map((r) => ({ node: r.node, version: r.version })));
    if (isCancelled?.()) return counters;
    const byKey = new Map(probes.map((p) => [`${p.node}#${p.version}`, p]));

    const apply = this.db.transaction((rows: ReleaseRow[]) => {
      if (isCancelled?.()) return;
      for (const row of rows) {
        const probe = byKey.get(`${row.node}#${row.version}`);
        if (!probe) {
          counters.errors += 1;
          continue;
        }
        counters.checked += 1;
        // 已被其他路径结案的版本不再重复处理（避免迟到补查改写终态）。
        if (row.state === 'effective' || row.state === 'skipped') continue;
        if (probe.becameEffective) {
          this.db
            .prepare(`UPDATE releases SET state='effective', updated_at=? WHERE node=? AND version=?`)
            .run(Date.now(), row.node, row.version);
          this.db
            .prepare(
              `UPDATE releases SET state='skipped', updated_at=?
               WHERE node=? AND version<? AND state IN ('pending','dispatched')`,
            )
            .run(Date.now(), row.node, row.version);
          counters.effective += 1;
        } else if (probe.written) {
          this.db
            .prepare(`UPDATE releases SET state='skipped', updated_at=? WHERE node=? AND version=?`)
            .run(Date.now(), row.node, row.version);
          counters.skipped += 1;
        } else if (row.state === 'dispatched' && (row.lease_expires_at === null || row.lease_expires_at <= now)) {
          this.db
            .prepare(
              `UPDATE releases SET state='pending', lease_owner=NULL, lease_token=NULL,
               lease_expires_at=NULL, updated_at=? WHERE node=? AND version=?`,
            )
            .run(Date.now(), row.node, row.version);
        }
        // 其余情况（无写入且租约仍有效）保持原状
      }
    });
    apply.immediate(open);
    return counters;
  }

  /** 简单统计，测试中用来验证补查工作量不随历史增长。 */
  stats(): { total: number; open: number; effective: number; skipped: number } {
    const total = (this.db.prepare('SELECT COUNT(*) AS n FROM releases').get() as { n: number }).n;
    const open = (
      this.db.prepare(`SELECT COUNT(*) AS n FROM releases WHERE state IN ('pending','dispatched')`).get() as {
        n: number;
      }
    ).n;
    const effective = (this.db.prepare(`SELECT COUNT(*) AS n FROM releases WHERE state='effective'`).get() as {
      n: number;
    }).n;
    const skipped = (this.db.prepare(`SELECT COUNT(*) AS n FROM releases WHERE state='skipped'`).get() as {
      n: number;
    }).n;
    return { total, open, effective, skipped };
  }
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS releases (
  node             TEXT NOT NULL,
  version          INTEGER NOT NULL,
  config           TEXT NOT NULL,
  state            TEXT NOT NULL CHECK (state IN ('pending','dispatched','effective','skipped')),
  attempt          INTEGER NOT NULL DEFAULT 0,
  lease_owner      TEXT,
  lease_token      TEXT,
  lease_expires_at INTEGER,
  created_at       INTEGER NOT NULL,
  updated_at       INTEGER NOT NULL,
  PRIMARY KEY (node, version)
);
CREATE INDEX IF NOT EXISTS idx_releases_open ON releases(state, node, version);
`;
