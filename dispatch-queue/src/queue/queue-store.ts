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
  write_attempt: number;
  lease_owner: string | null;
  lease_token: string | null;
  lease_expires_at: number | null;
  lease_issued_at: number | null;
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
    this.migrate();
  }

  /** 旧库平滑升级：为既有 releases 表补齐写入授权相关列。 */
  private migrate(): void {
    const cols = new Set((this.db.prepare('PRAGMA table_info(releases)').all() as Array<{ name: string }>).map((c) => c.name));
    if (!cols.has('write_attempt')) {
      this.db.exec('ALTER TABLE releases ADD COLUMN write_attempt INTEGER NOT NULL DEFAULT 0');
    }
    if (!cols.has('lease_issued_at')) {
      this.db.exec('ALTER TABLE releases ADD COLUMN lease_issued_at INTEGER');
    }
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
               write_attempt = write_attempt + 1,
               lease_owner = ?,
               lease_token = ?,
               lease_expires_at = ?,
               lease_issued_at = ?,
               updated_at = ?
           WHERE node = ? AND version = ?`,
        )
        .run(workerId, leaseToken, expiresAt, now, now, row.node, row.version);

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
   * 汇报执行结果。
   * - effective/stale 是终态结论：只有当前有效领取者能确认，换手后的旧持有者收到 stale-owner；
   * - failed 表示“本轮没写成、请重派”：即便租约已过期/已换手（旧持有者迟到汇报），
   *   也安全地把版本交回 pending —— 若当前仍由该持有者占用则释放；
   *   若已换手到新持有者则不影响新租约（按 lease_token 匹配才清空）。
   * 生效汇报会把该节点“从未领取”的更老 pending 版本一并结案 skipped；
   * 已领取的老版本先向接收端查证，有写入事实才定终态，否则保留待重派。
   */
  async report(
    workerId: string,
    leaseToken: string,
    node: string,
    version: number,
    outcome: 'effective' | 'stale' | 'failed',
    probeOlder?: ReceiverProbeClient,
  ): Promise<{ accepted: boolean; reason?: string; state: ReleaseState }> {
    const now = Date.now();
    const tx = this.db.transaction((): {
      accepted: boolean;
      reason?: string;
      state: ReleaseState;
      olderOpen: ReleaseRow[];
    } => {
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

      if (outcome === 'failed') {
        if (ownerValid) {
          // 当前持有者主动放弃：释放租约回到 pending，等待重新派发。
          this.db
            .prepare(
              `UPDATE releases
               SET state = 'pending', lease_owner = NULL, lease_token = NULL,
                   lease_expires_at = NULL, lease_issued_at = NULL, updated_at = ?
               WHERE node = ? AND version = ?`,
            )
            .run(now, node, version);
          return { accepted: true, state: 'pending', olderOpen: [] };
        }
        // 调用方已不是当前持有者。若租约只是过期、尚未换手给别人（token 仍匹配），
        // 这份“没写成”的汇报仍然有效：交回 pending 立刻可重派，不必干等周期补查。
        const sameTokenExpired =
          row.lease_owner === workerId &&
          row.lease_token === leaseToken &&
          (row.lease_expires_at === null || row.lease_expires_at <= now);
        if (sameTokenExpired) {
          this.db
            .prepare(
              `UPDATE releases
               SET state = 'pending', lease_owner = NULL, lease_token = NULL,
                   lease_expires_at = NULL, lease_issued_at = NULL, updated_at = ?
               WHERE node = ? AND version = ? AND lease_token = ?`,
            )
            .run(now, node, version, leaseToken);
          return { accepted: true, state: 'pending', olderOpen: [] };
        }
        // 已换手给新的有效持有者：旧持有者的 failed 不能影响新租约。
        return { accepted: false, reason: 'stale-owner', state: row.state, olderOpen: [] };
      }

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

      return { accepted: false, reason: 'invalid-outcome', state: row.state, olderOpen: [] };
    });

    const result = tx.immediate();
    if (result.accepted && outcome === 'effective' && result.olderOpen.length > 0 && probeOlder) {
      await this.closeOlderAfterProbe(node, result.olderOpen, probeOlder);
    }
    return { accepted: result.accepted, reason: result.reason, state: result.state };
  }

  /**
   * 向接收端查证老版本后再结案：
   * - 从未被领取（attempt=0，仍是初始 pending）的版本：更高版本已生效，
   *   它永远不会再被领取 → skipped；
   * - 曾领取（attempt>0）且接收端有写入事实 → effective / skipped；
   * - 曾领取但查无写入（可能仍在执行或即将重派）→ 保留，交给租约超时重派或周期补查，
   *   绝不能凭“更高版本已生效”就把在途发布直接结案。
   */
  private async closeOlderAfterProbe(
    node: string,
    olderOpen: ReleaseRow[],
    probeClient: ReceiverProbeClient,
  ): Promise<void> {
    let probes: ReceiverProbe[];
    try {
      probes = await probeClient.probe(olderOpen.map((r) => ({ node, version: r.version })));
    } catch {
      // 查证不可用时保留未结案状态，周期补查/重启补查会兜底。
      return;
    }
    const byVersion = new Map(probes.map((p) => [p.version, p]));
    const apply = this.db.transaction((rows: ReleaseRow[]) => {
      for (const row of rows) {
        const probe = byVersion.get(row.version);
        if (row.attempt === 0) {
          // 从未领取：新版已生效，旧发布不再有派发价值。
          this.db
            .prepare(`UPDATE releases SET state='skipped', updated_at=? WHERE node=? AND version=?`)
            .run(Date.now(), node, row.version);
          continue;
        }
        // 曾领取：必须有接收端写入事实才能定终态；查无写入则保留待重派/补查。
        if (!probe || !probe.written) continue;
        this.db
          .prepare(`UPDATE releases SET state = ?, updated_at = ? WHERE node = ? AND version = ?`)
          .run(probe.becameEffective ? 'effective' : 'skipped', Date.now(), node, row.version);
      }
    });
    apply.immediate(olderOpen);
  }

  /** 进度查询：按节点+版本，或按节点列出全部。 */
  progress(node: string, version?: number): { node: string; version: number; state: ReleaseState; everEffective: boolean; superseded: boolean; attempt: number; writeAttempt: number; leaseOwner: string | null }[] {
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
      writeAttempt: row.write_attempt,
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
   * 重启/周期补查：只针对未结案版本向接收端查证，不触碰已结案历史。
   * - 接收端确认该版本曾经生效（becameEffective=true）→ 结案 effective
   * - 接收端有写入但被更高版本覆盖 → skipped（该版本从未成为生效版）
   * - 完全无写入记录：dispatched 且租约已过期 → 回到 pending 等待重新派发；
   *   租约仍有效则保持 dispatched（worker 可能仍在执行，不能凭“尚未写入”就结案）；
   *   pending 保持 pending。
   * 注意：“查无写入”永远不会产生 skipped —— 没有接收端写入事实就不能给一个发布定终态。
   */
  async reconcile(receiver: ReceiverProbeClient): Promise<ReconcileCounters> {
    const counters: ReconcileCounters = { checked: 0, effective: 0, skipped: 0, errors: 0 };
    const now = Date.now();
    const open = this.listOpenReleases(true, now);
    if (open.length === 0) return counters;

    const probes = await receiver.probe(open.map((r) => ({ node: r.node, version: r.version })));
    const byKey = new Map(probes.map((p) => [`${p.node}#${p.version}`, p]));

    const apply = this.db.transaction((rows: ReleaseRow[]) => {
      for (const row of rows) {
        const probe = byKey.get(`${row.node}#${row.version}`);
        if (!probe) {
          counters.errors += 1;
          continue;
        }
        counters.checked += 1;
        if (probe.becameEffective) {
          this.db
            .prepare(`UPDATE releases SET state='effective', updated_at=? WHERE node=? AND version=?`)
            .run(Date.now(), row.node, row.version);
          // 更老版本：从未领取（attempt=0）的直接 skipped（不会再派发）；
          // 曾领取的版本只在接收端确有写入事实时连带结案，查无写入的在途/重派版本保留。
          const older = this.db
            .prepare(
              `SELECT * FROM releases
               WHERE node = ? AND version < ? AND state IN ('pending','dispatched')`,
            )
            .all(row.node, row.version) as ReleaseRow[];
          for (const old of older) {
            if (old.attempt === 0) {
              this.db
                .prepare(`UPDATE releases SET state='skipped', updated_at=? WHERE node=? AND version=?`)
                .run(Date.now(), old.node, old.version);
              counters.skipped += 1;
              continue;
            }
            const p = byKey.get(`${old.node}#${old.version}`);
            if (!p || !p.written) continue;
            this.db
              .prepare(`UPDATE releases SET state = ?, updated_at = ? WHERE node = ? AND version = ?`)
              .run(p.becameEffective ? 'effective' : 'skipped', Date.now(), old.node, old.version);
            if (p.becameEffective) counters.effective += 1;
            else counters.skipped += 1;
          }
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
               lease_expires_at=NULL, lease_issued_at=NULL, updated_at=? WHERE node=? AND version=?`,
            )
            .run(Date.now(), row.node, row.version);
        }
        // 无写入且租约仍有效：保持 dispatched，等待 worker 完成或租约超时，绝不凭“尚未写入”结案。
      }
    });
    apply.immediate(open);
    return counters;
  }

  /** 列出仍在租约有效期内的领取（用于向接收端重新登记写入授权，例如接收端离线/重启后）。 */
  listActiveLeases(now: number): ReleaseRow[] {
    return this.db
      .prepare(
        `SELECT * FROM releases
         WHERE state = 'dispatched' AND lease_expires_at IS NOT NULL AND lease_expires_at > ?`,
      )
      .all(now) as ReleaseRow[];
  }

  /**
   * 领取已成功但写入授权登记最终失败时，仅在调用方仍是当前持有者的前提下释放租约，
   * 让该版本立刻回到可领取状态（避免等整个租约超时）。换手后的旧持有者无法清空新租约。
   */
  clearLeaseIfOwner(node: string, version: number, leaseToken: string): boolean {
    const result = this.db
      .prepare(
        `UPDATE releases
         SET state = 'pending', lease_owner = NULL, lease_token = NULL,
             lease_expires_at = NULL, lease_issued_at = NULL, updated_at = ?
         WHERE node = ? AND version = ? AND lease_token = ?`,
      )
      .run(Date.now(), node, version, leaseToken);
    return result.changes === 1;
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
  write_attempt    INTEGER NOT NULL DEFAULT 0,
  lease_owner      TEXT,
  lease_token      TEXT,
  lease_expires_at INTEGER,
  lease_issued_at  INTEGER,
  created_at       INTEGER NOT NULL,
  updated_at       INTEGER NOT NULL,
  PRIMARY KEY (node, version)
);
CREATE INDEX IF NOT EXISTS idx_releases_open ON releases(state, node, version);
`;
