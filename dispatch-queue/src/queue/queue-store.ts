import { randomUUID } from 'node:crypto';
import Database from 'better-sqlite3';
import type { Database as DB } from 'better-sqlite3';

/** 发布生命周期状态。 */
export type ReleaseState = 'pending' | 'dispatched' | 'effective' | 'skipped';

/** 节点迁移状态：preparing（种子投递中）→ cutover（已切换，旧端冻结）→ done（迁移前版本全部结案）。 */
export type MigrationState = 'preparing' | 'cutover' | 'done';

export interface MigrationRow {
  migration_id: string;
  node: string;
  state: MigrationState;
  target_addr: string;
  cutover_version: number | null;
  created_at: number;
  updated_at: number;
}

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
  /** 该节点当前应写入的接收端（迁移节点指向新端，其余为默认端）。 */
  receiverAddr?: string;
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

/** 按接收端地址发起查证：迁移节点路由到新端，其余路由到默认端。 */
export type ProbeFn = (addr: string, entries: Array<{ node: string; version: number }>) => Promise<ReceiverProbe[]>;

/**
 * 队列持久化层。全部状态保存在 SQLite，WAL 模式；
 * 关键操作（claim / report）使用单条 BEGIN IMMEDIATE 事务串行化。
 *
 * defaultReceiverAddr 是未迁移节点使用的接收端；迁移中的节点按 node_migrations.target_addr 路由。
 */
export class QueueStore {
  private readonly db: DB;
  private readonly defaultReceiverAddr: string;

  constructor(path: string, defaultReceiverAddr = '127.0.0.1:7101') {
    this.defaultReceiverAddr = defaultReceiverAddr;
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

  // ---------------- 节点迁移 ----------------

  /**
   * 节点当前应写入的接收端。
   * preparing 阶段旧端尚未冻结，仍路由旧端，保证任意时刻最多一端能让新写入生效；
   * cutover/done 后路由新端。
   */
  targetReceiverFor(node: string): string {
    const row = this.db
      .prepare("SELECT target_addr, state FROM node_migrations WHERE node = ?")
      .get(node) as { target_addr: string; state: MigrationState } | undefined;
    if (row && row.state !== 'preparing') return row.target_addr;
    return this.defaultReceiverAddr;
  }

  getMigration(node: string): MigrationRow | null {
    return (
      (this.db.prepare('SELECT * FROM node_migrations WHERE node = ?').get(node) as MigrationRow | undefined) ?? null
    );
  }

  listMigrations(includeDone = false): MigrationRow[] {
    if (includeDone) {
      return this.db.prepare('SELECT * FROM node_migrations ORDER BY created_at').all() as MigrationRow[];
    }
    return this.db
      .prepare("SELECT * FROM node_migrations WHERE state != 'done' ORDER BY created_at")
      .all() as MigrationRow[];
  }

  /**
   * 开启一次节点迁移（幂等）：
   * 同一 node+targetAddr 重复调用返回既有记录；目标地址不同则拒绝，避免同一次迁移指向两个接收端。
   * 迁移期间发布照常入库、其他节点照常派发；preparing 阶段本节点仍路由旧端，
   * 待种子成功后原子切到 cutover 才改路由新端。
   */
  beginMigration(node: string, targetAddr: string): { created: boolean; migration: MigrationRow; reason?: string } {
    const now = Date.now();
    const tx = this.db.transaction((): { created: boolean; migration: MigrationRow; reason?: string } => {
      const existing = this.getMigration(node);
      if (existing) {
        if (existing.target_addr !== targetAddr) {
          return { created: false, migration: existing, reason: 'target-conflict' };
        }
        return { created: false, migration: existing };
      }
      const migrationId = randomUUID();
      this.db
        .prepare(
          `INSERT INTO node_migrations(migration_id, node, state, target_addr, cutover_version, created_at, updated_at)
           VALUES (?, ?, 'preparing', ?, NULL, ?, ?)`,
        )
        .run(migrationId, node, targetAddr, now, now);
      return { created: true, migration: this.getMigration(node)! };
    });
    return tx.immediate();
  }

  /**
   * 记录切换上界（仍是 preparing，claim 路由仍指旧端）：cutover_version = 此刻已发布最大版本。
   * 这样种子只覆盖“迁移前版本”；在种子成功投递前不让新端承接写入，避免出现两端都不可写的窗口。幂等。
   */
  markCutoverBoundary(node: string): MigrationRow | null {
    const now = Date.now();
    const tx = this.db.transaction((): MigrationRow | null => {
      const migration = this.getMigration(node);
      if (!migration || migration.state !== 'preparing') return migration;
      if (migration.cutover_version !== null) return migration; // 上界只定一次
      const maxRow = this.db
        .prepare('SELECT MAX(version) AS v FROM releases WHERE node = ?')
        .get(node) as { v: number | null };
      this.db
        .prepare(
          `UPDATE node_migrations SET cutover_version = ?, updated_at = ?
           WHERE node = ? AND state = 'preparing'`,
        )
        .run(maxRow.v, now, node);
      return this.getMigration(node);
    });
    return tx.immediate();
  }

  /**
   * 原子切换：preparing → cutover。仅在种子已成功投递后调用；此后 claim 才路由到新端。
   * 旧端此前已持久化冻结，因此切换瞬间起只有新端能让该节点的新写入生效。幂等。
   */
  markCutover(node: string): MigrationRow | null {
    const now = Date.now();
    const tx = this.db.transaction((): MigrationRow | null => {
      const migration = this.getMigration(node);
      if (!migration || migration.state === 'done') return migration;
      if (migration.state === 'cutover') return migration;
      this.db
        .prepare(
          `UPDATE node_migrations SET state = 'cutover', updated_at = ?
           WHERE node = ? AND state = 'preparing'`,
        )
        .run(now, node);
      return this.getMigration(node);
    });
    return tx.immediate();
  }

  /** 迁移前（版本号 ≤ cutover_version）的未结案发布，用于种子查证与完成判定。 */
  listPreCutoverOpen(node: string): ReleaseRow[] {
    const migration = this.getMigration(node);
    if (!migration || migration.cutover_version === null) return [];
    return this.db
      .prepare(
        `SELECT * FROM releases
         WHERE node = ? AND version <= ? AND state IN ('pending', 'dispatched')
         ORDER BY version`,
      )
      .all(node, migration.cutover_version) as ReleaseRow[];
  }

  /**
   * 迁移完成判定：已切换且迁移前版本全部结案 → done。
   * 迁移期间新发布（version > cutover_version）的在途处理不阻塞迁移收尾。
   */
  refreshMigrationDone(node: string): MigrationRow | null {
    const tx = this.db.transaction((): MigrationRow | null => {
      const migration = this.getMigration(node);
      if (!migration || migration.state !== 'cutover') return migration;
      const open = this.listPreCutoverOpen(node);
      if (open.length === 0) {
        this.db
          .prepare("UPDATE node_migrations SET state = 'done', updated_at = ? WHERE node = ?")
          .run(Date.now(), node);
      }
      return this.getMigration(node);
    });
    return tx.immediate();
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
        receiverAddr: this.targetReceiverFor(row.node),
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
    probe?: ProbeFn,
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
    if (result.accepted && outcome === 'effective' && result.olderOpen.length > 0 && probe) {
      await this.closeOlderAfterProbe(node, result.olderOpen, probe);
    }
    return { accepted: result.accepted, reason: result.reason, state: result.state };
  }

  /** 向该节点当前接收端查证老版本后再结案：曾经生效 → effective，其余 → skipped/保留。 */
  private async closeOlderAfterProbe(node: string, olderOpen: ReleaseRow[], probe: ProbeFn): Promise<void> {
    let probes: ReceiverProbe[];
    try {
      probes = await probe(this.targetReceiverFor(node), olderOpen.map((r) => ({ node, version: r.version })));
    } catch {
      // 查证不可用时保留未结案状态，周期补查/重启补查会兜底。
      return;
    }
    const byVersion = new Map(probes.map((p) => [p.version, p]));
    const apply = this.db.transaction((rows: ReleaseRow[]) => {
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
   * 重启/周期补查：只针对未结案版本向“该节点当前接收端”查证，不触碰已结案历史。
   * 迁移中的节点查证新端（迁移前版本由新端迁移事实回答），其余查证默认端，按地址分组发送。
   * - 接收端确认该版本曾经生效（becameEffective=true）→ 结案 effective
   * - 接收端有写入但被更高版本覆盖 → skipped（该版本从未成为生效版）
   * - 完全无写入记录：dispatched 且租约已过期 → 回到 pending 等待重新派发；
   *   pending 保持 pending；租约仍有效的 dispatched 跳过（进程可能还活着）。
   */
  async reconcile(probe: ProbeFn): Promise<ReconcileCounters> {
    const counters: ReconcileCounters = { checked: 0, effective: 0, skipped: 0, errors: 0 };
    const now = Date.now();
    const open = this.listOpenReleases(true, now);
    if (open.length === 0) return counters;

    // 按目标接收端地址分组：单次补查的跨进程条目总数仍等于未结案版本数，与已结案历史无关。
    const groups = new Map<string, ReleaseRow[]>();
    for (const row of open) {
      const addr = this.targetReceiverFor(row.node);
      const list = groups.get(addr);
      if (list) list.push(row);
      else groups.set(addr, [row]);
    }

    const byKey = new Map<string, ReceiverProbe>();
    for (const [addr, rows] of groups) {
      let probes: ReceiverProbe[];
      try {
        probes = await probe(addr, rows.map((r) => ({ node: r.node, version: r.version })));
      } catch {
        // 该接收端暂不可用：整组保留未结案，下个周期继续兜底，不丢结论。
        for (const row of rows) counters.errors += 1;
        continue;
      }
      for (const p of probes) byKey.set(`${p.node}#${p.version}`, p);
    }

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
CREATE TABLE IF NOT EXISTS node_migrations (
  migration_id     TEXT PRIMARY KEY,
  node             TEXT NOT NULL UNIQUE,
  state            TEXT NOT NULL CHECK (state IN ('preparing','cutover','done')),
  target_addr      TEXT NOT NULL,
  cutover_version INTEGER,
  created_at       INTEGER NOT NULL,
  updated_at       INTEGER NOT NULL
);
`;
