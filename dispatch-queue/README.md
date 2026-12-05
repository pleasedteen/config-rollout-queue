# 持久化缓存路由派发队列

给构建节点下发缓存路由配置的持久化派发队列。提交方按 **目标节点 + 递增版本号 + 完整配置** 发布，
多个独立工作进程从队列领取任务并写入本地模拟接收端。队列与接收端各自使用独立的 SQLite 数据库，
任意一端独立重启后都能继续处理并查询原有状态。

## 它保证了什么

| 需求 | 实现方式 |
| --- | --- |
| 同节点同版本重发是同一条发布 | `releases` 表主键 `(node, version)`，重发返回 `created=false`，配置以首次为准 |
| 同节点积压多版本时只允许领取最新版 | `claim` 只在每节点 `MAX(version)` 的未结案版本中选，旧版保持 `pending` |
| 旧版卡在执行途中，新版仍可被另一进程领取 | 领取条件只看“未结案最大版本 + 租约空闲”，不等待旧版本结束 |
| 领取超时可换手 | 租约带 `lease_expires_at`，到期后任何 worker 可重新领取，`attempt` 递增 |
| 换手后只有当前领取者能确认 | 汇报校验 `workerId + leaseToken + 租约未过期`，旧持有者收到 `stale-owner` |
| 新版生效后迟到旧版写入不能回退配置 | 接收端按版本单调生效，旧版写入留痕但 `became_effective=0`，当前版本不变 |
| 结案区分“曾经生效”和“跳过” | 终态 `effective` / `skipped`；进度查询同时给出 `everEffective`、`superseded` |
| 写入后、汇报前进程退出也能正确结案 | 接收端留有写入事实，队列重启/周期补查通过 `probe` 查证后结案 |
| 补查量不随已结案历史增长 | 补查只 `SELECT` 未结案版本，probe 批次大小 = 当前未结案数（测试 6 有断言） |
| 节点可在线迁到独立空接收端 | `migrate-begin` 驱动 冻结旧端→种子接续→原子切换，迁移期间照常发布、其他节点照常派发 |
| 切换后旧端在途/迟到写入不能生效 | 旧端持久化 `freeze-node`，冻结后写入一律返回 `node-frozen`，任务回 pending 改由新端执行 |
| 新端接续原生效版本且后续仍防回退 | 种子只带当前生效版本（完整配置）+ 未结案查证事实，新端以其为单调基线 |
| 旧端退出后仍能判定迁移前版本是否曾生效 | 查证事实随种子落到新端 `migration_facts`，probe 不依赖旧端 |
| 迁移传输量不随已结案历史增长 | 种子仅含 1 条当前生效版本 + 未结案版本事实，与历史总量无关（迁移测试 6 有断言） |
| 队列/接收端中途用原库重启可续跑 | 迁移状态、冻结、种子全部落库，重启后 `pumpMigrations` 从断点推进同一次迁移 |

## 目录结构

```
src/
  common/protocol.ts          换行分隔 JSON 的 TCP 协议、带退避重连的客户端、端口占用重试监听
  common/cli.ts               通用命令行客户端
  queue/queue-store.ts        队列核心：发布/领取/租约/汇报/补查/节点迁移状态机（全部事务化）
  queue/queue-server.ts       队列服务进程（含迁移编排与接收端连接池）
  receiver/receiver-store.ts 接收端核心：防回退写入、版本留痕、查证、迁移种子与节点冻结
  receiver/receiver-server.ts 接收端服务进程
  worker/worker.ts            工作进程：领取 → 按 claim 路由写入 → 汇报
test/
  harness.ts                  进程组/临时目录/多接收端/重启等测试夹具
  integration.test.ts         6 个基础集成场景，一条命令跑完
  migration.test.ts           8 个节点迁移场景（双接收端、迟到写入、重启续跑），一条命令跑完
scripts/demo.ts               一键本地演示（自带全部夹具）
```

## 安装与启动

要求 Node.js >= 20（开发环境为 Node 22）。`better-sqlite3` 有预编译二进制；离线环境下会用本地 g++ 编译。

```bash
npm install
npm run build
```

三个进程（各自独立、可独立重启）：

```bash
# 1) 接收端（模拟构建节点上的本地接收端）
RECEIVER_PORT=7101 RECEIVER_DB=data/receiver.db npm run receiver

# 2) 队列
QUEUE_PORT=7100 QUEUE_DB=data/queue.db \
RECEIVER_ADDR=127.0.0.1:7101 LEASE_MS=10000 SWEEP_MS=5000 npm run queue

# 3) 工作进程，想开几个开几个
QUEUE_ADDR=127.0.0.1:7100 RECEIVER_ADDR=127.0.0.1:7101 npm run worker
```

服务就绪时会向 stdout 打印一行 `{"ready":true,...}`，便于编排脚本等待。
不想编译也可以直接用 TS 源运行：`node --import tsx src/queue/queue-server.ts`。

### 环境变量

| 变量 | 作用 | 默认 |
| --- | --- | --- |
| `QUEUE_PORT` / `QUEUE_DB` | 队列监听端口 / SQLite 路径 | 必填 / `data/queue.db` |
| `RECEIVER_PORT` / `RECEIVER_DB` | 接收端监听端口 / SQLite 路径 | 必填 / `data/receiver.db` |
| `RECEIVER_ADDR` / `QUEUE_ADDR` | 队列→接收端、worker→队列的地址 | `127.0.0.1:7101` / `127.0.0.1:7100` |
| `LEASE_MS` | 租约时长，worker 心跳间隔取其 1/3 | `10000` |
| `SWEEP_MS` | 队列周期补查间隔 | `5000` |
| `POLL_MS` | worker 空队列轮询间隔 | `200` |
| `NODE_FILTER` | worker 只领取指定节点（夹具） | 无 |
| `PRE_WRITE_DELAY_MS` | 领取后写入前延迟，模拟卡在执行途中（夹具） | `0` |
| `DISABLE_HEARTBEAT=1` | 停止续租，制造租约超时换手（夹具） | 关 |
| `CRASH_AFTER_WRITE=1` | 接收端写入成功后立即硬退出、不汇报（夹具） | 关 |
| `PIN_RECEIVER=1` | 无视 claim 携带的目标接收端、始终写启动地址，模拟迁移后仍连旧端的在途 worker（夹具） | 关 |
| `ONESHOT=1` | 处理一条（或发现无任务）后退出（夹具） | 关 |

## 接口用法

协议是 TCP 上每行一个 JSON 请求/响应。用自带 CLI 即可手工调用：

```bash
node dist/common/cli.js 127.0.0.1:7100 '{"op":"publish","node":"build-01","version":3,"config":{"routes":["cache-7"]}}'
```

### 队列接口（端口 7100）

| op | 参数 | 返回要点 |
| --- | --- | --- |
| `publish` | `node, version, config` | `created`（同 node+version 重发为 false）、`state` |
| `claim` | `workerId`，可选 `node` | `claimed`；成功时带 `node/version/config/leaseToken/attempt/receiverAddr`（迁移节点的 `receiverAddr` 指向新端） |
| `heartbeat` | `workerId, leaseToken` | `renewed`，换手后旧持有者为 false |
| `report` | `workerId, leaseToken, node, version, outcome` | `accepted`；失败原因 `stale-owner` / `already-closed` |
| `progress` | `node`，可选 `version` | `rows[]`：`state/everEffective/superseded/attempt/leaseOwner` |
| `reconcile` | 无 | 立即对未结案版本补查一次，返回 `stats` |
| `migrate-begin` | `node, targetAddr` | 节点迁移入口；驱动冻结旧端→种子接续→原子切换，返回 `migration`（`preparing/cutover/done`） |
| `migrate-status` | `node` | 迁移记录 `migration` 与迁移前未结案版本 `preCutoverOpen` |
| `migrate-list` | 可选 `includeDone` | 全部（或未完成）迁移列表 |
| `stats` | 无 | `total/open/effective/skipped` 计数 |
| `shutdown` | 无 | 优雅关闭队列进程 |

`report.outcome` 三种取值：

- `effective`：接收端确认该版本成为当前生效配置；队列结案 `effective`，并查证后连带结案更老版本；
- `stale`：接收端确认写入过但被更新版本压制、从未生效；队列结案 `skipped`；
- `failed`：写入异常；释放租约回到 `pending`，等待重新派发。

进度示例：

```json
{
  "ok": true,
  "rows": [
    { "node": "build-01", "version": 1, "state": "skipped",   "everEffective": false, "superseded": true,  "attempt": 1, "leaseOwner": null },
    { "node": "build-01", "version": 2, "state": "effective", "everEffective": true,  "superseded": false, "attempt": 1, "leaseOwner": "w-1" }
  ]
}
```

### 接收端接口（端口 7101）

| op | 参数 | 返回要点 |
| --- | --- | --- |
| `write` | `node, version, config, workerId` | `becameEffective`、`duplicate`、`currentEffectiveVersion`；节点已迁移冻结时返回错误 `node-frozen` |
| `probe` | `entries:[{node,version}]` | 每项 `written` / `becameEffective`，供队列补查；本地无记录时回退迁移事实表 |
| `current` | `node` | 节点当前生效版本与完整配置 |
| `history` | `node` | 全部写入留痕（含被防回退拒绝生效的迟到写入） |
| `migrate-seed` | `migrationId, node, current, facts` | 迁移种子：接续当前生效版本+未结案查证事实，整包幂等 |
| `freeze-node` | `migrationId, node` | 持久化冻结节点，之后写入一律 `node-frozen`，重启后冻结仍在 |
| `migration-info` | `node` | 迁移接续/冻结状态（种子、生效版本、事实条数、本地写入数） |
| `probe-metrics` | 无 | 累计 probe 批次/条目数，验证补查量只随未结案数增长 |
| `shutdown` | 无 | 优雅关闭接收端进程 |

## 节点迁移

把指定节点从旧接收端迁到一个**独立的空接收端**，迁移期间该节点照常提交发布、其他节点照常派发生效。
入口是队列上的 `migrate-begin`：

```bash
# 先在目标端口拉起一个空接收端（独立数据库），再发起迁移
node dist/common/cli.js 127.0.0.1:7100 '{"op":"migrate-begin","node":"build-01","targetAddr":"127.0.0.1:7201"}'
```

状态机与保证：

```
preparing ──冻结旧端→ 定 cutover 上界 → 旧端查证未结案 → 种子投递新端成功 ──▶ cutover ──迁移前版本全部结案──▶ done
```

- **最多一端生效**：`preparing` 阶段 claim 仍路由旧端；只有种子确认落库后才原子翻到 `cutover` 改路由新端，
  不会出现“两端都不可写”或“两端同时生效”的窗口。
- **旧端在途/迟到写入不能生效**：切换先持久化 `freeze-node`，旧端对该节点的写入此后一律 `node-frozen`；
  worker 收到后汇报 `failed`，任务回 `pending` 并改由新端执行。
- **新端接续且仍防回退**：种子只带 1 条当前生效版本（完整配置）+ 迁移前未结案版本的查证事实；
  新端以该版本为单调基线，后续发布版本号更高才生效，迟到旧版依旧留痕但不生效。
- **旧端可彻底退出**：迁移前未结案版本“是否曾生效”的结论已随种子落到新端 `migration_facts`，
  旧端退出后队列仅凭新端就能补查结案；已结案历史的进度仍在队列库可查。
- **传输量有界**：种子大小 = 1 条当前生效版本 + 未结案版本事实数，不随已结案历史增长。
- **重启续跑**：迁移记录、冻结、种子全部落库；队列或接收端用原库重启后，周期/启动 `pumpMigrations`
  从断点继续推进同一次迁移（`migrationId` 不变）。目标端暂时不可达时迁移停在 `preparing`，恢复后自动续上。

## 一键集成测试

安装依赖后一条命令启动所需全部组件（队列、接收端、多个带夹具的 worker 子进程），
覆盖换手、版本交错、写入后失联、双端独立重启、补查复杂度等场景，通常 20 秒内完成，硬上限 80 秒：

```bash
npm run test:integration
```

场景清单：

1. 提交幂等：同 node+version 重发是同一条发布，版本号递增；
2. 同节点积压只允许领取最新版，新版生效后老版本结案 `skipped`；
3. 租约超时换手：旧持有者停止续租 → 新 worker 接手 → 旧持有者迟到汇报被 `stale-owner` 拒绝；
4. 版本交错：旧版卡在执行途中，新版由另一进程领取先生效，迟到旧版写入不回退配置；
5. 写入后失联：worker 写入接收端后硬退出，队列与接收端**分别独立重启**，补查区分“曾经生效 / 写入但未生效 / 从未写入”；
6. 补查复杂度：构造 20 条已结案历史 + 1 条未结案，断言接收端收到的 probe 条目数恰好等于未结案数。

### 节点迁移测试（本地双接收端）

一条命令启动 队列 + 旧/新两个独立接收端 + 多个夹具 worker，覆盖交接、迟到写入与重启续跑，
通常 15 秒内完成，硬上限 80 秒：

```bash
npm run test:migration
```

场景清单：

1. 迁移期间该节点照常发布，其他节点照常派发并生效；
2. 交接内容：新端接续原生效版本与完整配置，旧端持久化冻结；
3. 旧端冻结后在途/迟到写入被 `node-frozen` 拒绝，任务改由新端完成，新版本只在新端生效；
4. 缓存旧端地址的在途 worker（`PIN_RECEIVER` 夹具）写入被冻结兜底，重新派发后在新端生效；
5. 切换后新端接续防回退：迟到旧版写入留痕但不生效，版本保持单调；
6. 旧端退出后，迁移前未结案版本仍可凭新端迁移事实判定“曾生效/未生效”，已结案历史可查，
   且断言种子事实条数恰好等于未结案数（不随历史增长）；
7. 队列与新接收端分别用原库重启后，同一次迁移（同一 `migrationId`）继续完成；
8. 目标端不可达时迁移停在 `preparing` 不切路由，目标端在同地址恢复后自动续跑完成。

只想快速看效果可以跑演示（临时目录、自动清理）：

```bash
npm run demo
```

## 关键设计说明

**为什么“曾经生效”不会被误判成 skipped。** 接收端的 `writes` 表对每次写入记录 `became_effective`。
队列在新版生效连带处理老版本、以及重启/周期补查时，都先向接收端 `probe` 查证：
查证为曾经生效的记 `effective`，写入过但未生效的记 `skipped`，查无写入且租约已过期的回到 `pending` 重派。
查证服务暂时不可用时保留未结案状态，下个周期继续兜底，不会丢结论。

**并发正确性。** `claim` 与 `report` 都是 `BEGIN IMMEDIATE` 单事务，SQLite 写锁把多进程并发串行化，
不会出现两个 worker 同时确认同一轮执行。worker 侧带自动退避重连，队列/接收端重启期间不会崩退。

**状态机。**

```
pending ──claim──▶ dispatched ──report effective──▶ effective（终态）
                       │           ──report stale──────▶ skipped（终态）
                       │           ──report failed─────▶ pending（可重试）
                       └─租约超时/重启补查：probe 有效→effective；写入未生效→skipped；无写入→pending
```

**迁移为什么能保证“最多一端生效、旧端迟到写入不生效”。** 切换顺序被刻意安排为
先冻结旧端（持久化 `frozen_nodes`，write 直接拒绝）、再投递种子、最后才把节点的 claim 路由原子翻到新端。
冻结与路由切换都落库，因此即使队列或接收端中途重启，也不会出现两端同时可写、或旧端在重启后重新放开写入。
新端的 `node_current` 由种子的当前生效版本建立单调基线，防回退逻辑在迁移后原样生效。

**迁移为什么不依赖旧端在线、也不搬运历史。** 队列只把“迁移前未结案版本”在旧端的查证结论
（`written` / `becameEffective`）作为事实种子写入新端 `migration_facts`；新端 `probe` 本地无记录时回退该表。
已结案版本的进度是队列库自身状态，本就不需要再问接收端。因此种子体积只与未结案量相关，旧端退出后结论不丢。
