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
| 同一宿主可并行运行多套隔离服务 | 每套（队列/接收端/worker）是独立类实例，各自端口与 SQLite；`DispatchGroup` 分别启停 |
| 停止 1 秒内停稳，即使请求一直无响应 | 停止时主动 abort 在途请求并销毁连接，不依赖对端回包或 15 秒请求超时 |
| 原监听地址与 SQLite 路径可立即复用 | `server.close` 已释放端口，SQLite 在停止流程末尾同步 `close()`；测试断言同端口同库可重启 |
| 旧实例迟到响应不触发写入/汇报/结案 | 关闭后不再执行 handler、丢弃迟到结果；补查在应用阶段再检查取消标记；worker 以 AbortSignal 丢弃迟到回包 |
| 重开后按“曾经生效”结案 | 用原数据库启动即对未结案版本 `probe` 接收端留痕，曾经生效 → `effective` |

## 目录结构

```
src/
  common/protocol.ts          换行分隔 JSON 的 TCP 协议、可即时关闭的服务端/客户端
  common/lifecycle.ts         可打断的 sleep 与有界等待（1 秒停稳的基础）
  common/cli.ts               通用命令行客户端
  queue/queue-store.ts        队列核心：发布/领取/租约/汇报/补查（全部事务化）
  queue/queue-service.ts      队列服务类（可同进程多实例）
  queue/queue-server.ts       独立队列进程（保留原命令）
  receiver/receiver-store.ts  接收端核心：防回退写入、版本留痕、查证
  receiver/receiver-service.ts 接收端服务类（可同进程多实例）
  receiver/receiver-server.ts 独立接收端进程（保留原命令）
  worker/worker-service.ts    工作角色类（领取 → 写入 → 汇报，可被停止打断）
  worker/worker.ts            独立工作进程（保留原命令）
  host/group.ts               一套隔离服务（队列+接收端+若干 worker）的组合启停
  host/host.ts                宿主进程：同一事件循环运行多套域名
test/
  harness.ts                  进程组/临时目录/断言等待等测试夹具
  integration.test.ts         6 个集成场景，一条命令跑完
  host.test.ts                宿主双实例：卡住/停止/重开/另一套持续派发（一条命令交付）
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

### 同一宿主内并行多套隔离服务

一个 Node.js 事件循环里可以运行多套完全隔离的派发服务，分别启停、互不串库。
一套 = 队列 + 接收端 + 若干 worker，全部是普通的类实例：

```ts
import { DispatchGroup } from './src/host/group.js';

const a = await DispatchGroup.start({
  name: 'a', queuePort: 7600, receiverPort: 7601,
  queueDbPath: 'data/a-queue.db', receiverDbPath: 'data/a-receiver.db',
  workers: [{ workerId: 'a-w', pollMs: 40 }],
});
// ... 另一套 b 用不同端口/路径同时运行 ...
await a.stop(); // 1 秒内停稳；a 的端口与 SQLite 路径可立即被新实例复用
```

也可以用宿主进程命令直接跑多套（`HOST_GROUPS` 逗号分隔域名）：

```bash
HOST_GROUPS='a,b' DOMAINS_DIR=data \
QUEUE_PORT_A=7600 RECEIVER_PORT_A=7601 WORKERS_A=2 \
QUEUE_PORT_B=7610 RECEIVER_PORT_B=7611 WORKERS_B=2 \
npm run host
```

每套域名对应以下变量（`<KEY>` 为域名大写）：`QUEUE_PORT_<KEY>`、`RECEIVER_PORT_<KEY>`、
`QUEUE_DB_<KEY>`、`RECEIVER_DB_<KEY>`、`WORKERS_<KEY>`、`LEASE_MS_<KEY>`、`SWEEP_MS_<KEY>`。
对任一套的队列/接收端发 TCP `shutdown` 只停该套，其它套继续派发。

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
| `AFTER_WRITE_DELAY_MS` | 写入后汇报前延迟，制造“已写入未汇报”窗口（夹具） | `0` |
| `DISABLE_HEARTBEAT=1` | 停止续租，制造租约超时换手（夹具） | 关 |
| `CRASH_AFTER_WRITE=1` | 接收端写入成功后立即硬退出、不汇报（夹具） | 关 |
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
| `claim` | `workerId`，可选 `node` | `claimed`；成功时带 `node/version/config/leaseToken/attempt` |
| `heartbeat` | `workerId, leaseToken` | `renewed`，换手后旧持有者为 false |
| `report` | `workerId, leaseToken, node, version, outcome` | `accepted`；失败原因 `stale-owner` / `already-closed` |
| `progress` | `node`，可选 `version` | `rows[]`：`state/everEffective/superseded/attempt/leaseOwner` |
| `reconcile` | 无 | 立即对未结案版本补查一次，返回 `stats` |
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
| `write` | `node, version, config, workerId` | `becameEffective`、`duplicate`、`currentEffectiveVersion` |
| `probe` | `entries:[{node,version}]` | 每项 `written` / `becameEffective`，供队列补查 |
| `current` | `node` | 节点当前生效版本与完整配置 |
| `history` | `node` | 全部写入留痕（含被防回退拒绝生效的迟到写入） |
| `probe-metrics` | 无 | 累计 probe 批次/条目数，验证补查量只随未结案数增长 |
| `shutdown` | 无 | 优雅关闭接收端进程 |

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

### 一条命令验证“卡住/停止/重开/另一套持续派发”

```bash
npm run test:host
```

在同一宿主进程内启动多套隔离服务，逐项断言（80 秒硬上限，通常 1 秒级完成）：

1. 两套服务（各自端口 + SQLite）在同一事件循环运行；停掉 A 的同时 B 继续完成派发，
   A 用原端口、原数据库立即重启且结案状态保留，B 看不到 A 的数据；
2. 队列发往一个“只接受连接、永不回包”的接收端：请求在途时 `stop()` 仍 < 1 秒停稳，
   原端口/原 SQLite 立即复用；黑洞在停止后迟到回包，原库状态不变（不结案）；
   worker 在 claim 请求无响应时同样 < 1 秒停稳，迟到“领取成功”回包也不会触发写入；
3. 某版本写入接收端后、汇报前整组停止：旧实例不落库，原库仍为 `dispatched`；
   用原端口/原库重开（不带 worker），仅靠启动补查按“曾经生效”结案为 `effective`。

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

**停止为什么能 1 秒内完成。** 角色不只是“停止接受新请求”，而是主动打断所有等待：
停止时立即 abort 在途请求、销毁连接、清掉定时器；`sleep`/夹具延迟都挂在 AbortSignal 上，
因此即使对端永不回包也不会等到 15 秒请求超时。服务端关闭后不再执行 handler 且丢弃迟到结果；
补查在应用结果前再检查一次取消标记，旧实例迟到拿到 probe 也不会结案；
worker 停止后丢弃迟到的 claim 响应，绝不再写入或汇报。端口由 `server.close` 释放、
SQLite 在停止流程末尾同步 `close()`，所以原地址与原路径可立即被新实例复用。

**状态机。**

```
pending ──claim──▶ dispatched ──report effective──▶ effective（终态）
                       │           ──report stale──────▶ skipped（终态）
                       │           ──report failed─────▶ pending（可重试）
                       └─租约超时/重启补查：probe 有效→effective；写入未生效→skipped；无写入→pending
```
