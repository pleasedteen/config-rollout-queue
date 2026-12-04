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
| 慢响应/重连不串结果 | 每条请求带单调递增 `reqId`，响应按 `reqId` 多路复用关联，不按到达顺序认领；超时即回收连接，迟到应答随旧连接销毁（测试 7 有断言） |
| 周期补查不叠加、不积压 | 周期轮带在途护栏，上一轮未结束时定时触发直接跳过；手工 `reconcile` 独立发起，不被卡住的周期轮阻塞 |

## 目录结构

```
src/
  common/protocol.ts          换行分隔 JSON 的 TCP 协议、带退避重连的客户端
  common/cli.ts               通用命令行客户端
  queue/queue-store.ts        队列核心：发布/领取/租约/汇报/补查（全部事务化）
  queue/queue-server.ts       队列服务进程
  receiver/receiver-store.ts  接收端核心：防回退写入、版本留痕、查证
  receiver/receiver-server.ts 接收端服务进程
  worker/worker.ts            工作进程：领取 → 写入 → 汇报
test/
  harness.ts                  进程组/临时目录/断言等待等测试夹具
  integration.test.ts         6 个集成场景，一条命令跑完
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
| `PROBE_TIMEOUT_MS` | 队列单次查证请求超时，超时回收连接并等待下一轮 | `8000` |
| `RECEIVER_FIXTURE` | 接收端开启 `probe-delay-*` 慢响应夹具（仅测试用） | 关 |
| `DEBUG_PROTOCOL=1` | 打印协议层连接/超时/迟到应答诊断日志 | 关 |
| `POLL_MS` | worker 空队列轮询间隔 | `200` |
| `NODE_FILTER` | worker 只领取指定节点（夹具） | 无 |
| `PRE_WRITE_DELAY_MS` | 领取后写入前延迟，模拟卡在执行途中（夹具） | `0` |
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
| `reconcile` | 无 | 立即对未结案版本补查一次，返回 `stats`；查证失败时 `ok=false, failed=true` 并带 `error`，未结案版本原样保留 |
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
| `probe-delay-next` / `probe-delay-sticky` / `probe-delay-reset` | `delayMs` | 慢响应夹具（仅 `RECEIVER_FIXTURE=1` 时可用）：下一次 / 持续 / 取消 probe 延迟 |
| `shutdown` | 无 | 优雅关闭接收端进程（响应排空后再退出） |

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
6. 补查复杂度：构造 20 条已结案历史 + 1 条未结案，断言接收端收到的 probe 条目数恰好等于未结案数；
7. 慢响应/重连不串结果：周期补查卡在慢响应时定时触发只跳过不积压，手工补查独立完成并覆盖发起时全部待结案项，查证失败在响应中可辨别且不误结案，超时后的迟到应答被丢弃，连接恢复后各请求收到自己的结果；期间任务领取与续租照常。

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

**查证调用链的结果归属。** 周期补查、手工补查、汇报后连带查证共用队列到接收端的一条长连接。
客户端为每条请求分配单调递增的 `reqId`，服务端原样回填，客户端按 `reqId` 而不是响应到达顺序关联结果，
因此同一连接上的多个在途请求（如手工补查与卡住的周期轮并行）各取各的响应。请求超时后客户端主动
销毁当前连接，半卡死连接上的迟到应答随旧连接一起被丢弃（协议层有显式日志），不可能交给后续调用；
连接关闭会立即拒绝全部在途请求，由退避重连建立新连接。周期补查由在途标记保护：上一轮未结束时
定时触发直接跳过，既不启动新一轮也不排队；手工补查绕过该护栏独立执行。查证失败（超时/断连/服务端
错误）与“查证为否定结论”严格区分：失败时不结案任何版本，并在 `reconcile` 响应中以
`ok=false, failed=true, error=...` 显式返回。

**状态机。**

```
pending ──claim──▶ dispatched ──report effective──▶ effective（终态）
                       │           ──report stale──────▶ skipped（终态）
                       │           ──report failed─────▶ pending（可重试）
                       └─租约超时/重启补查：probe 有效→effective；写入未生效→skipped；无写入→pending
```
