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
| 领取超时可换手 | 租约带 `lease_expires_at`，到期后任何 worker 可重新领取，`attempt`/`writeAttempt` 递增 |
| **生产 claim 的写入权限绑定到每轮领取** | claim 成功后队列向接收端登记 `write_grant`（worker + leaseToken + 轮次 + 节点/版本 + 完整原配置 + 租约有效期） |
| **接收端只接受有有效授权的写入** | write 必须带 `leaseToken + writeAttempt`，节点、版本、完整配置、worker、有效期全部匹配才落地，否则拒绝并在 `write_rejections` 留痕 |
| **超时换手后旧领取不能让配置生效** | 新一轮领取 upsert 授权并把旧授权标记 `revoked`；旧 token 的写入即使新领取者尚未写入也被 `stale-grant` 拒绝 |
| **队列重启不恢复过期授权** | 补查只重登“当前仍有效租约”；已撤销/过期授权不会复活，授权状态持久在接收端 |
| **接收端短暂离线时有效领取仍可写入** | claim 时授权登记按退避重试，周期/启动补查会重登有效租约；worker 写入在租约窗口内重试 |
| 换手后只有当前领取者能确认 | 汇报校验 `workerId + leaseToken + 租约未过期`，旧持有者收到 `stale-owner` |
| **同版本授权重写幂等** | 同一 node+version 的有效授权重复写入返回 `duplicate=true`，不产生第二条留痕 |
| 新版生效后迟到旧版写入不能回退配置 | 接收端按版本单调生效，旧版写入留痕但 `became_effective=0`，当前版本不变；无有效授权的写入直接被闸门拒绝 |
| 结案区分“曾经生效”和“跳过” | 终态 `effective` / `skipped`；进度查询同时给出 `everEffective`、`superseded` |
| 写入后、汇报前进程退出也能正确结案 | 接收端留有写入事实，队列重启/周期补查通过 `probe` 查证后结案 |
| 补查量不随已结案历史增长 | 补查只 `SELECT` 未结案版本，probe 批次大小 = 当前未结案数（测试 6 有断言） |

## 目录结构

```
src/
  common/protocol.ts          换行分隔 JSON 的 TCP 协议、带退避重连的客户端
  common/cli.ts               通用命令行客户端
  queue/queue-store.ts        队列核心：发布/领取/租约/授权轮次/汇报/补查（全部事务化）
  queue/queue-server.ts       队列服务进程：claim 后登记写入授权，补查重登有效租约
  receiver/receiver-store.ts  接收端核心：写入授权闸门、防回退写入、拒绝留痕、版本查证
  receiver/receiver-server.ts 接收端服务进程
  worker/worker.ts            工作进程：领取 → 登记授权 → 携带授权写入 → 汇报
test/
  harness.ts                  进程组/临时目录/断言等待等测试夹具
  integration.test.ts         8 个集成场景，一条命令跑完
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
| `claim` | `workerId`，可选 `node` | `claimed`；成功时带 `node/version/config/leaseToken/writeAttempt/leaseExpiresAt/attempt`，并已在接收端登记写入授权 |
| `heartbeat` | `workerId, leaseToken` | `renewed`，换手后旧持有者为 false |
| `report` | `workerId, leaseToken, node, version, outcome` | `accepted`；失败原因 `stale-owner` / `already-closed` |
| `progress` | `node`，可选 `version` | `rows[]`：`state/everEffective/superseded/attempt/writeAttempt/leaseOwner` |
| `reconcile` | 无 | 立即对未结案版本补查一次，并补登有效租约的授权，返回 `stats` |
| `stats` | 无 | `total/open/effective/skipped` 计数 |
| `shutdown` | 无 | 优雅关闭队列进程 |

`claim` 成功的同时队列会向接收端 `register-grant`。若接收端在整个租约窗口内都不可达，
队列返回 `error=grant-unavailable` 并释放本次租约（`claimed=true, ok=false`），worker 稍后重新领取即可，
不会出现“领到任务却永远无法写入”的悬挂授权。

`report.outcome` 三种取值：

- `effective`：接收端确认该版本成为当前生效配置；队列结案 `effective`，并查证后连带结案更老版本；
- `stale`：接收端确认写入过但被更新版本压制、从未生效；队列结案 `skipped`；
- `failed`：写入异常或被授权闸门拒绝；当前持有者（或租约刚过期、尚未换手的原持有者）释放租约回到 `pending`，等待重新派发。

进度示例：

```json
{
  "ok": true,
  "rows": [
    { "node": "build-01", "version": 1, "state": "skipped",   "everEffective": false, "superseded": true,  "attempt": 1, "writeAttempt": 1, "leaseOwner": null },
    { "node": "build-01", "version": 2, "state": "effective", "everEffective": true,  "superseded": false, "attempt": 1, "writeAttempt": 1, "leaseOwner": "w-1" }
  ]
}
```

### 接收端接口（端口 7101）

| op | 参数 | 返回要点 |
| --- | --- | --- |
| `register-grant` | `node, version, workerId, leaseToken, writeAttempt, config, issuedAt, expiresAt` | 队列在每轮 claim 后调用；新一轮领取撤销同 node+version 的旧授权 |
| `write` | `node, version, config, workerId, leaseToken, writeAttempt` | 授权全部匹配才落地；返回 `becameEffective`、`duplicate`、`currentEffectiveVersion`；拒绝码 `unauthorized-write` / `stale-grant` / `config-mismatch` |
| `probe` | `entries:[{node,version}]` | 每项 `written` / `becameEffective`，供队列补查 |
| `current` | `node` | 节点当前生效版本与完整配置 |
| `history` | `node` | 全部写入留痕（含被防回退拒绝生效的迟到写入及其授权轮次） |
| `grant` | `node, version` | 当前登记的写入授权（含 `revokedAt`，调试/审计用） |
| `rejections` | 可选 `node` | 授权闸门的持久拒绝记录（原因、细节、时间），供审计结案 |
| `probe-metrics` | 无 | 累计 probe 批次/条目数，验证补查量只随未结案数增长 |
| `shutdown` | 无 | 优雅关闭接收端进程 |

**写入授权闸门的拒绝规则：**

- `unauthorized-write`：接收端没有该 node+version 的登记授权（裸写/伪造节点或版本）；
- `stale-grant`：授权已被新一轮换手撤销、租约已过期，或 worker / leaseToken / writeAttempt 与登记不符；
- `config-mismatch`：写入配置与领取时登记的完整原配置深度比较不一致（字段被篡改或缺漏）。

所有拒绝都写入 `write_rejections` 表并立即独立提交，不会随任何回滚丢失；被拒的配置不会进入 `writes`，
因此既不能生效，也不会污染防回退判断与 `probe` 查证。

## 一键集成测试

安装依赖后一条命令启动所需全部组件（队列、接收端、多个带夹具的 worker 子进程），
覆盖换手、版本交错、写入后失联、双端独立重启、授权闸门、补查复杂度等场景，通常 35 秒内完成，硬上限 110 秒：

```bash
npm run test:integration
```

场景清单：

1. 提交幂等：同 node+version 重发是同一条发布，版本号递增；
2. 同节点积压只允许领取最新版，新版生效后从未领取的老版本结案 `skipped`；
3. 租约超时换手：旧持有者停止续租 → 新 worker 接手 → 旧持有者迟到写入被授权闸门 `stale-grant` 拒绝；
4. 版本交错：旧版卡途中授权过期被闸门拒绝，新版另进程领取先生效，重派后的旧版写入留痕但不回退配置；
5. 写入后失联：worker 写入接收端后硬退出，队列与接收端**分别独立重启**，补查区分“曾经生效 / 写入但未生效 / 从未写入”；
6. 补查复杂度：构造 20 条已结案历史 + 1 条未结案，断言接收端收到的 probe 条目数恰好等于未结案数；
7. 写入授权闸门：裸写、伪造 token/轮次/worker、错节点/版本、篡改配置全部被拒且留痕；同授权重写幂等；换手后旧授权立即失效；
8. 离线与重启：接收端短暂离线时有效领取在恢复后补登授权并写入；**队列短暂离线时 worker 凭已登记授权直接写接收端**，恢复后补查依据持久历史结案；队列重启不复活过期授权；接收端重启后周期补查重登有效租约，在途领取仍可写入。

只想快速看效果可以跑演示（临时目录、自动清理）：

```bash
npm run demo
```

## 关键设计说明

**写入授权如何与每轮领取绑定。** 队列的 `releases` 表为每次 claim 维护单调递增的 `writeAttempt`
（与租约 token、签发/过期时间一起持久化）。claim 事务提交后，队列把
`(node, version, workerId, leaseToken, writeAttempt, 完整 config, issuedAt, expiresAt)`
登记到接收端的 `write_grants` 表；同一 node+version 的新一轮领取会先把旧授权 `revoked` 再 upsert。
worker 的 write 请求必须回传同一组身份字段，接收端在写事务之外先过授权闸门：
未登记 → `unauthorized-write`；已撤销/过期/身份不符 → `stale-grant`；配置深度比较不一致 → `config-mismatch`。
拒绝用独立事务写入 `write_rejections`，因此即使外层写入回滚，审计痕迹也不丢。

**为什么“超时换手后旧领取不能让配置生效”。** 授权的撤销发生在新一轮 claim 登记授权的那一刻，
不依赖旧 worker 是否知情、也不要求新 worker 已经写入。旧 worker 随后的任何 write
都只能匹配到已 `revoked` 的授权行而被 `stale-grant` 拒绝。授权状态保存在接收端自己的 SQLite，
队列重启只会重登“当前仍有效”的租约，已撤销/过期授权不会被恢复。

**接收端短暂离线为什么不影响有效领取。** 有两层兜底：claim 时 `register-grant` 在租约窗口内退避重试，
窗口内恢复即可成功；队列的启动/周期 reconcile 还会把所有未过期租约的授权重新登记一遍，
覆盖接收端重启导致授权表丢失的情况。worker 侧的 write 同样在租约窗口内重试连接错误。
若接收端在整个租约窗口都不可达，队列释放该次租约交回重新派发，避免悬挂。

**为什么“曾经生效”不会被误判成 skipped。** 接收端的 `writes` 表对每次写入记录 `became_effective`。
队列在新版生效连带处理老版本、以及重启/周期补查时，都先向接收端 `probe` 查证：
查证为曾经生效的记 `effective`，写入过但未生效的记 `skipped`，查无写入且租约已过期的回到 `pending` 重派。
**查无写入永远不会产生 skipped**——尤其要区分“从未领取（attempt=0）”和“领取后尚未写入”：
前者在更高版本生效时可直接 skipped（不会再派发），后者必须保留未结案，等真正写入或租约超时，
否则一个仍在途的合法发布会被提前误结案。查证服务暂时不可用时保留未结案状态，下个周期继续兜底。

**并发正确性。** `claim` 与 `report` 都是 `BEGIN IMMEDIATE` 单事务，SQLite 写锁把多进程并发串行化，
不会出现两个 worker 同时确认同一轮执行。接收端授权登记同样事务化，撤销旧授权与写入新授权在同一事务内。
worker 侧带自动退避重连，队列/接收端重启期间不会崩退。

**状态机。**

```
pending ──claim(+登记授权)──▶ dispatched ──report effective──▶ effective（终态）
                                  │           ──report stale──────▶ skipped（终态）
                                  │           ──report failed─────▶ pending（可重试，writeAttempt 递增）
                                  └─租约超时/重启补查：probe 有写入且生效→effective；写入未生效→skipped；
                                    无写入且租约过期→pending；无写入但租约仍有效→保持 dispatched
```
