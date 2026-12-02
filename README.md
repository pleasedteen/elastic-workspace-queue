# buildq —— 单机持久化多阶段构建队列（HTTP 访问边界版）

用 **Python 标准库 + 单个 SQLite 文件** 实现的持久化构建队列。多个工作进程通过
**HTTP 访问边界**（网关的 `/worker/*` 接口）领取并执行多阶段作业；提交方通过
带自描述文档的 HTTP 接口（及 CLI）提交作业、查看进度、获取最终结果。

worker **不直接打开 SQLite，也不读取服务器或其他进程的目录**：领取、续租、
回报进度/结果、下载接续所需的已确认构件全部走网关，且每个请求都受
「worker 凭证 + 当前租约能力令牌」双重约束。无任何第三方依赖，Python 3.9+。

## 它解决什么问题

* **工作区配额调度**：每个阶段必须拿到**足额**工作区额度才能开始；后续阶段需要多少
  额度由**上一阶段的已确认产物**决定。等待扩容期间已经留用的额度仍然计入总额度
  （总额度可配置，`--workspace-quota`）。
* **并行与复用**：额度够用时，不同作业的小阶段在不同进程上并行；同一 worker 可以
  沿用自己私有工作区里已填好的目录直接进入下一阶段（`reuse`）。
* **扩容互等（死锁）解除**：多个作业占着工作区互相等待对方扩容时，调度器让一个受害
  作业**交还**全部工作区与租约，其余作业先扩容；受害作业之后重新申请、**重新装载**
  （`reload`，所需已确认构件经网关按租约下载）并从最近一个已确认阶段接续。
  只要每个阶段单独都放得下、且仍有健康进程，整批作业一定能跑完。
* **结果一致性**：夹具是确定性的，`reuse` 和 `reload` 两条路径产出字节一致的最终结果；
  运行记录用 `fresh / reuse / reload` 三种 `path` 明确区分每条执行路径。
* **租约与故障接手**：只有持有当前有效租约（token + fencing 序号双重校验）的进程才能
  更新阶段进度与作业的配额归属；租约超时后，网关 reaper 精确回收，其他进程从队列里
  **已确认的阶段结果与构件**接手。
* **访问边界与越权防护**：worker 凭证与租约令牌分离；worker 只能读取**当前租约之前
  阶段**的已确认构件；知道其他作业号或进程名也无法越权、无法借重试取回他人领取结果；
  租约失效后的新读写一律被拒绝。
* **幂等与响应丢失**：领取/确认请求携带客户端 `request_id`，幂等记录与调度变更在同一
  事务提交；响应丢失甚至网关重启后，重试同一请求返回**首次原结果**，调度效果只发生一次。
* **重启续跑**：网关无状态，全部状态在 SQLite（WAL）与中央构件目录；重启后已完成作业
  及结果照常查询，幂等重试仍命中原响应，未完作业从已确认进度继续。

## 目录结构

```
buildq/
  db.py        SQLite 表结构、Scheduler（配额调度/死锁解除/租约/确认/精确回收/幂等）
  gateway.py   worker 访问边界服务：凭证鉴权、租约作用域、构件库、幂等操作
  fixtures.py  本地确定性构建夹具（产物决定下一阶段需求；两条路径结果一致）
  worker.py    HTTP worker（凭证、幂等领取/重试、心跳、私有工作区、边界取构件）
  server.py    无状态 HTTP 网关（提交方接口 + /worker/* 边界 + 后台 reaper）
  cli.py       提交方命令行客户端（submit/list/status/result/events/quota/enroll-worker）
examples/      示例作业夹具 JSON
tests/
  run_demo.py       端到端自验证（一条命令，80 秒内，49 项断言）
  test_scheduler.py 调度器不变量单元测试（不启子进程）
  test_worker_api.py 访问边界/鉴权/幂等/reaper 回归/HTTP 栈单元测试
```

## 架构与访问边界

```
提交方 (CLI / curl)
   │  POST /jobs, GET /jobs, /jobs/<id>, /events, /quota
   ▼
┌─────────────────────────────── buildq 网关 (buildq.server) ───────────────────────────────┐
│  HTTP 路由 + 提交方接口（保持兼容）                                                         │
│  /worker/* 边界：enroll / claims / heartbeat / loaded / complete / fail / artifacts          │
│      ├─ WorkerAPI：worker 凭证(secret sha256) + 租约令牌(token/fencing/过期) 双重校验       │
│      ├─ 幂等表 idempotency（(worker_id, request_id)，与状态变更同事务）                      │
│      ├─ Scheduler：配额/死锁/租约/确认/reap                                                 │
│      ├─ SQLite（WAL）：jobs/stages/leases/allocations/events/workers/idempotency            │
│      └─ 中央构件库 <artifact-root>/<job_id>/<seq>/{artifact.bin,manifest.json}             │
└───────────────────────────────────────────────────────────────────────────────────────────┘
        ▲ HTTP（Bearer worker secret + X-Lease-Token）            ▲ HTTP
        │                                                         │
 Worker A：私有 --workdir（仅自己读写）                    Worker B：私有 --workdir
  本地保留 reuse 工作区；reload 时只下载本租约所需的          ……
  prior 阶段已确认构件
```

旧版 worker 直接 `--db ./data/queue.db` 打开同一个 SQLite、并共享
`--workdir` 构件目录；现在 worker **只持有网关地址与自己的凭证**，部署时可以把它放在
无法读取数据库文件和其他进程目录的隔离边界里。

## 快速开始

所有命令在项目根目录执行。

### 1. 启动队列网关（可配置工作区总额度、构件目录、租约 TTL）

```bash
python3 -m buildq.server --db ./data/queue.db --port 8080 \
    --workspace-quota 10 --artifact-root ./data/artifacts --lease-ttl 15
```

* `--artifact-root` 默认为 `<db 所在目录>/artifacts`，集中保存已确认构件；
* `--lease-ttl` 是租约有效期秒数（worker 按 TTL/3 心跳）；
* 打开 `http://127.0.0.1:8080/` 可看到机器/人类可读的全部端点说明（含 `/worker/*`）。

### 2. 注册并启动工作进程（每个 worker 一个私有工作区）

推荐用 CLI 注册凭证并写入 0600 凭证文件，然后启动 worker：

```bash
# 注册 worker-1，凭证写入它的私有目录
python3 -m buildq.cli --base http://127.0.0.1:8080 enroll-worker \
    --worker-id w1 --cred-file ./homes/w1/cred.json

# 启动 worker：--workdir 是该进程私有的工作区根（不要与其他 worker 共享）
python3 -m buildq.worker --server http://127.0.0.1:8080 \
    --workdir ./homes/w1/work --cred-file ./homes/w1/cred.json
```

再为 w2、w3 各执行一次（不同 `--worker-id`、不同 `--cred-file`、不同 `--workdir`）。

也可以省略凭证：worker 会以 `--worker-id`（或随机 ID）向网关**自动注册一个新身份**
并把 secret 打印到日志；但若该 ID 已注册，必须改用凭证文件/`--worker-secret`
（或环境变量 `BUILDQ_WORKER_SECRET`）。

> 注意：worker 不再接受 `--db`。它不需要、也不应该能读到 SQLite 文件或
> `./data/artifacts` 中央构件目录——构件只通过带租约授权的 HTTP 接口获取。

### 3. 提交作业、查进度、取结果（HTTP/CLI 与旧版完全一致）

```bash
# 提交（examples 下有现成夹具）
python3 -m buildq.cli submit --file examples/parallel-job.json
# 也可以走 curl：
curl -s localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"name":"demo","spec":{"stages":[
    {"name":"compile","workspace":2,"grow":0,"artifact":{"size":1,"load":64},"sleep":1},
    {"name":"test","grow":1,"artifact":{"size":1,"load":128},"sleep":1}]}}'

python3 -m buildq.cli list                 # 列出全部作业
python3 -m buildq.cli status <job_id>      # 阶段级进度
python3 -m buildq.cli result <job_id>      # 最终结果（完成后）
python3 -m buildq.cli events <job_id>      # 运行记录（含 fresh/reuse/reload 路径）
python3 -m buildq.cli quota                # 总额度/已用/各作业配额归属
```

## worker 访问边界（安全语义）

| 端点 | 作用 | 授权 |
| --- | --- | --- |
| `POST /worker/enroll` | 注册新 worker，返回一次性 `secret`（库内只存 sha256） | 开放注册**新** ID；已存在 ID 返回 409 |
| `POST /worker/claims` | 幂等领取下一阶段，返回租约（token/fencing/path/spec/prev_result/lease_ttl） | worker 凭证 |
| `POST /worker/leases/<stage>/heartbeat` | 续租 | worker 凭证 + `X-Lease-Token` + fencing + 未过期 |
| `POST /worker/leases/<stage>/loaded` | 登记工作区实际装载 | 同上 |
| `POST /worker/leases/<stage>/complete` | 幂等确认阶段：结果 JSON + `artifact_b64`（+`manifest_b64`） | 同上；过期拒绝 |
| `POST /worker/leases/<stage>/fail` | 幂等回报阶段失败 | 同上 |
| `GET /worker/leases/<stage>/artifacts` | 列出本租约可读的历史构件 | 同上；只含 `seq < 当前阶段 seq` |
| `GET /worker/leases/<stage>/artifacts/<seq>/<name>` | 读取指定已确认构件字节 | 同上，且该 seq 必须已确认、在范围内 |

所有 `/worker/*`（enroll 除外）请求带：

```
X-Worker-Id: w1
Authorization: Bearer <enroll 返回的 secret>
X-Lease-Token: <领取响应里的 token>     # 租约作用域请求
X-Lease-Fencing: <fencing>              # 写请求
```

保证的性质（`tests/run_demo.py` 第 5 节与 `tests/test_worker_api.py` 均有断言）：

1. **凭证隔离**：不知道 secret 就无法以某 worker 身份调用；知道别人的 `worker_id`
   （进程名）没有任何帮助。
2. **最小构件范围**：构件端点只按路径中的 `stage_id` 查租约并从租约派生 `job_id`，
   只允许读当前阶段之前、且已确认的构件；猜测其他作业号/阶段号或用他人 token 都会
   得到 401/403。
3. **重试命名空间隔离**：幂等键是 `(认证后的 worker_id, request_id)`；用别人的
   `request_id` 字符串在自己凭证下重试，只会得到自己的领取结果，拿不到他人租约。
4. **过期即拒绝**：租约 `expires_at` 过后，新的构件读取（403 `lease_expired`）与
   续租/装载/确认/失败写入（409 `lease_expired`）一律被拒；reaper 是否已经先行回收
   不影响拒绝结果。
5. **幂等且恰好一次调度效果**：领取/确认的幂等记录与租约发放/阶段确认在同一个
   `BEGIN IMMEDIATE` 事务内提交；同一请求重试返回首次响应（响应头
   `Idempotent-Replay: true`），即使网关进程重启、状态从 SQLite 重新加载也一样；
   事件计数保证 `stage_claimed`/`stage_succeeded` 各只有一次。
6. **回收精确**：reaper 只删除过期的那一条租约；若同一作业存在更新的租约
   （间隙租约过期与他进程接手交错），不会按 job 误删新租约、不会清空新归属，
   running 阶段不会成为无人能接的孤儿。死锁交还时会一并撤销受害者的存续租约。

worker 客户端对连接错误/5xx/网关重启用**同一个 request 字节**做带预算的重试；
心跳线程只在收到“租约确定性失效”（403/409 lease 类）时放弃当前阶段，传输错误
下一拍继续续租。

## 一条命令跑完整验证（80 秒内）

```bash
python3 tests/run_demo.py
```

它会在临时目录里**自行启动** 1 个队列网关和多个**只走 HTTP 边界**的工作进程
（每个 worker 独立凭证文件与私有工作区，网关使用 1s 短租约与独立构件目录），
自动完成并断言（实测约 19~25 秒，退出码 0 表示全部 **49 项断言**通过）：

1. **并行**：配额够用时，3 个作业的小阶段分布在 3 个进程上同时执行
   （串行约 12s，实测约 5s）；
2. **复用**：同一进程沿用上一阶段私有工作区进入下一阶段，记录出现 `reuse`；
3. **扩容互等**：两个大作业各自扩容需求超过空闲额度且总和超过总额度，调度器触发
   `quota_reclaimed`，一个作业 `reload`（构件经 `/worker` 下载）接续、另一个
   `reuse` 继续，最终都成功，两条路径最终哈希完全一致、额度守恒并全额归还；
4. **故障接手**：强杀（SIGKILL）持有短租约的 victim 进程，租约过期后健康进程
   从已确认阶段结果 `reload` 接手并跑完；
5. **访问边界与幂等**（黑盒 HTTP 探针）：无 token/伪 token/跨 worker 身份/越序
   构件/跨作业 stage_id 全部被拒；同 request_id 领取与确认重试返回原结果；
   用他人 request_id 重试拿不到他人领取；网关重启后重放仍命中原响应且
   claim/success 事件各仅一次；租约过期后的读（403）写（409）被拒；
   新租约 reload 接手并跑完、哈希一致；CLI `list/status/enroll-worker` 冒烟通过；
6. **重启续跑**：重启队列网关后，历史作业结果字节一致可查，新作业正常跑完。

另有不启子进程的轻量测试（13 项）：

```bash
python3 -m unittest tests.test_scheduler tests.test_worker_api -v
# 或 discovery：
python3 -m unittest discover -s tests -v
```

## 作业夹具字段

```json
{
  "stages": [
    {
      "name": "compile",
      "workspace": 2,                          // 仅第 0 阶段需要：初始工作区额度
      "grow": 0,                               // 下一阶段相对本阶段产物新增的额度
      "artifact": {"size": 1, "load": 64},     // 产物占用单位与构件字节数
      "sleep": 1.0                             // 模拟构建耗时（秒）
    }
  ]
}
```

第 N（N≥1）阶段的工作区需求由第 N-1 阶段的已确认结果决定：
`next_need = 当前占用 + artifact.size + grow`。

## 关键设计与一致性保证

### 数据模型（SQLite，WAL 模式）

| 表 | 作用 |
| --- | --- |
| `meta` | 可配置的工作区总额度 `workspace_quota` |
| `jobs` | 作业状态、夹具、最终结果 |
| `stages` | 每阶段状态与**已确认结果**（接手与重启的恢复点） |
| `leases` | 当前租约：stage 主键、token、fencing 序号、过期时间、执行路径 |
| `allocations` | 每作业当前 `held`（留用即计入总额）/`loaded`（已实际装载）与归属租约 |
| `events` | 全量运行记录，`path` 区分 fresh/reuse/reload |
| `workers` | 边界 worker 身份：`worker_id` + 注册密钥的 sha256 + 最近活跃 |
| `idempotency` | `(worker_id, request_id)` 幂等记录与首次响应（重启后仍有效） |

所有写操作走 `BEGIN IMMEDIATE` 短事务 + 进程内锁，配合 SQLite 写锁保证调度决策原子；
读连接另开，配合 `busy_timeout` 重试。网关后台 reaper 每 0.2s 精确回收过期租约，
并周期性清理 24h 前的幂等记录。

### 构件流

worker 在自己的私有工作区里执行夹具并产出 `artifact.bin`/`manifest.json`；
确认阶段时把构件字节随 `complete` 请求上传，网关原子写入中央构件库
（临时文件 + `os.replace`）。`reload` 时 worker 凭新租约逐个下载 `seq < 当前 seq`
的已确认 `artifact.bin` 拷回私有工作区作为链条文件；确定性夹具保证两条路径的
最终哈希一致。构件读接口只对「租约有效 + 序号在范围内 + 阶段已确认」开放。

### 三条执行路径

* `fresh`：第 0 阶段全新装载（无历史构件）；
* `reuse`：同一 worker 仍持有作业的有效租约、私有工作区已填好，直接进入下一阶段；
* `reload`：工作区曾被死锁解除收回，或原进程租约失效，按网关下发的已确认构件重建
  工作区后接续。

租约在阶段之间**随进程迁移**（同一归属链 fencing 不变、token 换新），在作业收尾、
死锁收回（撤销该作业全部租约）或 reaper 精确回收时删除。心跳会校验租约未过期且
阶段仍在 running；过期租约无法被旧持有者续租或写入，只能由 reaper 回收后被他人接手。

### 为什么不会活锁 / 一定能终止

死锁解除确定性地选择“当前持有额度最少、最早提交”的作业作为受害者；它被交还后
`held=0` 且租约被撤销，立刻退出受害者集合，等待环被打破，其余作业得以扩容。
已交还的作业保留已确认阶段结果，重新装载后从断点接续，因此每个作业都在推进，
不会无限循环。
若某作业的单个阶段本身就大于总额度，则它永远无法开始（这是容量约束，而非死锁），
单元测试 `test_oversized_single_stage_never_runs` 固定了这一行为。
