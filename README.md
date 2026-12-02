# buildq —— 单机持久化多阶段构建队列

用 **Python 标准库 + 单个 SQLite 文件** 实现的持久化构建队列。多个工作进程领取并执行
多阶段作业；提交方通过带自描述文档的 HTTP 接口提交作业、查看进度、获取最终结果。
无任何第三方依赖，Python 3.9+ 即可运行。

## 它解决什么问题

* **工作区配额调度**：每个阶段必须拿到**足额**工作区额度才能开始；后续阶段需要多少
  额度由**上一阶段的已确认产物**决定。等待扩容期间已经留用的额度仍然计入总额度
  （总额度可配置，`--workspace-quota`）。
* **并行与复用**：额度够用时，不同作业的小阶段在不同进程上并行；同一进程可以沿用
  已填好的工作区直接进入下一阶段（`reuse`）。
* **扩容互等（死锁）解除**：多个作业占着工作区互相等待对方扩容时，调度器让一个受害
  作业**交还**全部工作区，其余作业先扩容；受害作业之后重新申请、**重新装载**
  （`reload`）并从最近一个已确认阶段接续。只要每个阶段单独都放得下、且仍有健康进程，
  整批作业一定能跑完。
* **清理与额度归还解耦**：扩容互等交还、作业成功/失败时**不立即释放额度**，而是在
  `cleanups` 表登记持久化清理任务；待物理工作区**实际清理完成**后额度才归还。清理
  期间的占用继续计入 `/quota`（`cleaning` 字段），历史结果始终可查。清理卡住时，其他
  阶段只要剩余额度足够就能照常领取。强杀清理进程后，用原数据库和工作目录重启队列，
  其他进程会接续清理；`running→done` 是一次性状态迁移，**额度只归还一次**。
* **结果一致性**：夹具是确定性的，`reuse` 和 `reload` 两条路径产出字节一致的最终结果；
  运行记录用 `fresh / reuse / reload` 三种 `path` 明确区分每条执行路径。
* **租约与故障接手**：只有持有当前有效租约（token + fencing 序号双重校验）的进程才能
  更新阶段进度与作业的配额归属。租约超时后，其他进程从队列里**已确认的阶段结果**接手。
* **重启续跑**：服务器无状态，全部状态在 SQLite（WAL）。重启后已完成作业及结果照常
  查询，未完作业从已确认进度继续。

## 目录结构

```
buildq/
  db.py        SQLite 表结构、Scheduler（配额调度/死锁解除/租约/确认/回收/清理任务）
  fixtures.py  本地确定性构建夹具（产物决定下一阶段需求；两条路径结果一致）
  worker.py    工作进程（领取、装载/复用/重装、心跳、确认、失约保护、清理线程）
  server.py    无状态 HTTP 接口（自描述文档）
  cli.py       提交方命令行客户端
examples/      示例作业夹具 JSON
tests/
  run_demo.py      端到端自验证（一条命令，80 秒内）
  test_scheduler.py 调度器与清理状态机不变量单元测试
```

## 快速开始

所有命令在项目根目录执行。

### 1. 启动队列服务器（可配置工作区总额度）

```bash
python3 -m buildq.server --db ./data/queue.db --port 8080 --workspace-quota 10
```

打开 `http://127.0.0.1:8080/` 即可看到机器/人类可读的接口说明。

### 2. 启动多个工作进程（可在不同终端，或同一台机器起多个）

```bash
python3 -m buildq.worker --db ./data/queue.db --workdir ./data/workspaces --worker-id w1
python3 -m buildq.worker --db ./data/queue.db --workdir ./data/workspaces --worker-id w2
python3 -m buildq.worker --db ./data/queue.db --workdir ./data/workspaces --worker-id w3
```

工作进程直接读写同一个 SQLite 文件，服务器只是提交方的网关——所以服务器重启不影响
正在运行的 worker。

### 3. 提交作业、查进度、取结果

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

### 作业夹具字段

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

## 一条命令跑完整验证（80 秒内）

```bash
python3 tests/run_demo.py
```

它会在临时目录里**自行启动** 1 个队列服务器和多个工作进程，自动完成并断言（约 22 秒）：

1. **并行**：配额够用时，3 个作业的小阶段分布在 3 个进程上同时执行（串行约 12s，实测约 5s）；
2. **复用**：同一进程沿用上一阶段工作区进入下一阶段，记录出现 `reuse`；
3. **扩容互等**：两个大作业各自扩容需求超过空闲额度且总和超过总额度，调度器触发
   `quota_reclaimed`，一个作业 `reload` 接续、另一个 `reuse` 继续，最终都成功，
   且两条路径最终哈希完全一致、额度守恒并在物理清理后全额归还；
4. **故障接手**：强杀（SIGKILL）持有短租约的 victim 进程，租约过期后健康进程从已确认
   阶段结果 `reload` 接手并跑完；
5. **清理生命周期（核心）**：
   * 作业成功/被回收后只登记清理任务，物理清理完成前占用继续计入 `/quota`
     （`used` 含 `cleaning`），历史结果照常可查；
   * 用阻塞门让清理**卡住**，验证剩余额度足够的小作业仍能正常领取完成、总量不超额；
   * **强杀**所有清理进程并用原数据库/工作目录**重启队列**，新进程接续清理（新 token、
     fencing/attempts 递增），工作区被实际删除、额度归还；
   * 每个清理任务恰好一个 `done` 终态与一条 `cleanup_done` 事件，**额度只归还一次**；
   * 再制造一次扩容互等，验证被回收工作区的作业从已确认产物 `reload` 重装、跳过已确认
     阶段并正常完成，事件继续区分 `reuse` 与 `reload`；
6. **重启续跑**：重启队列服务器后，历史作业结果字节一致可查，新作业正常跑完。

退出码 0 表示全部 38 项断言通过。另有不启子进程的轻量不变量测试（9 个用例，含清理
状态机、失约接续、只还一次、清理卡住不阻塞他人等）：

```bash
python3 -m unittest tests.test_scheduler -v
```

## 关键设计与一致性保证

### 数据模型（SQLite，WAL 模式）

| 表 | 作用 |
| --- | --- |
| `meta` | 可配置的工作区总额度 `workspace_quota` |
| `jobs` | 作业状态、夹具、最终结果 |
| `stages` | 每阶段状态与**已确认结果**（接手与重启的恢复点） |
| `leases` | 当前租约：token、fencing 序号、过期时间、执行路径 |
| `allocations` | 每作业当前 `held`（留用/待清理都计入总额）/`loaded`（已实际装载）/`cleaning`（待物理清理、不可再用）与归属 |
| `cleanups` | 持久化工作区清理任务：`pending→running→done`，带独立租约与 fencing，失约可接续、终态只到达一次 |
| `events` | 全量运行记录，`path` 区分 fresh/reuse/reload，清理各阶段另有 `cleanup_*` 事件 |

所有写操作走 `BEGIN IMMEDIATE` 短事务 + 进程内锁，配合 SQLite 写锁保证调度决策原子；
读连接另开，配合 `busy_timeout` 重试。

### 清理状态机：为什么“物理清理完才还额度”且“只还一次”

```
回收/作业结束 ──► cleanups 插入 pending（allocations.held 不动，cleaning=held）
                       │
   任一 worker 的清理线程 claim_cleanup
                       ▼
                  running（worker_id + token + fencing，心跳续租）
                       │
        ┌──────────────┴───────────────┐
   正常 rmtree 完成                进程被强杀 / 租约过期
        │                              │
 complete_cleanup              下次 claim_cleanup 自动置回 pending
 （token 校验 +                 → 另一个 worker 用新 token、fencing+1 接续
  UPDATE ... WHERE status='running'）
        ▼
     done：held/cleaning 一次性归零，额度归还总额
```

* `running→done` 的 UPDATE 带状态条件且校验 token，重复调用、旧持有者迟到的完成都会被
  拒，因此无论接续多少次，每个任务只归还一次额度；
* 清理中的作业 `cleaning>0`，不进入调度候选；但它只占用自己那部分额度，**其他作业只要
  剩余额度放得下就能领取**，清理卡住不会冻结整个队列；
* 清理只删除 `jobs/<job_id>/ws/` 工作区，`artifacts/<job_id>/<seq>/` 产物快照始终保留，
  这正是被回收作业 `reload` 重装、跳过已确认阶段的恢复来源。

### 三条执行路径

* `fresh`：第 0 阶段全新装载；
* `reuse`：同一进程仍持有作业的有效租约，工作区已填好，直接进入下一阶段；
* `reload`：工作区曾被死锁解除收回，或原进程租约失效，按已确认产物重建工作区后接续。

租约在阶段之间**随进程迁移**（fencing 不变），在作业收尾、死锁收回或 reaper 回收时
删除。心跳会校验阶段仍处于 running 且租约未过期；过期租约无法被旧持有者续租或写入，
只能由 reaper 回收后被他人接手。

### 为什么不会活锁 / 一定能终止

死锁解除确定性地选择“当前持有额度最少、最早提交”的作业作为受害者；它被交还后
额度全部转入 `cleaning`、立即退出受害者集合，等待环被打破，其余作业得以扩容。
受害者的额度要等持久化清理任务物理完成后才回到空闲池（清理线程与调度循环并行，
失约也能被其他进程接续，不会永久丢失），清理完成后受害作业保留的已确认阶段结果
支持重新装载、从断点接续，因此每个作业都在推进，不会无限循环。
若某作业的单个阶段本身就大于总额度，则它永远无法开始（这是容量约束，而非死锁），
单元测试 `test_oversized_single_stage_never_runs` 固定了这一行为。
