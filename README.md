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
* **结果一致性**：夹具是确定性的，`reuse` 和 `reload` 两条路径产出字节一致的最终结果；
  运行记录用 `fresh / reuse / reload` 三种 `path` 明确区分每条执行路径。
* **租约与故障接手**：只有持有当前有效租约（token + fencing 序号双重校验）的进程才能
  更新阶段进度与作业的配额归属。租约超时后，其他进程从队列里**已确认的阶段结果**接手。
* **重启续跑**：服务器无状态，全部状态在 SQLite（WAL）。重启后已完成作业及结果照常
  查询，未完作业从已确认进度继续。

## 目录结构

```
buildq/
  db.py        SQLite 表结构、Scheduler（配额调度/死锁解除/租约/确认/回收）
  fixtures.py  本地确定性构建夹具（产物决定下一阶段需求；两条路径结果一致）
  worker.py    工作进程（领取、装载/复用/重装、心跳、确认、失约保护）
  server.py    无状态 HTTP 接口（自描述文档）
  cli.py       提交方命令行客户端
examples/      示例作业夹具 JSON
tests/
  run_demo.py      端到端自验证（一条命令，80 秒内）
  test_scheduler.py 调度器不变量单元测试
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

它会在临时目录里**自行启动** 1 个队列服务器和多个工作进程，自动完成并断言（约 16 秒）：

1. **并行**：配额够用时，3 个作业的小阶段分布在 3 个进程上同时执行（串行约 12s，实测约 5s）；
2. **复用**：同一进程沿用上一阶段工作区进入下一阶段，记录出现 `reuse`；
3. **扩容互等**：两个大作业各自扩容缺口都超过空闲额度且总和超过总额度，调度器触发
   `quota_reclaimed`，一个作业 `reload` 接续、另一个 `reuse` 继续，最终都成功，
   且两条路径最终哈希完全一致、额度守恒并全额归还；
4. **故障接手（两个断点）**：用 SIGKILL（无优雅清理）强杀持有短租约的进程——
   * **确认前被杀**：未确认阶段从最近确认点重跑（victim 的 `reuse` 尝试作废，
     接手方 `reload`），已确认阶段绝不重跑；期间空闲配额足够的旁作业照常被领取；
   * **确认后被杀**：已成功阶段原样保留，接手方 `reload` **实际装载已确认产物**、
     按产物给出的 `next_need` 领取下一阶段额度；旧进程的迟到写入在数据库
     （token/fencing）与产物文件（fencing 纪元）两层都被拦截，已确认产物字节不变；
5. **两路径一致性**：同一作业（固定 job_id）从同一确认点分别走纯 `reuse` 与
   `reload`，完整阶段结果（含 `workspace_hash`）与最终负载逐字节一致，运行事件
   明确区分 `fresh / reuse / reload`；
6. **重启续跑**：重启队列服务器后，原查询入口仍能查到全部历史作业（含两个断点
   作业）及字节一致的结果，新作业正常跑完。

退出码 0 表示全部 39 项断言通过。另有不启子进程的轻量不变量测试：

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
| `allocations` | 每作业当前 `held`（留用即计入总额）/`loaded`（已实际装载）、归属与单调 `lease_epoch` |
| `events` | 全量运行记录，`path` 区分 fresh/reuse/reload |

所有写操作走 `BEGIN IMMEDIATE` 短事务 + 进程内锁，配合 SQLite 写锁保证调度决策原子；
读连接另开，配合 `busy_timeout` 重试。

### 三条执行路径

* `fresh`：第 0 阶段全新装载；
* `reuse`：同一进程仍持有作业的有效租约，工作区已填好，直接进入下一阶段；
* `reload`：工作区曾被死锁解除收回，或原进程租约失效，按已确认产物重建工作区后接续。

租约在阶段之间**随进程迁移**（fencing 不变），在作业收尾、死锁收回或 reaper 回收时
删除。心跳会校验阶段仍处于 running 且租约未过期；过期租约无法被旧持有者续租或写入，
只能由 reaper 回收后被他人接手。

### 产物先于确认落盘 + fencing 防迟到写入

* 工作进程在**数据库确认之前**就把构件以“临时文件 + 原子改名”发布到持久
  `artifacts/<job>/<seq>/` 目录，因此“确认成功后立即被 SIGKILL”也不会让接手方读不到
  已确认产物；未确认阶段的预置产物与该阶段重跑互不冲突（确定性内容覆盖）。
* 每个产物目录带一个 `fencing` 纪元标记。fencing 取自 `allocations.lease_epoch`，
  它在每次接管时 **+1 且租约行被删除也不回退**；发布前先做只读租约校验，再比较纪元：
  更小纪元的迟到写入直接拒绝并记录 `artifact_write_rejected`，同纪元允许幂等重发。
  于是失约旧进程恢复后的迟到写入，在数据库（token/fencing 拒绝 `complete_stage`）
  与文件系统（fencing 拒绝覆盖产物）两层都无法改动已确认产物或接手方的输入。
* reload 重建工作区时，任一前置已确认阶段的产物缺失都会直接报错，而不是静默跳过——
  保证“接手方实际装载已确认产物”不打折扣。两条路径在阶段运行前的工作区文件树逐字节
  一致，因此 `workspace_hash` 与全部最终结果在 reuse / reload 下完全相同。

### 为什么不会活锁 / 一定能终止

死锁解除确定性地选择受害者：先看当前持有额度，再**优先挑不属于当前发起 worker 的作业**
（让发起者自己的作业保留额度、扩容后能走 reuse），最后按最早提交兜底；它被交还后
`held=0`，立刻退出受害者集合，等待环被打破，其余作业得以扩容。已交还的作业保留
已确认阶段结果，重新装载后从断点接续，因此每个作业都在推进，不会无限循环。
单个等待者不构成互等（只有一个作业等额度时回收它自己毫无意义），不会触发解除。
若某作业的单个阶段本身就大于总额度，则它永远无法开始（这是容量约束，而非死锁），
单元测试 `test_oversized_single_stage_never_runs` 固定了这一行为。
