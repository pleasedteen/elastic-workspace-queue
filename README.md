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
* **结果一致性**：夹具是确定性的，`reuse` 和 `reload` 两条路径从同一确认点接续时
  产出字节一致的构件，阶段结果的**全部字段**（含 `workspace_hash`）逐条相等；
  运行记录用 `fresh / reuse / reload` 三种 `path` 明确区分每条执行路径。
  大构件（48 MiB/阶段）下正文每阶段只写一份、worker 内存增量 ≤24 MiB，
  见 `tests/run_large_check.py`。
* **租约与故障接手**：只有持有当前有效租约（token + fencing 序号双重校验）的进程才能
  更新阶段进度与作业的配额归属。租约超时后，其他进程从队列里**已确认的阶段结果**接手。
* **重启续跑**：服务器无状态，全部状态在 SQLite（WAL）。重启后已完成作业及结果照常
  查询，未完作业从已确认进度继续。

## 目录结构

```
buildq/
  db.py        SQLite 表结构、Scheduler（配额调度/死锁解除/租约/确认/回收）
  fixtures.py  本地确定性构建夹具（流式生成大构件、单次原子发布、
               产物决定下一阶段需求；两条路径结果一致）
  worker.py    工作进程（领取、装载/复用/重装、心跳、确认、失约保护、
               确认后强杀测试钩子）
  server.py    无状态 HTTP 接口（自描述文档）
  cli.py       提交方命令行客户端
examples/      示例作业夹具 JSON
tests/
  run_demo.py        端到端自验证（一条命令，80 秒内，19 项断言）
  run_large_check.py 大构件专项验证（一条命令，80 秒内；3×48MiB 作业的
                     正文写入量、worker RSS 增量 ≤24MiB、确认后强杀接手、
                     同确认点 reuse/reload 全字段一致与金色字节核对，33 项断言）
  test_scheduler.py 调度器不变量单元测试
  test_fixtures.py   流式字节格式/哈希等价与视图一致性单元测试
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
3. **扩容互等**：两个大作业各自扩容需求超过空闲额度且总和超过总额度，调度器触发
   `quota_reclaimed`，一个作业 `reload` 接续、另一个 `reuse` 继续，最终都成功，
   且两条路径最终哈希完全一致、额度守恒并全额归还；
4. **故障接手**：强杀（SIGKILL）持有短租约的 victim 进程，租约过期后健康进程从已确认
   阶段结果 `reload` 接手并跑完；
5. **重启续跑**：重启队列服务器后，历史作业结果字节一致可查，新作业正常跑完。

退出码 0 表示全部 19 项断言通过。另有不启子进程的轻量不变量测试：

```bash
python3 -m unittest tests.test_scheduler -v
python3 -m unittest tests.test_fixtures -v
# 或一次跑全部单元测试：
python3 -m unittest discover -s tests -v
```

## 大构件专项验证：每阶段 48 MiB（一条命令，80 秒内）

```bash
python3 tests/run_large_check.py            # 33 项断言，实测约 27 秒
python3 tests/run_large_check.py --keep     # 保留临时目录与日志供人工检查
```

该命令在临时目录（默认建在仓库根下，成功后自动清理；可用
`BUILDQ_LARGE_TMPDIR` 改到其他盘）里自行启动服务器与真实 worker，提交
**3 个阶段、每阶段构件负载 48 MiB** 的作业，并断言：

1. **正文写入量**：worker 的 `artifact_body_written` 计量事件合计
   `3 × 50,331,648 = 150,994,944` 字节（**144.00 MiB**），每阶段恰好一条、
   每段正文恰好写一次；磁盘审计显示整个 workdir 内 48 MiB 构件只有
   **3 个不同 inode**——canonical 存储 `artifacts/<job>/<seq>/artifact.bin`
   各一份，工作区 `ws/artifacts/stage-<seq>.bin` 与 `ws/artifact.bin`
   全部是指向它们的硬链接，确认后不再快照复制、reload 也不再拷贝正文。
2. **worker 内存**：对执行作业的 worker 每 10 ms 采样 `/proc/<pid>/status`
   的 VmRSS/VmHWM，就绪空闲基线约 16.6 MiB，作业期峰值约 23.1 MiB，
   **峰值常驻增量 ≈ 6.5 MiB ≤ 24 MiB 上限**（流式生成/哈希/写盘，
   不物化 48 MiB 载荷，也不构造 `payload.hex()` 大字符串）。
3. **确认后强杀持久化**：victim worker 经测试钩子
   `BUILDQ_SELF_KILL_AFTER_CONFIRM=1` 在 seq=1 确认事务提交、构件原子发布后
   立即被 SIGKILL（returncode=-9）；救援进程随后从 seq=1 的确认构件 reload，
   按确认结果 `next_need=4` 足额领取（claim 与 `workspace_loaded` 均为 4），
   流式读取直接前一阶段文件（`prev_bytes_read=48MiB` 且 SHA 与确认结果链一致）
   并跑完 seq=2。
4. **同确认点两路径全字段一致**：对固定作业用生产夹具代码，从同一确认点分别走
   reuse 式工作区与 reload 式重建执行同一阶段，整个结果 dict（9 个字段，含
   `workspace_hash`）完全相等；流式实现的 48 MiB `output_hash` 与构件原始
   SHA-256 与改造前内存版算法的金色常量逐字节一致。运行记录中
   `fresh / reuse / reload` 三条 path 仍明确区分。

脚本末尾打印 `LARGE_CHECK_REPORT {...}` 机器可读汇总；退出码 0 当且仅当
全部断言通过且总耗时 < 80s。

## 关键设计与一致性保证

### 数据模型（SQLite，WAL 模式）

| 表 | 作用 |
| --- | --- |
| `meta` | 可配置的工作区总额度 `workspace_quota` |
| `jobs` | 作业状态、夹具、最终结果 |
| `stages` | 每阶段状态与**已确认结果**（接手与重启的恢复点） |
| `leases` | 当前租约：token、fencing 序号、过期时间、执行路径 |
| `allocations` | 每作业当前 `held`（留用即计入总额）/`loaded`（已实际装载）与归属 |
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

### 大构件：流式生成、正文只写一份与确认持久性

* **内存与构件大小解耦**：确定性载荷按旧的 SHA-256 链块格式分块生成
  （`fixtures.iter_payload_chunks`），写盘与 `output_hash` 计算都按 1 MiB 块流式进行；
  `output_hash` 的 JSON 信封改为逐块喂入 `payload` 的 hex，不再物化整个载荷和
  2 倍长 hex 字符串。字节格式与哈希值和旧实现逐字节一致（`tests/test_fixtures.py`
  的差分测试与 `run_large_check.py` 的 48 MiB 金色常量双重固定）。
* **每阶段正文只写一份**：阶段正文直接写入 canonical 路径
  `workdir/artifacts/<job_id>/<seq>/artifact.bin`——同目录临时文件 → `fsync` →
  原子 `os.replace` → fsync 目录。worker 在队列确认**之前**完成发布；确认成功后
  不再复制快照。工作区 `jobs/<job_id>/ws` 是确定性视图：统一的链条清单
  （`workspace.json` 与 `manifest.json` 同内容）加上指向各 canonical 构件的
  硬链接 `artifacts/stage-<seq>.bin` 与当前 `artifact.bin`，不产生正文副本。
* **前一阶段文件不可变**：无论 reuse 还是 reload，夹具都以只读方式流式读取
  **直接前一阶段**的 `artifacts/<job_id>/<seq-1>/artifact.bin` 并校验长度；
  当前阶段只发布自己序号的新文件（新 inode），工作区里的旧链接只被解除/重指，
  前一阶段 canonical 文件的 inode 与字节都不变。
* **确认即持久、强杀可接手**：因为构件在确认事务提交前已原子发布并 fsync，
  `complete_stage` 一旦成功，其他进程（哪怕原 worker 在确认返回后立即被
  SIGKILL）都能在 canonical 路径读到完整构件；接手方从 `stages.result_json`
  里的 `next_need` 足额申领配额，经 reload 视图（硬链接沿用已确认构件）从下一阶段继续。
* **两条路径结果字段全等**：reuse 与 reload 最终生成的工作区相对路径集合与文件字节
  完全相同，因此阶段结果的 9 个字段（含 `workspace_hash`）逐条相等；运行记录的
  `path` 字段仍严格区分 `fresh / reuse / reload`。

### 为什么不会活锁 / 一定能终止

死锁解除确定性地选择“当前持有额度最少、最早提交”的作业作为受害者；它被交还后
`held=0`，立刻退出受害者集合，等待环被打破，其余作业得以扩容。已交还的作业保留
已确认阶段结果，重新装载后从断点接续，因此每个作业都在推进，不会无限循环。
若某作业的单个阶段本身就大于总额度，则它永远无法开始（这是容量约束，而非死锁），
单元测试 `test_oversized_single_stage_never_runs` 固定了这一行为。
