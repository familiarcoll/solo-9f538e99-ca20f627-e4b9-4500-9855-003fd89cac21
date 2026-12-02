# CPU 整核调度服务（FastAPI）

为 Linux 压测机提供的 **内置 CPU 基准调度服务**：提交基准运行秒数与所需物理核数，
服务按 NUMA 节点分配**空闲物理整核**（同核的全部在线逻辑 CPU）；各逻辑 CPU 的
worker 先各自绑核自检、**全员就绪后才发出开跑许可**，全组共用**一个单调时钟采样
窗口**（长度=请求运行秒数），只计窗口内开始并完成的运算，按窗口长度聚合 ops/s。
支持作业状态 / 实际绑定 CPU / 每秒运算次数 / 失败原因查询，以及启动中取消。
用 Docker Compose 启动后直接在 `/docs` 试跑。

---

## 1. 需求逐条落实

| 需求 | 实现位置 | 验证 |
|---|---|---|
| 提交运行秒数 + 所需物理核数 | `POST /api/jobs`（`app/models.py`） | e2e 全部用例 |
| 查询状态、实际绑到的逻辑 CPU、ops/s 或失败原因 | `GET /api/jobs/{id}`（含 `benchmark` 明细与 `events` 事件链） | e2e 断言字段 |
| 一份作业只领同一 NUMA 节点的空闲整核 | `app/topology.py` `CoreAllocator.allocate` | 并发两作业 CPU/核集合不相交 |
| 同核在线逻辑 CPU 必须全在服务进程亲和掩码内，凑不齐整核拒绝派工 | `discover_topology` 资格判定 + `capacity_exists` | `taskset` 0-3 掩码实测 |
| 各逻辑 CPU 的 worker 须通过自身绑核校验并全部就绪才开跑 | `app/benchmark.py`：worker 自 `sched_setaffinity` 后回读校验并上报 ready；`app/bench_worker.py` 收齐全组 ready 才打印 `BENCH_READY_JSON`；`app/manager.py` 收到就绪后才进入开闸检查 | 事件链 `workers_ready → start_gate_opened`；单测覆盖 worker 自检失败路径 |
| 等待期间不得持续空转 | worker 等开跑令牌=阻塞管道读、等窗口起点=`nanosleep` 循环；子进程等就绪=`poll`；均内核睡眠 | 代码走查 + 单测 |
| 全组共用一个单调时钟采样窗口，长度为请求运行秒数 | GO 后子进程在 `CLOCK_MONOTONIC` 上开 `[now+lead, now+lead+duration)` 并广播给全组 | 断言 `window_seconds == duration_seconds` |
| 各 CPU 只计窗口内开始并完成的运算，收齐全组结果后按窗口长度算总 ops/s | `run_cpu_worker` 采样循环丢弃跨边界的末次运算；子进程收齐全组后 `total/window_seconds` | 断言 `total == Σ per_cpu`、`ops/s == total/window` |
| 未发出开跑许可时状态仍为 starting；此时受理取消，整组 worker 均不得采样 | `job.state` 在写 `GO` 后才置 `running`；取消在准备等待、就绪后检查点、闸门延迟循环三处均被观察；取消则进程组 SIGTERM，worker 死在阻塞等待上 | 3/3 开闸前取消竞态（after_ready）+ 慢就绪实例准备中取消；断言无 `start_gate_opened`/`sampling_window_opened`/结果 |
| 领核后在可配置准备时限内未全员就绪或准备失败 → 作业报失败并给出原因 | `BENCH_PREP_TIMEOUT_SECONDS`（默认 10s，自领核时刻计）；子进程到点报 `BENCH_PREP_ERROR_JSON` 退出，父进程另有看门狗兜底 | 8014 实例实测：failed + `准备超时…未就绪` 原因 |
| 失败或取消回收本作业全部子进程后再腾核；其他可派工作业照常启动 | `_reap_and_release`：SIGTERM→SIGKILL 进程组 → `proc.wait()` 回收 → `allocator.release` → 唤醒调度 | 事件时间戳 `child_reaped ≤ cores_released`；超时后新作业照常领核 |
| 详情列出准备耗时、采样起止、各 CPU 首次运算偏差与运算数 | `GET /api/jobs/{id}` 的 `benchmark` 块（`prep_seconds`、`window_start/end`、`per_cpu[].first_op_delay_ms/operations`）+ `workers_ready`/`sampling_window_opened` 事件 | e2e 逐字段断言 |
| 保留原接口，Docker Compose 启动，从 /docs 提交并查结果 | 路由/字段全部保留（`benchmark` 为新增可选字段）；`Dockerfile` + `docker-compose.yml`；`/docs` 资源 vendored 离线可用 | YAML/路由/原生等价运行验证（本沙箱无 Docker，见 §8） |
| 交付前核对、自测正常作业/慢就绪/准备超时/开跑前取消 | `scripts/selftest.py` 四实例、`tests/`、`evidence/`、本文件 §7 | 单测 22/22；e2e 134+113+91+112+23 全 PASS |

---

## 2. Docker Compose 启动（目标压测机）

```bash
# 在项目根目录（含 docker-compose.yml）
docker compose up --build -d

# 看日志 / 健康
docker compose logs -f cpu-scheduler
curl -s http://localhost:8000/health

# 打开交互式文档试跑
#   http://<压测机IP>:8000/docs
# 停止
docker compose down
```

- 容器内 uvicorn 监听 `0.0.0.0:8000`，compose 映射宿主机 `8000`。
- `/docs` 的 Swagger UI（JS/CSS/图标）已打包在 `app/static/swagger/`，
  **不依赖外网 CDN**；`/redoc` 仍使用 CDN（可选）。
- 服务以**单进程单事件循环**运行（作业队列与核租约都在进程内存），
  compose 已固定单个 uvicorn，请勿加 `--workers`。
- 容器默认能看到宿主机全部在线 CPU，服务进程亲和掩码即容器允许的 CPU 集合。
  若要用 cpuset 限定可调度核（例如只放行两个完整物理核 `0-3`）：

  ```bash
  docker run --rm -p 8000:8000 --cpuset-cpus=0-3 cpu-core-scheduler:1.0.0
  # 或在编排平台/ compose 等价设置 cpuset；服务会自动把跨掩码的物理核标记为不可分配
  ```

  当掩码只包含每个物理核的部分兄弟线程时，该核不可分配；
  请求核数超过任一 NUMA 节点可凑整核数时，作业会以 `failed` + 中文原因返回。

---

## 3. 从 /docs 试跑（curl 等价流程）

Swagger UI 中打开 `POST /api/jobs` → Try it out，示例体：

```json
{ "duration_seconds": 3, "physical_cores": 2, "name": "demo" }
```

也可以直接 curl（接口同时挂在 `/jobs...` 与 `/api/jobs...`）：

```bash
# 1) 提交（返回 201 + 作业 id，初始 state=queued）
curl -s -X POST http://localhost:8000/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{"duration_seconds": 2, "physical_cores": 2}'

# 2) 查询状态 / 实际绑定 CPU / ops/s / 窗口化采样明细 / 失败原因 / 完整事件链
curl -s http://localhost:8000/api/jobs/<job_id>

# 3) 取消（排队中、启动中、运行中均可；重复调用幂等返回 200）
curl -s -X POST http://localhost:8000/api/jobs/<job_id>/cancel

# 4) 查看拓扑：NUMA 节点、物理核、兄弟逻辑 CPU、掩码、各节点空闲整核
curl -s http://localhost:8000/api/topology

# 5) 列出全部作业
curl -s http://localhost:8000/api/jobs
```

一次成功作业的关键响应（本机实测，完整实录见 `evidence/demo_transcript.txt`）：

```json
{
  "id": "d311641efeed",
  "state": "succeeded",
  "duration_seconds": 2.0,
  "physical_cores": 2,
  "numa_node": 0,
  "bound_cpus": [0, 1, 2, 3],
  "pid": 755,
  "ops_per_second": 23913.0,
  "total_operations": 47826,
  "elapsed_seconds": 2.0,
  "benchmark": {
    "benchmark": "cpu-mixed-xorshift-fp-v2-windowed",
    "prep_seconds": 0.006778,
    "prep_timeout_seconds": 10.0,
    "window_seconds": 2.0,
    "window_start_monotonic": 1541058.077133,
    "window_end_monotonic": 1541060.077133,
    "window_start_at": "2026-12-02T06:59:04.984+00:00",
    "window_end_at": "2026-12-02T06:59:06.984+00:00",
    "per_cpu": [
      {"cpu": 0, "operations": 11991, "first_op_delay_ms": 0.181, "bound_cpus": [0]},
      {"cpu": 1, "operations": 11761, "first_op_delay_ms": 0.181, "bound_cpus": [1]},
      {"cpu": 2, "operations": 11910, "first_op_delay_ms": 0.335, "bound_cpus": [2]},
      {"cpu": 3, "operations": 12164, "first_op_delay_ms": 0.33,  "bound_cpus": [3]}
    ]
  },
  "failure_reason": null
}
```

- `benchmark.prep_seconds`：准备耗时（fork 全部 worker + 各自绑核校验 + 全员就绪）。
- `benchmark.window_*`：全组共享采样窗口的起止（单调时钟秒 + UTC 墙钟），
  长度恰为请求的运行秒数。
- `benchmark.per_cpu[]`：各逻辑 CPU 的窗口内运算数、**首次运算相对窗口起点的
  偏差**（毫秒）、就绪时自检回读的掩码。

开跑前取消的事件链（250 ms 闸门延迟实例，3/3 复现）：

```
accepted → cores_allocated → child_spawning → child_spawned → affinity_bound
→ workers_ready → cancel_requested → cancel_before_gate
→ child_reaped(returncode=-15) → cores_released → terminal(cancelled)
```

请求字段兼容别名：`duration` / `seconds` / `run_seconds`（= `duration_seconds`），
`cores` / `core_count` / `num_cores`（= `physical_cores`），`label`（= `name`）。
非法参数返回 FastAPI 标准 `422`。

---

## 4. 调度与生命周期语义

### 4.1 拓扑与整核资格（`app/topology.py`）

- 从 `/sys/devices/system/cpu/online`、`cpuN/topology/thread_siblings_list`、
  `physical_package_id`、`core_id` 与 `/sys/devices/system/node/nodeN/cpulist`
  发现 **NUMA 节点 → 物理核 → 在线逻辑 CPU**。
- 读取服务进程自身掩码 `os.sched_getaffinity(0)` 作为允许集合。
- 一个物理核**可分配**当且仅当它的全部兄弟逻辑 CPU 都在线且都在掩码内；
  否则进入 `ineligible_cores` 并附原因。
- 分配单位是整核租约 `CoreLease`：`bound_cpus` 为所分配各核兄弟线程的并集。

### 4.2 分配策略（`CoreAllocator` + `JobManager._schedule_pending`）

- 作业只在**一个 NUMA 节点**内取核；在当前空闲整核数 ≥ 请求数的节点中，
  按 `(空闲核数最少, 节点号最小)` 做 best-fit，核按 `(numa, package, core_id)`
  确定性排序取前 N 个。
- 调度循环由「提交 / 终态释放 / 取消」事件与 0.25 s 兜底 tick 唤醒；
  每次扫描按提交顺序遍历队列，**所有当前能容纳的作业都会派发**，
  队头作业核不够时留在队列，不阻塞后面更小的作业。
- 区分两种“不够”：
  - 请求数 > 任一节点的**可分配容量** → 作业直接 `failed`，
    `failure_reason` 给出各节点可凑整核数（拒绝派工）；
  - 容量够但**当前空闲**不够（其他作业占用）→ 保持 `queued`，等释放唤醒。

### 4.3 就绪闸门、共享采样窗口与开跑许可（`app/manager.py` + `app/bench_worker.py` + `app/benchmark.py`）

每个作业对应一个基准子进程（独立进程组 `start_new_session=True`）：

1. 服务以 `python -m app.bench_worker --duration D --cpus a,b,...
   --prep-deadline T --lead-ms L` 拉起子进程（`T` 为领核时刻 +
   `BENCH_PREP_TIMEOUT_SECONDS` 的单调时钟绝对时限），
   stdin/stdout/stderr 均为管道，cwd 为项目根（容器内 `/app`）。
2. 服务对子进程 `sched_setaffinity(pid, 绑定CPU集合)` 并回读校验必须完全相等；
   子进程启动后也自检自身掩码。
3. 子进程**在开跑许可之前**为每个逻辑 CPU fork 一个 worker：
   每个 worker 自行 `sched_setaffinity(0, {cpu})` 并回读校验恰为 `{cpu}`，
   上报 `ready`；随后**阻塞在管道读上等待开跑令牌（内核睡眠，不空转）**。
   worker 会关闭 fork 时继承的其他 worker 的管道 fd，保证 EOF/回收语义确定。
4. 子进程在准备时限内收齐全组 ready（`poll` 等待，不空转）：
   - **全员就绪** → 打印 `BENCH_READY_JSON`（含准备耗时与逐 CPU 就绪偏移），
     然后阻塞在 stdin 闸门上；
   - **超时或有 worker 绑核失败** → 打印 `BENCH_PREP_ERROR_JSON`（含未就绪
     CPU 清单），回收全部 worker 并以退出码 5 退出；服务据此将作业置
     `failed` 并给出中文原因。父进程侧另有看门狗（时限 +
     `BENCH_PREP_WATCHDOG_SLACK_SECONDS`）兜底子进程卡死的情况。
5. 服务收到就绪通知后记录 `workers_ready` 事件（**作业仍是 starting**），
   在开闸前再次检查取消标志（并支持 `JOB_STARTUP_GATE_DELAY_MS`
   制造宽窗口用于确定性竞态自测）；未取消才写入 `GO\n`。
6. 子进程收到 `GO` 后在 `CLOCK_MONOTONIC` 上开启**全组共享采样窗口**
   `[now+lead, now+lead+duration)`（`lead` 默认 50 ms，让各 worker 收到令牌
   后睡到窗口起点），打印 `BENCH_WINDOW_JSON` 并把窗口广播给全组。
7. 各 worker 睡到窗口起点后开始运算，**只计在窗口内开始并完成的运算**
   （跨窗口终点的末次运算丢弃不计），记录首次运算相对窗口起点的偏差；
   子进程收齐全组结果后按**窗口长度**计算总 ops/s，打印
   `BENCH_RESULT_JSON` 并退出。

### 4.4 取消与回收顺序

- `POST /jobs/{id}/cancel` 只设置 `cancel_requested` 与 `asyncio.Event`
  （排队中作业立即置 `cancelled` 并移出队列，因为它没有任何租约/子进程）。
- `starting` 阶段：准备等待、就绪后检查点、闸门延迟循环三处都会观察到取消
  → 不写 `GO`；此时 worker 全部阻塞在令牌等待上，**整组不采样**。
- `running` 阶段：`asyncio.wait` 同时等待 `proc.wait()` 与取消事件；
  取消先到则进入终止路径。
- 无论哪条路径，`_run_job` 的 `finally` 统一执行
  `_reap_and_release`：必要时对**整个进程组**发 SIGTERM（fork 出的全部
  per-CPU worker 同组），等待 `proc.wait()`（宽限
  `JOB_CANCEL_GRACE_SECONDS`，默认 5 s），超时升级 SIGKILL；
  **确认直接子进程退出并被回收后**，才把租约整核归还分配器并追加
  `cores_released`，随后把取消路径的作业终态 settle 为 `cancelled`
  （成功/失败路径在 `_execute_job` 内已置终态）。
- 归还后 `wake.set()` 立即触发下一轮调度，其他有足够空核的作业照常启动。
- 自测还会 `pgrep -f app.bench_worker` 确认无残留进程。

### 4.5 状态机

```
queued ──调度命中──▶ starting ──全员就绪+GO──▶ running ──正常结束──▶ succeeded
  │                   │  │                     │
  │取消(无租约)        │  │取消(不开闸)          │取消
  ▼                   ▼  ▼                     ▼
cancelled      failed(准备超时/   cancelled
               准备失败/绑核失败)
```

终态：`succeeded` / `failed` / `cancelled`。`GET` 详情始终返回
带毫秒时间戳的 `events` 事件链，便于审计每一步（含 `workers_ready`、
`sampling_window_opened`、`child_reaped`、`cores_released` 的先后）。

---

## 5. HTTP API 概览

| 方法与路径（`/api` 前缀可省） | 说明 |
|---|---|
| `GET /` | 极简中文落地页（链接 /docs、拓扑、curl 示例） |
| `GET /docs` | Swagger UI（本地 vendored 资源，离线可用） |
| `GET /openapi.json` | OpenAPI 3 规范 |
| `GET /health` | 健康检查 + 活跃/排队作业数 + 可分配整核总数 |
| `GET /topology`、`/api/topology` | 拓扑、服务掩码、各节点整核/空闲数、不可分配核及原因 |
| `POST /jobs`、`POST /api/jobs` | 提交作业，body：`duration_seconds`、`physical_cores`（+ 可选 `name`） |
| `GET /jobs`、`GET /api/jobs` | 作业列表（最新在前，摘要不含事件） |
| `GET /jobs/{id}`、`/api/jobs/{id}` | 作业详情（含 `benchmark` 明细、`events`、绑定 CPU、ops/s、原因）；未知 id → 404 |
| `POST /jobs/{id}/cancel`、`POST /api/jobs/{id}/cancel` | 取消，返回 `{cancel_accepted, message, job}`；未知 id → 404 |

作业对象关键字段：`state`、`cancel_requested`、`numa_node`、
`allocated_cores[]`（含每个核的 `logical_cpus`）、`bound_cpus[]`、`pid`、
`ops_per_second`、`total_operations`、`elapsed_seconds`、
`benchmark`（窗口化采样明细：准备耗时、采样起止、逐 CPU 首次运算偏差与
运算数）、`failure_reason`、`created_at/started_at/finished_at`、`events[]`。

---

## 6. 内置基准与 ops/s 定义

- 负载 `cpu-mixed-xorshift-fp-v2-windowed`（`app/benchmark.py`）：
  一个 **operation（op）** = 一轮固定混合运算（128 次 64 位 xorshift 混合
  步进 + 由 `sqrt` 派生值参与的浮点累加，结果进入 checksum 防止被优化）。
- 作业申请 N 个物理整核 → 绑定集合含 `2N` 个逻辑 CPU（本机 SMT=2）；
  子进程为**每个逻辑 CPU** fork 一个 worker，各自绑核自检、全员就绪后，
  全组在**同一个单调时钟采样窗口**内运算，窗口长度 = 请求的运行秒数。
- 每个 CPU 只计**窗口内开始并完成**的 op（跨窗口终点的末次运算丢弃）；
  `total_operations` = 所有逻辑 CPU 的窗口内 op 数之和；
  `ops_per_second = total_operations / 窗口长度`。
  准备（fork/绑核/就绪等待）与收尾（结果回收/进程回收）耗时**不进入**
  吞吐分母；`elapsed_seconds` 即窗口长度。
- 该指标是**同机相对吞吐**，随 CPU 型号、频率、SMT、cgroup CPU 配额/节流
  变化；不代表 SPEC 等标准分数。并发分核的意义是保证两份作业不会落在
  同一物理核的不同线程上互相干扰。

可调环境变量（`app/config.py`，均有默认值）：

| 变量 | 默认 | 含义 |
|---|---|---|
| `BENCH_MIN_DURATION_SECONDS` / `BENCH_MAX_DURATION_SECONDS` | 0.25 / 3600 | 时长校验范围 |
| `BENCH_MIN_PHYSICAL_CORES` / `BENCH_MAX_PHYSICAL_CORES` | 1 / 256 | 核数校验范围 |
| `JOB_MAX_RECORDS` | 1000 | 内存作业记录上限（超限提交 → 429） |
| `BENCH_PREP_TIMEOUT_SECONDS` | 10 | **准备时限**：领核后各 worker 须在此秒内全员绑核就绪，否则作业 failed（准备超时） |
| `BENCH_WINDOW_LEAD_MS` | 50 | 开跑许可到采样窗口起点的提前量（等全组收到令牌并睡到起点） |
| `BENCH_PREP_WATCHDOG_SLACK_SECONDS` | 15 | 父进程侧准备看门狗的额外宽限（子进程通常会先自报超时） |
| `BENCH_RUN_WATCHDOG_EXTRA_SECONDS` | 30 | 运行阶段看门狗宽限（窗口+提前量之外，判定子进程卡死） |
| `JOB_STARTUP_GATE_DELAY_MS` | 0 | 全员就绪后、开闸前的延迟（自测竞态用；生产保持 0） |
| `JOB_CANCEL_GRACE_SECONDS` | 5 | SIGTERM 后等待回收的宽限，超时 SIGKILL |
| `BENCH_WORKER_FAKE_READY_DELAY_MS` | 0 | **自测钩子**：每个 worker 就绪前人为睡眠这么久（模拟慢就绪/触发准备超时；生产保持 0） |

---

## 7. 自测与实测结果（交付前核对）

测试机（本工作沙箱）：AMD Ryzen 5 4600U（6 物理核 / 12 逻辑 CPU，
兄弟对 `[0,1]…[10,11]`），单 NUMA node0（`0-11`），
Linux 7.0.0-31-generic，Python 3.11.2，依赖锁定
（fastapi 0.115.6 / uvicorn 0.34.0 / pydantic 2.10.4）。
沙箱 cgroup `cpu.max = 200000/100000`（**整机配额约 2 个 CPU**），
因此下列 ops/s 被节流，绝对值不代表裸机/Docker 无配额时的水平；
断言只要求 `ops_per_second > 0` 与调度/窗口语义正确性。

### 7.1 自动化测试

```bash
# 单元 / 协议 / 调度规则测试（22 个：拓扑与分配器、worker 进程内协议、
# 子进程窗口化协议、准备超时、开跑前/准备中/运行中取消等）
.venv/bin/python -m unittest discover -s tests -v

# 端到端自测（stdlib urllib，对任意已运行的服务）
.venv/bin/python scripts/selftest.py --base-url http://127.0.0.1:8000 \
    --cancel-iterations 3 --report evidence/selftest_windowed_port8000.json

# 一键原生验证（建 venv、装依赖、单测 + 8010/8013/8014 三实例 e2e）
bash scripts/run_native_selftest.sh
```

原始输出与 JSON 报告在 `evidence/`：

- `selftest_windowed_gate250_port8000.log` / `selftest_windowed_port8000.json`
  —— 250 ms 闸门延迟、3 轮取消：**134 项检查全部 PASS，耗时 11.2 s**。
- `selftest_default-timing_port8011.log` / `.json` —— 全默认生产配置：
  **113/113 PASS**（2 轮取消均落在运行阶段，正确终止回收）。
- `selftest_mask-cpus0-3_port8012.log` / `.json` —— `taskset -c 0-3` 掩码：
  **91/91 PASS**（仅 2 个整核可分配，其余 4 核列入 ineligible）。
- `selftest_slow-ready_port8013.log` / `.json` —— 注入 400 ms 慢就绪：
  **112/112 PASS**（含慢就绪可见性与准备中取消）。
- `selftest_prep-timeout_port8014.log` / `.json` —— 注入 5 s 慢就绪 +
  1 s 准备时限：**23/23 PASS**（准备超时场景）。
- `demo_transcript.txt` —— README 风格 curl/API 演示实录。

### 7.2 窗口化采样实测（8000 端口，并发两作业各 3 物理核、2 s 窗口）

| 作业 | 绑定逻辑 CPU | 窗口长度 | ops/s | total ops | 首次运算偏差 |
|---|---|---|---|---|---|
| A `e63d7c21a4e5` | `[6..11]` | 2.0 s（恰为请求值） | 11852.0 | 23704 | 0.132–0.174 ms |
| B `bdda9b01c095` | `[0..5]` | 2.0 s（恰为请求值） | 11809.5 | 23619 | 0.204–0.363 ms |

- 两作业逻辑 CPU 集合、物理核集合**完全不相交**；
  `total == Σ per_cpu.operations`、`ops/s == total / 窗口长度` 逐项断言通过；
  各 CPU 首次运算偏差均在亚毫秒级（worker 等待期间纯内核睡眠，无空转）。

### 7.3 排队 / 释放 / 复用实测

- Q1 申请 6 核（占满 node0）跑 1.5 s：`bound_cpus=[0..11]`，ops/s 24918.667；
  Q2 申请 1 核在 Q1 运行期间提交，采样确认进入 `queued`；
  事件时间戳 `child_reaped → cores_released`，且 Q2 的 `cores_allocated`
  不早于 Q1 的 `cores_released`；Q2 随后在 `[0,1]` 上 succeeded，
  ops/s 21976.0；全部结束后拓扑空闲整核恢复为 6。

### 7.4 慢就绪实测（8013 实例，每 worker 注入 400 ms 就绪延迟）

- 作业照常 succeeded：`benchmark.prep_seconds=0.403553`，
  `workers_ready` 事件逐 CPU 就绪偏移 `[0.402125, 0.403349]` s，
  与注入延迟吻合；采样窗口仍恰为 1.0 s，ops/s 23042.0。
- **准备中取消**：子进程已起、worker 未就绪时受理取消 → 终态
  `cancelled`，事件链 `… affinity_bound → cancel_requested →
  cancel_before_gate → child_reaped → cores_released → terminal`，
  无 `workers_ready`/`start_gate_opened`/`sampling_window_opened`，
  无运算结果 —— 整组未采样。

### 7.5 准备超时实测（8014 实例，注入 5 s 就绪延迟 > 1 s 准备时限）

- 两个作业先后提交，均：领核 → 子进程启动 → **准备超时** → 终态
  `failed`，原因 `基准准备失败：准备超时：…的时限到期，逻辑CPU [0, 1]
  的 worker 未就绪（已就绪 []）`；未开闸、未开窗、未采样。
- 事件时间戳 `child_reaped ≤ cores_released`（先回收全部子进程再腾核）；
  第二个作业在第一个释放核之后**照常派工**（再次领核进入 starting），
  因同样的注入故障再次超时失败 —— 证明调度器在作业失败后继续工作。
- 两轮后空闲整核恢复为 6，`pgrep` 无残留 `app.bench_worker` 进程。

### 7.6 开跑前取消竞态实测（8000 实例，250 ms 闸门延迟）

- **3/3 轮**在 `workers_ready` 之后、`start_gate_opened` 之前受理取消
  （事件详情 `phase=after_ready`）：作业终态 `cancelled`、无窗口、无结果；
  取消后空闲整核立即恢复 6，每轮探针 1 核作业均 succeeded
  （ops/s 22953 / 23816 / 23133，绑定 `[0,1]`）；`pgrep` 无残留 worker。
- 默认（无注入延迟）配置下 2 轮取消均落在运行阶段
  （`cancel_during_run`），同样正确终止、回收、释放并 settle。

### 7.7 /docs 与容器配置核对

- `GET /docs` → 200，HTML 引用 `/static/swagger/swagger-ui-bundle.js`
  与 `/static/swagger/swagger-ui.css`（无 CDN 引用）；两个静态资源
  分别 200、1,466,324 B / 154,985 B（e2e 自动断言）。
- `docker-compose.yml` 通过 YAML 解析，服务含 build（`.` / `Dockerfile`）、
  `8000:8000`、`init: true`、healthcheck、`stop_grace_period: 20s`，
  并透出 `BENCH_PREP_TIMEOUT_SECONDS` / `BENCH_WINDOW_LEAD_MS`；
  `Dockerfile` 基于 `python:3.11-slim-bookworm`，先装依赖再拷 `app/`
  （含 vendored 静态资源），CMD 与本机验证所用 uvicorn 命令一致。

---

## 8. 未完成项 / 限制

1. **本构建沙箱没有 Docker / Compose / 容器 socket，也无 sudo**
   （`command -v docker docker-compose podman …` 均无），
   因此**未能在本机实际执行 `docker compose up --build`**。
   已用同一 Python 3.11、锁定依赖、同一条 uvicorn 启动命令做完整原生验证
   （全部 e2e + 单测通过），并逐项核对了 Dockerfile/compose 配置。
   在装有 Docker Compose 的压测机上按 §2 执行即可；
   若该机构建时无公网，需为 pip 配置内网镜像或预置基础镜像/依赖缓存
   （运行期仅依赖 fastapi、uvicorn、pydantic 三个包）。
2. 作业与事件仅存内存，服务重启后历史清空（定位为压测调度器；
   如需持久化可加 SQLite/落盘）。
3. 单进程调度，不支持多 uvicorn worker / 多副本共享队列；
   compose 已固定单实例。
4. 调度策略为单服务内 best-fit；多 NUMA 机器上未做更复杂的
   跨节点负载均衡或节点偏好（提交接口不选 NUMA，由调度器决定）；
   实测机本身只有 1 个 NUMA 节点，多 NUMA 逻辑由合成 sysfs 单测覆盖。
5. 未加鉴权与 TLS，面向内网压测机；如需跨网段暴露应前置反代/网关。
6. `/redoc` 仍引用 CDN（`/docs` 已完全本地化）；如需要可按同样方式 vendor
   redoc 资源。
7. ops/s 是内置混合基准的相对指标，且本次实测受沙箱 2 核 cgroup 配额节流，
   报告中的绝对值不能外推为压测机裸跑成绩。
8. worker 等待窗口起点使用 `nanosleep`（不空转），唤醒误差计入
   `first_op_delay_ms` 并如实上报；在重载/节流机器上偏差会增大，
   如需更小偏差可改用 `timerfd`/忙等混合策略（需权衡“不空转”约束）。

---

## 9. 目录结构

```
/workspace
├── Dockerfile                 # python:3.11-slim + 锁定依赖 + app 包
├── docker-compose.yml          # 一键启动（端口 8000、healthcheck、init、准备时限配置）
├── requirements.txt           # fastapi / uvicorn[standard] / pydantic 锁定版本
├── .dockerignore
├── .gitignore
├── README.md                  # 本文件（含交付报告）
├── app/
│   ├── __init__.py
│   ├── main.py                # FastAPI 路由、lifespan、本地 /docs、静态资源
│   ├── config.py              # 环境变量配置（含准备时限/窗口提前量/看门狗）
│   ├── models.py              # Pydantic 请求/响应模型（含 benchmark 明细）
│   ├── topology.py            # sysfs 拓扑发现、整核资格、CoreAllocator/Lease
│   ├── manager.py             # 作业状态机、调度扫描、就绪闸门、开跑许可、取消/回收/腾核
│   ├── benchmark.py           # 内置混合 CPU workload（绑核自检 + 窗口化采样 worker）
│   ├── bench_worker.py        # 基准子进程入口（就绪闸门 + GO 闸门 + 共享窗口 + 聚合）
│   └── static/swagger/        # vendored Swagger UI 5.20.1（离线 /docs）
├── scripts/
│   ├── selftest.py            # stdlib 端到端自测（分核/排队/拒绝/取消竞态/慢就绪/准备超时）
│   └── run_native_selftest.sh # 无 Docker 时的一键原生验证（单测 + 三实例 e2e）
├── tests/
│   ├── fake_sysfs.py          # 合成 sysfs 树构造器
│   ├── test_topology.py       # 解析/资格/多 NUMA/分配器单测
│   ├── test_bench_worker.py   # worker 协议与窗口化采样单测（进程内 + 子进程）
│   └── test_scheduler_rules.py# 队列取消、超额拒绝、准备超时、开跑前/准备中/运行中取消
└── evidence/                   # 实测日志、JSON 报告、API 演示实录
```

## 10. 原生开发运行（无 Docker 时）

```bash
python3 -m venv .venv          # 若系统缺 ensurepip，可 python3 -m venv --without-pip .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
# 打开 http://127.0.0.1:8000/docs
```
