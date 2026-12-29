# ChatRun 实验记录

这里记录可用仓库内测试核对的工程问题。除单独标注的真实模型观察外，实验使用本地容器、模拟模型和合成数据。
观察重点是写入量、并发边界、恢复结果和查询计划。外部模型限流、跨机器延迟和生产容量需要另测。

## 运行条件

按[本地运行指南](SETUP.md) 安装依赖后激活虚拟环境，在仓库根目录运行。
测试使用 Docker 创建隔离环境，无需启动业务服务，也无需填写真实模型密钥。
如已设置 `TEST_DATABASE_URL`，请先确认它只指向可供测试的独立本地数据库。

```sh
docker pull postgres:17-alpine
docker pull redis:7.4-alpine
```

SQL 归因和独立进程测试需要显式开启。按当前终端选择一组命令。

Windows PowerShell

```powershell
$env:P04_REDIS_ACCEPTANCE = "1"
$env:P32_PROCESS_ACCEPTANCE = "1"
```

Linux / macOS

```sh
export P04_REDIS_ACCEPTANCE=1
export P32_PROCESS_ACCEPTANCE=1
```

## 1. 文本拆得更细，PostgreSQL 会多写多少次？

```sh
python -m pytest -q -s backend/tests/r05_sql_audit.py
```

[归因脚本](backend/tests/r05_sql_audit.py) 通过 SQLAlchemy 事件统计应用发给数据库驱动的语句。
每组 10 个新会话，依次提交，每个 Run 有两个 SSE 读者。等两个读者结束后再提交下一条。
每条回答只有一次模型调用，不使用工具。下表摘取一次本地运行的三个组，数字均为整组总量。

| 组 | 每条回答字符数 | Redis 正文批次 | 提交、领取与执行 SQL | SSE SQL | 后台 SQL | SQL 合计 | 其中写 SQL |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| default | 240 | 40 | 1,070 | 456 | 96 | 1,622 | 210 |
| long | 1,600 | 210 | 1,070 | 458 | 246 | 1,774 | 210 |
| long-fine | 1,600 | 400 | 1,070 | 463 | 250 | 1,783 | 210 |

对比最后两行。相同长度的回答从 210 批拆到 400 批，写入次数不变。
长回答让后台扫描运行更久，SSE 校准次数也可能变化。总 SQL 包含这些读操作，不能用它推算每个文本片段的写入成本。

复测时查看 `AUDIT` 的活动窗口，单独打印的空闲窗口不参与求和。
写 SQL 已计入合计。计数不含建库、建会话、事务协议往返和数据库内部执行。

## 2. Worker 能同时执行多少条 Run，停机后谁接管？

```sh
python -m pytest -q -s backend/tests/test_worker_slots.py
python -m pytest -q -s backend/tests/test_worker_processes.py::test_live_replacement_takes_over_both_slots_while_accepting_other_chats
```

[槽位测试](backend/tests/test_worker_slots.py) 预先放入 12 个独立会话，每次模型调用异步等待 350 毫秒。
观察 `BENCH` 行的 `slots` 和 `peak`。本地分别配置 1、2、4 槽，实际进入模型的并发峰值分别是 1、2、4。
计时覆盖 PostgreSQL 领取和结果提交，宿主机负载会影响吞吐。

### 吞吐和排队时间

以下两次实测使用 ChatRun 公开版 `39a5a38` 对应的开发版本，Windows、Python 3.12、
Docker PostgreSQL 17，数据库目录挂在 tmpfs。每次测试轮换 1、2、4 槽的出场次序，
每档跑 3 批，每批预先放入 12 个独立会话。两次共 216 条 Run，全部成功。
模拟模型每次至少等待 350 ms，不调用工具、Redis 或外部模型。测试期间本机还有依赖安装等活动。

| 槽位 | 首测吞吐 Run/s | 复测吞吐 Run/s | 首测完成 P95 | 复测完成 P95 | 复测排队中位数 | 复测终态提交中位数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1.425 | 1.328 | 8.421 s | 9.037 s | 4.452 s | 62 ms |
| 2 | 2.258 | 2.115 | 5.675 s | 5.752 s | 2.590 s | 80 ms |
| 4 | 2.708 | 2.563 | 4.814 s | 4.682 s | 1.835 s | 114 ms |

四槽吞吐分别是单槽的 1.90 和 1.93 倍。更多请求能同时等待模型，排队缩短。
复测中，扣除排队、模拟等待和终态提交后，其余耗时的中位数从 283 ms 升至 836 ms。
这部分包含 Step 处理、数据库往返和协程调度，现有计时无法单独归因。

以每批启动 Worker 前为共同起点，领取返回时结束排队，成功写入方法返回时结束计时。
终态提交包含状态核对及 SQL。吞吐取 3 批各自的 12 除以整批耗时，再取中位数。
P95 取同档 36 条完成时间排序后的第 35 条，包含等待前序任务的时间。
本实验测量积压任务的处理能力，不能用于估算在线请求的首字延迟或生产容量。

用下列命令复测。每次运行会覆盖 `.tmp/worker-benchmark.json`，其中包含全部分段样本。

```powershell
$env:PYTHON_DOTENV_DISABLED = "1"
$env:CHATRUN_WORKER_BENCH = "1"
Remove-Item Env:TEST_DATABASE_URL -ErrorAction SilentlyContinue
python -m pytest -q -s backend/tests/test_worker_benchmark.py
```

### 进程交接

[交接测试](backend/tests/test_worker_processes.py) 先让旧进程占满两个槽，再启动替代进程并通知旧进程退出。
两条请求均未登记首发。替代进程在原租约自然到期前重新发起两条请求，同时接受另一个会话。
本地三条 Run 最终均成功。日志中的 `HANDOFF` 计到上游再次收到两条请求，早于最终回复完成。

## 3. 已经结束的任务很多时，领取和接管用什么索引？

```sh
python -m pytest -q -s backend/tests/test_run_queue_indexes.py
```

[索引测试](backend/tests/test_run_queue_indexes.py) 在 512 个会话中写入 8,192 条 Run，
验证迁移升降级，再用 `VACUUM ANALYZE` 更新统计信息并检查 `EXPLAIN (ANALYZE, BUFFERS)`。

| 查询 | PostgreSQL 17 本地计划中的关键项 |
| --- | --- |
| 各会话的排队队首 | `runs_queued_conversation_idx`，按会话 ID 定位 |
| 过期租约候选 | `runs_running_lease_idx`，索引条件为 `lease_until <= statement_timestamp()` |

选出各会话队首后还要跨会话比较。数据分布、统计信息和数据库版本都可能改变执行计划。

## 4. 压缩历史付出了什么代价？

```sh
python -m pytest -q -s "backend/tests/test_context_strategies.py::test_p2_strategy_experiment[offline]"
```

[离线实验](backend/tests/test_context_strategies.py) 用同一份合成 PDF 测试事实追问和指定页回读。
它把窗口设为 6,800，对比完整历史、裁剪和滚动摘要。两种问题下，滚动组各多调用一次摘要模型。
模拟模型的答案由脚本控制，这组实验只能验证请求组织和调用次数。

一次早期真实模型实验使用 8,000 窗口和 6,400 的压缩水位。
同一事实追问中，裁剪组共用 1,590 tokens。滚动组的业务调用用掉 1,558 tokens，摘要另用 1,076，
合计 2,634。两组都答对了关键数字和页码，滚动组却多花了 1,044 tokens。

这条历史样本说明把摘要调用算进总成本很重要。字节估算与供应商分词可能相差很大。
当时的窗口、模型和适配器与当前离线测试不同，无法用上面的命令重现供应商用量。

## 5. 报告已经写入，进程突然退出会怎样？

用独立的 API 和两个 Worker 进程，在对象存储确认写入、数据库尚未保存工具回执时强制结束 Worker A。Worker B 等租约到期后接管同一任务。测试使用 Windows 单机、PostgreSQL 17、RustFS 1.1.0 和脚本模型。

| 观测项 | 结果 |
| --- | ---: |
| 成功接管并发布唯一报告 | 30 / 30 |
| 接管后重复 PUT | 0 |
| 强杀到接管的中位耗时 | 25.195 秒 |
| 强杀到 API 可读结果的中位耗时 | 27.055 秒 |

剩余租约约 21、25、29 秒各 10 次。31 次启动中有一次在注入故障前端口绑定失败，另行补测。大部分等待时间来自剩余租约。

复测会并行启动五组隔离容器和进程，请预留本地资源。结果写入 `.tmp/runtime-recovery-bench/`。

```sh
docker pull rustfs/rustfs:1.1.0
python scripts/diagnostics/runtime_recovery.py --run
```

另做了三次正常停机交接，使用默认 10 秒停机宽限，在模型首次输出前发出停机信号。三次均主动交租，发信号到接管的中位耗时为 10.109 秒。这里用的是文字任务，不能与强杀报告任务直接比较。

### 补充观察 · τ²-bench 零售任务

使用真实 DeepSeek 流式模型，在零售任务 6、8、11 各做一对正常运行与中途换 Worker 的实验。三次故障均完成接管，两组各有两题业务成功，成功的题目并不完全相同。样本只用于检查接管链路，无法据此估计模型的整体成功率。

另外用脚本模拟两次写操作回执丢失。无法查证结果时，任务均以 `worker_interrupted` 结束，没有再次发起写操作。τ² 适配与原始轨迹未随仓库发布，上面的本地命令仅复测报告恢复。
