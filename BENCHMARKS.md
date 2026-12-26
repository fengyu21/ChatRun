# ChatRun 实验记录

这里记录四个可用仓库内测试核对的问题。实验使用本地容器、模拟模型和合成 PDF。
观察重点是写入量、并发边界、恢复结果和查询计划。外部模型限流、跨机器延迟和生产容量需要另测。

## 运行条件

按 [README](README.md) 安装依赖后激活虚拟环境，在仓库根目录运行。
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
它把窗口设为 9,800，对比完整历史、裁剪和滚动摘要。两种问题下，滚动组各多调用一次摘要模型。
模拟模型的答案由脚本控制，这组实验只能验证请求组织和调用次数。

一次早期真实模型实验使用 8,000 窗口和 6,400 的压缩水位。
同一事实追问中，裁剪组共用 1,590 tokens。滚动组的业务调用用掉 1,558 tokens，摘要另用 1,076，
合计 2,634。两组都答对了关键数字和页码，滚动组却多花了 1,044 tokens。

这条历史样本说明把摘要调用算进总成本很重要。字节估算与供应商分词可能相差很大。
当时的窗口、模型和适配器与当前离线测试不同，无法用上面的命令重现供应商用量。
