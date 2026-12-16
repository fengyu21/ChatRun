# ChatRun

ChatRun 是一个用 Python 和 PostgreSQL 实现的多租户 Agent 运行时，支持流式对话、PDF 阅读、报告生成和每周定时任务。

举个例子，上传两篇论文，要求模型比较实验条件并导出 Markdown 报告。
在模型读完第一篇时关闭网页，Worker 仍会继续执行。重新登录后可以在原会话查看结果。
如果中途退出的是 Worker，接管者会检查已经保存的模型和工具结果，再决定从哪一步继续。

[架构与恢复机制](ARCHITECTURE.md) · [实验数据与复现方法](BENCHMARKS.md) · [配置模板](.env.example)

## 请求如何执行

```mermaid
flowchart LR
    UI[浏览器] -->|消息与附件| API[FastAPI]
    API -->|提交消息| PG[(PostgreSQL)]
    Timer[到期扫描] -->|创建 Run| PG
    PG -->|领取或接管| W[Worker]
    W -->|Step、检查点、正式回复| PG
    W <-->|流式请求与工具调用| M[模型服务]
    W <-->|读取与生成| F[本地文件目录]
    API <-->|上传与下载| F
    W -->|临时正文| R[(Redis Streams)]
    R --> API
    PG -->|状态与结果| API
    API -->|SSE| UI
```

- **对话和任务。** 浏览器按会话提交消息，同一次发送重试使用同一个幂等键。聊天、手动执行和计划触发最终都由 Worker 消费 Run。
- **并发和恢复。** 同一会话串行执行，不同会话可以并发。每个 Run 独立续租。旧 Worker 即使恢复，也必须通过数据库的执行权检查才能提交结果。
- **上下文。** 模型按需调用工具。长对话保留近期完整轮次，较早的历史可压缩成摘要。用户偏好和项目背景可在同一工作区的不同会话间复用。
- **流式输出。** Redis 暂存正在生成的正文，正式回复写入 PostgreSQL。Redis 不可用时，页面等待正式结果，生成任务可以继续。
- **文件与权限。** PDF 默认私有，可在团队内共享给指定成员或全体成员。工具按文件 ID 访问获授权的附件，报告在任务成功后发布。

## 本地运行

以下步骤适用于全新数据库。在仓库根目录执行，准备 Python 3.12+、Docker Compose v2 和一个支持流式 Chat Completions 及工具调用的模型端点。
Docker 运行 PostgreSQL 和 Redis，API 与 Worker 在宿主机上分别启动。

### 1. 安装依赖并填写配置

Windows PowerShell

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.lock.txt
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Linux / macOS

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.lock.txt
test -f .env || cp .env.example .env
```

编辑根目录的 `.env`，替换模板中的占位符。进程环境变量优先。

| 变量 | 填写方式 |
| --- | --- |
| `POSTGRES_PASSWORD` | 为本地 PostgreSQL 设置密码 |
| `DATABASE_URL` | 与 Compose 的用户、密码、端口和库名一致，密码中的特殊字符需做 URL 编码 |
| `OPENAI_BASE_URL` | 模型服务的 API 根地址，按服务商要求包含 `/v1` |
| `OPENAI_MODEL` | 支持流式输出和工具调用的模型 ID |
| `OPENAI_API_KEY` | 模型密钥。免鉴权的本地端点也需给 SDK 一个非空占位值 |
| `TAVILY_API_KEY` | 可选，留空时无法使用联网搜索 |

不要把真实凭证写入 `.env.example`。使用外部模型会将请求中的消息和选取的文档内容发送到该服务。

### 2. 启动依赖并初始化数据库

```sh
docker compose up -d --wait db redis
```

两个服务默认仅绑定本机。PostgreSQL 使用命名卷，修改 `.env` 中的密码不会重置已有卷里的账号。

Windows PowerShell

```powershell
.\.venv\Scripts\alembic.exe upgrade head
```

Linux / macOS

```sh
.venv/bin/alembic upgrade head
```

升级已有实例前先备份数据库和文件目录，停止旧服务。
旧消息格式的数据库可能需要单独迁移。请勿直接在已有业务库上试跑。

### 3. 分别启动 API 和 Worker

Windows PowerShell，两个终端各运行一条命令。

```powershell
.\scripts\run.ps1
```

```powershell
.\scripts\run-worker.ps1
```

Linux / macOS，同样使用两个终端。

```sh
.venv/bin/python -m uvicorn app.main:local_app --app-dir backend --host 127.0.0.1 --port 8000 --no-proxy-headers
```

```sh
PYTHONPATH=backend .venv/bin/python -m app.worker
```

打开 [本地页面](http://127.0.0.1:8000/)，注册后登录。
先发送一条普通消息，再上传一份不含敏感信息的 PDF，试试下面的请求。

> 阅读第 2 到 4 页，列出实验条件和样本量，标注页码，最后导出一份 Markdown 报告。

想测试定时执行，可以在聊天中提出每周计划，核对时间、时区和任务说明后再确认。到期时需要 API 和 Worker 都在线。

### 启动排查

| 现象 | 先查哪里 |
| --- | --- |
| 页面能打开，任务一直排队 | Worker 是否启动成功，API 和 Worker 是否连接同一个库 |
| 无法连接数据库 | `docker compose ps`、端口、密码和迁移版本 |
| 回复在结束时一次出现 | [就绪检查](http://127.0.0.1:8000/api/readyz) 中的 Redis 状态 |
| 写请求返回 403 | 浏览器地址的协议、主机、端口是否匹配 `P41_PUBLIC_ORIGINS` |

[存活检查](http://127.0.0.1:8000/api/healthz) 只检查 API 进程。
就绪检查在数据库不可用时返回 503。Redis 故障允许降级，不能据此判断 Worker 或模型端点是否健康。

## 常用配置

| 配置 | 默认值 | 含义 |
| --- | ---: | --- |
| `P32_WORKER_CONCURRENCY` | 2 | 单个 Worker 进程的执行槽数 |
| `P32_LEASE_SECONDS` | 30 | Run 租约秒数 |
| `P32_LEASE_HEARTBEAT` | 10 | 续租间隔秒数 |
| `P32_SHUTDOWN_GRACE` | 10 | 停机时的共享宽限秒数 |
| `P03_RUN_EXECUTION_SECONDS` | 900 | Run 执行时间预算 |
| `P1_MODEL_CONTEXT_TOKENS` | 200000 | 模型总窗口，按实际端点能力下调 |
| `P0_MODEL_MAX_TOKENS` | 8192 | 单次模型请求预留的输出上限 |
| `P1_FILE_ROOT` | `data/files` | API 与 Worker 共用的文件目录 |

服务窗口和模型独立输入限制也会影响有效预算。默认预留输出和 512 tokens 余量后，输入上限为 191,296。
如果只需在结束时读取结果，可在 `.env` 中设置 `P04_REDIS_URL=`。

## 测试

在已安装依赖的虚拟环境中运行。后端测试默认使用 Docker 临时 PostgreSQL，前端单元测试需要较新的 Node.js，建议 22 或更高版本。

```sh
docker pull postgres:17-alpine
python -m pytest -q
node scripts/test-frontend.mjs
```

真实模型测试需要显式开启，可能产生费用。数据库测试仅使用隔离环境，切勿将 `TEST_DATABASE_URL` 指向业务库。

## 工程验证

同一组长回复从 210 批拆到 400 批时，PostgreSQL 写入均为 210 条。
测试使用 10 个独立会话，每次回答 1,600 字符，每个会话有两个订阅者。
[实验记录](BENCHMARKS.md) 还包含 Worker 停机交接、队列索引和一次压缩增加模型用量的案例。

## 当前限制

- 推荐在单台机器上运行一个 API 和多个 Worker，共用同一物理目录。另一 API 启动时可能误回收活跃上传，并发写报告也可能超出工作区配额。
- 未适配分词器的模型使用保守的字节估算，中文材料可能提前触发摘要。默认窗口配置不代表供应商实际支持的窗口。
- 模型已开始对外输出但完整结果尚未落库时，接管可能以中断结束。外部调用不能保证恰好一次。
- 本地示例面向回环地址。对外部署需配置 HTTPS、精确的允许来源和 `P41_COOKIE_SECURE=1`。登录与注册限流按进程计数。
- 后续优先处理共享文件存储、上传回收和配额并发，再评估上下文估算与检查点存储成本。

## 许可

项目代码采用 [MIT](LICENSE)。浏览器端随附的 [markdown-it](frontend/vendor/markdown-it-15.0.3/LICENSE) 及其[依赖](frontend/vendor/markdown-it-15.0.3/licenses/)保留各自的许可声明。
