# ChatRun

ChatRun 是一个可以自己部署的 AI 对话工作区。你可以上传 PDF、让助手查资料和写报告，也可以把经常重复的工作安排到每周自动执行。

[本地运行](SETUP.md) · [架构设计](ARCHITECTURE.md) · [性能与恢复实验](BENCHMARKS.md)

## 试试这些用法

### 对比两篇论文

把两份 PDF 放进同一个对话，试着问一句：

> 这两篇论文的实验结果能直接比较吗？把数据集、样本量和评价指标整理成表格，注明各自的页码。找不到的地方留空。

看完回答，可以接着让助手把表格和结论写成一份 Markdown 报告。下次开新对话时，直接选中这份报告就能继续讨论。

### 跟团队一起读资料

在团队工作区上传的 PDF 默认只有自己能读。你可以把它分享给一位同事，也可以开放给整个团队。成员可以在自己的对话里选用这份文件。撤回共享后，后续读取会重新检查权限，已经生成的回答会保留。

### 每周整理一次动态

配置好联网搜索后，可以给助手安排一项每周任务：

> 每周一上午 9 点，按北京时间，查一下过去一周 PostgreSQL 官网发布的新闻。列出标题、链接和可能影响升级的变化。

核对时间、时区和任务内容，确认后计划才会生效。只要后台服务保持运行，到点就会执行。

## 关掉网页，任务还在跑吗？

会。任务提交成功后由后台 Worker 执行。你可以去另一个对话继续工作，回来再看进度和结果。

如果遇到服务重启，接手的 Worker 会检查上次做到哪一步。比如报告已经写入存储，但写入回执还没来得及保存，它会先核对文件再决定是否继续。遇到无法确认结果、重复执行又有风险的操作，任务会中断。

长对话会逐步把较早的内容整理成摘要。对于常用的报告格式、项目约定等，助手还可以在同一工作区内跨对话记住你的偏好。

## 在本地运行

准备 Python 3.12、Docker Compose v2，以及支持流式输出和工具调用的 OpenAI 兼容模型服务。

1. 克隆仓库，按[安装指南](SETUP.md)创建虚拟环境，将 [.env.example](.env.example) 复制为 `.env.r1` 并填写配置。
2. 首次运行时，用 Docker Compose 启动 PostgreSQL、Redis 和 RustFS，创建私有桶并初始化空数据库。
3. 启动 API 和 Worker，打开 [localhost 页面](http://127.0.0.1:8000/) 注册登录。Windows 完成初始化后可以双击 [Start-ChatRun.cmd](Start-ChatRun.cmd)。

已有旧版数据的用户请先看[升级注意事项](SETUP.md)。使用外部模型时，选入请求的对话和文件内容会发送给模型服务商。

## 从哪里读代码

| 目录 | 内容 |
| --- | --- |
| [frontend](frontend/) | 浏览器界面、流式回复与 Markdown 渲染 |
| [backend/app/api](backend/app/api/) | FastAPI 接口、会话与文件操作 |
| [backend/app/agent](backend/app/agent/) | 模型与工具调用、上下文压缩、执行恢复 |
| [backend/app/db](backend/app/db/) | PostgreSQL 任务调度、执行记录与事务 |
| [backend/app/workspace](backend/app/workspace/) | PDF 阅读、报告生成与对象存储 |
| [backend/tests](backend/tests/) 和 [scripts](scripts/) | 自动化测试、启动脚本与诊断工具 |

## 许可

项目代码采用 [MIT](LICENSE)。浏览器端随附的 [markdown-it](frontend/vendor/markdown-it-15.0.3/LICENSE) 及其[依赖](frontend/vendor/markdown-it-15.0.3/licenses/)保留各自的许可声明。
