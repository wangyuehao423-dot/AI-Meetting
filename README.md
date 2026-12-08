# AI Meetting · AI 模拟面试平台

一个基于 Spring Boot 3 + Spring AI + React 的 AI 模拟面试系统：上传简历 → 匹配岗位 → AI 出题 → 语音/文字作答 → AI 评分追问 → 生成面试报告，全流程自动化。

## 这个项目在解决什么

背八股的老问题是**没有反馈**：答得对不对没人评，漏了哪几点不知道，追问从哪来更没有。这个项目把一次技术面试拆成机器能跑完的闭环——上传简历 → 匹配岗位 → AI 出题 → 限时作答（5 分钟倒计时，超时自动交）→ 异步评分 → 按分数追问 → 生成报告，全程不需要人介入，前端只负责展示。

真正的难点不在"把模型调通"，而在**状态不能乱、任务不能堵、失败不能丢**：

- **状态不能乱**：一次面试是 7 状态 9 事件的状态机，乱序提交、超时提交、并发提交都由非法转移挡掉；
- **任务不能堵**：评分、追问、报告都是几秒到几十秒的慢调用，全部投到 RabbitMQ 异步消费，提交答案立刻返回；
- **失败不能丢**：消费失败进延迟重试队列而不是原地 requeue，超过 3 次转死信留现场；同一题被并发请求时走 Single-flight 合并，只算一次；
- **依赖不能断**：会话快照以 MongoDB 为准、Redis 只做 30 分钟热缓存，Redis 挂了会话照样推进；Nacos 挂了退回 jar 内的规则副本，服务照常启动。

演示场景最怕"跑到一半卡住"，所以上面每一条都配了降级路径。

## 功能

| 环节 | 说明 |
| --- | --- |
| 注册 / 登录 | BCrypt 加密密码，JWT 鉴权，Filter 校验签名与有效期 |
| 简历上传解析 | Apache Tika 解析 PDF/Word，AI 提取技能与项目经历 |
| 岗位匹配 | 计算简历与岗位的匹配度并给出差距分析 |
| 题目生成 | 创建面试会话，初始化状态机与快照，AI 生成第一道题 |
| 作答推进 | 文本作答（含超时提交 / 空答案），提交即返回，评分与下一题在异步链路上完成 |
| 追问判断 | 评分后按分数选追问深度，交给追问状态图生成；生成后过质量闸门，不合格换角度重写 |
| 面试结束 | 状态机收敛到结束态，异步生成综合报告，前端轮询后跳转报告页 |

## 技术栈

**后端**：Java 17 · Spring Boot 3.3.5 · Spring AI 1.0.0-M6（OpenAI 兼容接口）· Spring AMQP（RabbitMQ 3.13）· LangGraph4j 1.9.3（追问状态图）· MyBatis-Plus 3.5.12 · MySQL 8 · Redis · MongoDB · Nacos 2.4.2（配置中心）· Spring WebSocket（心跳保活）· JJWT 0.12.6 · Apache Tika 2.9.2

**前端**：React 18 · Vite 5 · 原生 WebSocket

**基础设施**：Docker Compose（MySQL / Redis / MongoDB / RabbitMQ / Nacos）

## 架构要点

```text
Controller（application 包）
    -> 业务流程编排 / 状态机推进（domain 包）
    -> Redis 题级分布式锁（infrastructure/lock）
    -> MongoDB 会话快照（infrastructure/snapshot）
    -> 分布式请求合并 + 超时接管 + Fencing Token（infrastructure/singleflight）
    -> 异步链路投 RabbitMQ（application/ReportTaskPublisher 等，手动 ack + 延迟重试 + 死信）
    -> AI 出题 / 评分 / 追问 / 报告（ai 包，规则从 Nacos 拉取，classpath 兜底）
```

几个值得一看的设计：

- **面试状态机**：7 个状态、9 个事件（`EnumMap` 驱动的转移表），状态与事件解耦，非法转移直接拒绝，避免"跳步提交答案"。
- **评分 / 追问 / 报告三条异步链路走 RabbitMQ**：主队列 + 延迟重试队列（TTL 10 秒经 DLX 回主队列）+ 死信队列。手动 ack 保证"先落库再确认"，消费失败投延迟队列而不是 `nack(requeue=true)`——后者会让消息立刻回到队首形成热循环，几秒内把正在限流的 AI 接口打满三次。重试次数跟着消息体的 `retryCount` 走，超过 3 次转死信，留原文给人工排查。模型调用设 **10 秒连接、180 秒读超时**，避免慢调用占住消费线程把队列拖停，提交答案即刻返回。
- **Singleflight + Fencing Token**：同一题并发生成时合并请求，抢占入口是 Redis Lua 脚本（原子"查-占-写"），超时后由接管者带更高 token 写回，旧 token 的结果直接丢弃，防止覆盖；Redis 整体不可用时退本地缓存与本地令牌兜底，链路降级但不中断。
- **会话快照冷热分层**：Mongo Snapshot 是唯一事实来源，Redis 只做 30 分钟热缓存，未命中则懒加载回源 Mongo 并异步回填；写回走 CAS 保护，快照恢复路径幂等补偿，Redis 抖动期间会话仍能推进，不会丢上下文。
- **追问状态图**：`loadContext → selectStrategy → generate → qualityGate`，闸门判不合格就回到 `generate` 换角度重写，重写次数用尽转 `fallback` 用最保守口径再要一次，最后 `persist` 幂等落库。局部替换了原来的 LiteFlow 三条串行链——理由见下节。
- **Prompt 托管在配置中心**：出题、评分、追问、报告、简历匹配五份规则托管在 Nacos（dataId `interview-skill-<name>.md`，group `INTERVIEW_SKILL`）。改完在 Nacos 控制台点"发布"，应用通过配置变更监听**秒级生效，不用重新编译打包部署**。Nacos 不可用时自动降级到 jar 内 `src/main/resources/skills/*.md` 打包版本，服务照常启动；新配置解析失败（比如正文被删空）会被**拒绝落地**并保留上一版，避免线上规则悄悄退化。
- **规则版本可观测**：`GET /api/skills` 返回每份规则的内容指纹（version）、来源（nacos / classpath）和生效时间；`GET /api/skills/remote/status` 返回 Nacos 连接状态，用来快速判断"我改了为什么没生效"。

## 追问为什么从规则链换成状态图

原来的实现是三条 LiteFlow 串行链，`THEN(加载上下文, 生成追问, 落库)`，按分数选一条。它的问题不在于"看起来简单"，而在于**结构上少了一道关**：

| 原来的链条 | 换成状态图之后 |
| --- | --- |
| 一次跑到底，模型吐什么就存什么 | 生成后过质量闸门，不合格换角度重写，最多两版 |
| 不合格只能靠人工发现 | 三个廉价判据：空、过短、与原题字面重合度过高（bigram Jaccard > 0.75 说明它把原题复述了一遍） |
| 重写次数用尽就没有退路 | 转 `fallback`，用"先确认核心概念"这种最不容易跑偏的口径再要一次，并强制接受 |
| MQ 重投会重新调一次模型（`insertIfAbsent` 只挡住了重复写库） | 图的第一条边先查"这道题有没有追问"，有就直接结束，一次模型调用都不花 |

现在的拓扑：

```
START → loadContext ─┬─(已有追问)→ END
                     └─(没有)→ selectStrategy → generate → qualityGate ─┬─(合格)→ persist → END
                                      ↑                                  ├─(不合格，还有次数)→ generate
                                      └──────────────────────────────────┘
                                                                         └─(次数用尽)→ fallback → persist
```

三个实现层面的坑，都踩过并写进注释了：

- **State 的字段必须可序列化**。框架在每个节点输出处序列化一次状态，所以 `sessionId`/`questionId` 以字符串存放（UUID 本身可序列化，但通道默认值不能为 null，用空串占位更省事）。通道默认值为 null 会让每次 invoke 直接 NPE。
- **不要靠检查点做幂等**。实测 `MemorySaver` + 同一 threadId 重复 invoke，节点照样全部重跑；幂等靠第一条边读库，一次索引查询比任何缓存都准。
- **递归上限要按最坏路径算**。最坏是 `loadContext + selectStrategy + generate×2 + gate×2 + fallback + persist` = 8 个节点，框架还把边推进算一次迭代，所以给 16 而不是贴着 8。

顺带删掉的东西：`liteflow-spring-boot-starter` 依赖、`src/main/resources/flow/interview.xml`、`FollowUpExecution`（只服务于规则链的上下文对象）、以及 `application.yml` 里的 `liteflow.rule-source`——留着会让人以为还有另一套编排在跑。

## 快速开始

### 1. 启动依赖服务

```bash
docker compose up -d
```

| 服务 | 端口 |
| --- | --- |
| MySQL（库名 `interview`，启动自动执行 `docker/mysql/*.sql`） | 15006 |
| Redis | 16379 |
| RabbitMQ（管理台 `http://localhost:15672`，账号 interview / interview123） | 5672 / 15672 |
| MongoDB | 27017 |
| Nacos（控制台 `http://localhost:18848/nacos`，默认账号 nacos / nacos） | 18848 |

> MySQL、MongoDB、Nacos 的数据都挂在命名卷（`mysql-data` / `mongo-data` / `nacos-data`）上，重建容器、`docker compose down` 都不会丢已发布的提示词；只有 `docker compose down -v` 才会连卷一起删。
>
> Nacos 除了 8848 还要映射 9848（客户端 gRPC 用「主端口 + 1000」），这里宿主侧对应 19848，少映射会一直报连接失败。

### 2. 配置环境变量

复制 `.env.example`，把占位值换成自己的真实配置（至少 `INTERVIEW_AI_API_KEY` 和 `INTERVIEW_JWT_SECRET` 必须改）：

```bash
INTERVIEW_DB_URL=jdbc:mysql://localhost:15006/interview
INTERVIEW_DB_USERNAME=root
INTERVIEW_DB_PASSWORD=root
INTERVIEW_REDIS_HOST=localhost
INTERVIEW_REDIS_PORT=16379
INTERVIEW_MONGO_URI=mongodb://localhost:27017/interview
INTERVIEW_MQ_HOST=localhost
INTERVIEW_MQ_PORT=5672
INTERVIEW_MQ_USER=interview
INTERVIEW_MQ_PASSWORD=interview123
INTERVIEW_JWT_SECRET=replace-with-a-long-random-secret
INTERVIEW_AI_BASE_URL=https://tokenx24.com/v1   # 任何 OpenAI 兼容中转站都可以
INTERVIEW_AI_API_KEY=replace-with-your-api-key
INTERVIEW_AI_MODEL=glm-5.3-flash
```

### 3. 把提示词发布到 Nacos（首次运行做一次）

```powershell
# 项目根目录执行
.\scripts\publish-skills-to-nacos.ps1
```

脚本会把 `src/main/resources/skills/*.md` 五份规则推到 Nacos 的 `INTERVIEW_SKILL` 分组下，dataId 形如 `interview-skill-interview-scoring.md`。

- 默认**只新建、不覆盖**：Nacos 上已存在同名配置时跳过。原因是线上的规则可能已经被调过很多轮，新环境无脑跑一次脚本不应该把它冲掉。确实要用本地版本覆盖时加 `-Force`。
- 之后改提示词就**不用再跑这个脚本**：直接去 Nacos 控制台（`http://localhost:18848/nacos`）找到对应 dataId，改完点"发布"，应用会自动热更新。
- Nacos 换了地址或端口时用 `-NacosAddr localhost:8848` 指定。

改完可以用接口确认线上到底生效了哪一版：

```bash
curl http://localhost:18080/api/skills              # 五份规则的 version / source / 生效时间
curl http://localhost:18080/api/skills/remote/status # Nacos 通不通
```

### 4. 启动后端

```bash
mvn spring-boot:run
```

后端默认监听 `18080`（不是 8080，原因见 `application.yml` 顶部注释：Windows 上 Hyper-V/WSL2 会保留部分端口段），可用 `INTERVIEW_SERVER_PORT` 覆盖。

### 5. 启动前端

```bash
cd frontend
npm install
npm run dev
```

打开 `http://localhost:5400`。Vite 已把 `/api` 代理到 `18080`、`/ws` 代理到 `ws://localhost:18080`。
（端口用 5400 而不是 Vite 默认的 5173：5173 落在 Windows 的保留端口段 5155–5254 里，启动时会直接 `EACCES`。）

## 目录结构

```text
src/main/java/com/example/interview/
├── ai/                    # 出题、评分、追问节点、报告、表现分析
├── application/           # Controller、业务流程编排、任务投递器与 MQ 消费者（Judge/FollowUp/Report）
├── config/                # Spring、JWT 过滤器、跨域、线程池、RabbitMQ 队列声明、异常处理
├── domain/                # 面试状态、事件、状态机、领域快照
├── infrastructure/        # mysql / lock / snapshot / singleflight
├── skill/                 # 业务规则：Nacos 拉取 + 变更监听 + 注册表（classpath 兜底）
└── websocket/             # 面试会话 WebSocket 心跳通道（10s ping/pong 保活）

src/main/resources/
├── application.yml        # 全部配置都可通过环境变量覆盖
└── skills/*.md            # 各环节 Prompt 与业务规则（Nacos 上的出厂版本 / 兜底副本）

scripts/
└── publish-skills-to-nacos.ps1   # 把 skills/*.md 一键发布到 Nacos

frontend/                  # React + Vite 单页应用
docker/                    # MySQL 初始化脚本
AI-Meetting.md             # 完整开发教学稿（按开发顺序逐文件讲解）
```

## 说明

- 仓库内所有密钥均通过环境变量注入，`application.yml` 中的默认值仅为本地占位（`change-me` / `root`），不含任何真实凭证。
- 本地运行日志、`target/`、`node_modules/`、`data/`（含上传的简历文件）均已在 `.gitignore` 中排除，不会进入版本库。
- `docker-compose.yml` 里的 Nacos 关闭了鉴权（`NACOS_AUTH_ENABLE=false`），只为本地开发省事。**生产环境必须开启鉴权，并把提示词放到独立 namespace、只给业务方只读/受限写权限**——提示词能改就等于 AI 的行为能改，这是配置中心带来的新攻击面。
