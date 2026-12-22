# 可靠异步通知服务

[![CI](https://github.com/shanghaoyang56-pixel/reliable-notify/actions/workflows/ci.yml/badge.svg)](https://github.com/shanghaoyang56-pixel/reliable-notify/actions/workflows/ci.yml)

系统以本地事务受理通知，采用至少一次投递、消费幂等和渠道对账，支持失败重试和状态追踪。

- 接口只做一件事：在一个本地事务里写业务请求和待投递消息（本地消息表，也就是 Outbox），然后立即返回
- 投递到 RocketMQ、发送、失败重试、死信、人工补偿都在后台异步进行
- 支持邮件、短信（mock 渠道，延迟和失败率可配置）、定时提醒、渠道限流、频次去重、夜间屏蔽，每条消息的全链路状态可查
- 按数据所有权拆成网关、接入、发送、定时四个服务，服务之间按服务名互相发现，由网关统一对外

技术栈：Java 17 · Spring Boot 3 · Spring Cloud Gateway / OpenFeign / Sentinel · Nacos · RocketMQ 5 · MySQL 8 · Redis / Redisson · Docker Compose · JUnit 5 · JMeter

## 架构

四个 Spring Boot 应用。对外只有网关一个入口，另外三个是业务服务，每个服务只读写自己名下的表：

```mermaid
flowchart LR
    CLIENT["业务方<br/>管理后台"] --> GW["网关<br/>notify-gateway"]

    GW -->|"按路径转发<br/>校验令牌和角色"| API["接入服务<br/>notify-api"]
    GW -->|"按路径转发"| SENDER["发送服务<br/>notify-sender"]
    GW -->|"按路径转发"| SCHED["定时服务<br/>notify-scheduler"]

    SCHED -->|"提交提醒"| API
    API -->|"取发送记录"| SENDER
    SENDER -.->|"取模板、取消息体"| API
    SCHED -.->|"触发清理"| API
    SCHED -.->|"触发清理"| SENDER

    API --> MQ[["RocketMQ"]]
    MQ --> SENDER
    SENDER --> CHANNEL["渠道<br/>邮件、mock 短信"]

    NACOS[("Nacos<br/>注册中心、配置中心")] -.- GW
    NACOS -.- API
    NACOS -.- SENDER
    NACOS -.- SCHED
    REDIS[("Redis")] -.- SENDER
    REDIS -.- SCHED
```

实线是同步调用，虚线只在少数情况下发生。除了网关转发，服务之间的调用都走 OpenFeign，按服务名到 Nacos 查对方的实例。接入服务不依赖 Redis。

| 服务 | 端口 | 做什么 | 名下的表 | 数据库账号 |
| --- | --- | --- | --- | --- |
| notify-gateway | 9100 | 唯一对外的入口：按路径转发，校验令牌和角色 | 不连数据库 | 无 |
| notify-api | 9101 | 受理通知、写 Outbox 并投递到 RocketMQ、链路查询、积压保护 | `notify_request`、`outbox_message`、`notify_template`（只读） | `notify_api` |
| notify-sender | 9102 | 消费消息、调渠道、幂等状态机、限流、频次去重、夜间屏蔽、死信与人工补偿 | `send_record`、`send_record_log`、`send_outbox`、`sms_receipt` | `notify_sender` |
| notify-scheduler | 9103 | 到期提醒扫描、触发过期数据清理 | `patent_fee` | `notify_scheduler` |

「一个服务只能读写自己名下的表」不是靠约定，是数据库强制的：每个服务用自己的账号连同一个 MySQL，账号的权限由 [`sql/03_accounts.sql`](sql/03_accounts.sql) 里的 `GRANT` 决定。哪个服务的代码里残留了跨表的访问，一执行就会被数据库拒绝。所以服务之间要对方的数据，只能调对方的接口。

一条通知从提交到发出去，数据是这样流转的：

```mermaid
flowchart LR
    subgraph sync["接入服务：接口线程"]
        API["POST /notify/send"]
        REQ[("notify_request")]
        OUT[("outbox_message")]
        API --> REQ
        API --> OUT
    end

    subgraph relay["接入服务：后台"]
        RELAY["Outbox 转发器<br/>定时扫 outbox_message"]
        RELAY -->|"投递"| MQ[["RocketMQ"]]
    end

    subgraph async["发送服务：后台"]
        MQX[["RocketMQ"]]
        CONSUMER["消费者"]
        REC[("send_record")]
        SOUT[("send_outbox")]
        SRELAY["转发器<br/>定时扫 send_outbox"]
        EMAIL["邮件<br/>Mailpit"]
        SMS["短信<br/>mock 渠道"]
        DLQ[["死信队列"]]
        DLQC["死信消费者"]
        MQX -->|"消费"| CONSUMER
        CONSUMER --> REC
        CONSUMER --> EMAIL
        CONSUMER --> SMS
        CONSUMER -->|"推迟、补偿"| SOUT
        SRELAY -->|"到点重新投递"| MQX
        MQX -.->|"重试耗尽"| DLQ
        DLQ --> DLQC
        DLQC -->|"标 DEAD"| REC
    end

    RETRY["POST /admin/records/{id}/retry"] -->|"重新写 send_outbox"| SOUT
```

接口线程只碰 MySQL，不碰 MQ 和渠道，所以 MQ 宕机、渠道变慢都不会拖慢接口。第一个框里的部分在请求线程里完成，其余全部在后台异步进行；任何一步失败，消息都还留在数据库或 MQ 里。

被限流、被夜间屏蔽推迟的消息，以及人工补偿、超时重发的消息，由发送服务写进它自己的 `send_outbox`，到点再投递一次。单体版只有一张 `outbox_message`；拆分后这张表归接入服务，发送服务写不了，所以另建了一张。

## 快速开始

已有数据库先执行下文的短信回执升级。新库由 Compose 初始化。以下命令适用于受信任的本地 PowerShell 开发环境。四个应用从同一终端继承随机签名密钥，默认缺少密钥时启动失败。

```powershell
docker compose up -d
mvn -DskipTests install
$env:NOTIFY_JWT_KEY = python tools/notify_token.py init
$env:API_METRICS_PORT = '19101'
$env:SENDER_METRICS_PORT = '19102'
$apps = foreach ($module in 'notify-api','notify-sender','notify-scheduler','notify-gateway') {
    $jar = Get-Item "$module/target/$module-0.1.0-SNAPSHOT.jar"
    Start-Process java -ArgumentList ('-jar "' + $jar.FullName + '"') -WindowStyle Hidden -PassThru
}
```

等待服务注册后，在同一终端签发短期令牌并访问网关。用 `$apps | Stop-Process` 停止这组实例。

```powershell
$token = python tools/notify_token.py OPERATOR --subject local-ops
Invoke-RestMethod http://127.0.0.1:9100/admin/rate-limit/config -Headers @{Authorization="Bearer $token"}
```

- 四个服务启动时都会到 Nacos 注册，互相按服务名找到对方。所以要先 `docker compose up -d`，再启动服务。
- Nacos 控制台在 <http://localhost:18448>，能看到四个服务的实例。发送服务的渠道限流、夜间屏蔽、mock 短信配置也在里面（`notify-sender.yaml`），在控制台里改完发布，所有发送服务实例不用重启就会生效。第一次启动环境时，一次性容器 `nacos-config-init` 会把 [`docker/nacos/config/`](docker/nacos/config) 下的默认配置发布进去；只在这份配置还不存在时才发布，不会覆盖后来在控制台里改过的值。
- 服务的 JVM 时区要和 MySQL 的时区一致。应用按 JVM 的时钟决定「什么时候重试」，按 MySQL 的 `NOW()` 判断「到没到时间」，夜间屏蔽的时段、提醒的日期也都按 JVM 时区算。compose 里的 MySQL 是北京时间（`+08:00`），所以在别的时区的机器上、或者默认是 UTC 的容器里启动服务时，要加上 `-Duser.timezone=Asia/Shanghai`。
- 本地收件箱（Mailpit）：<http://localhost:8025>。它默认只保留最新的 500 封邮件。
- 对外的端口只有网关的 9100，另外三个服务的端口（9101 到 9103）不用对外。想改端口，把 `.env.example` 复制成 `.env` 再改。
- 环境启动时，一次性容器 `rocketmq-topic-init` 会把应用用到的 Topic 预先建好，建完就退出。不预建的话，全新环境里的第一条通知要多等二十多秒才开始处理：消费者启动时查不到还不存在的 Topic，要等 RocketMQ 的下一次路由刷新。实测全新环境里启动应用后立刻提交一条通知，从提交到发送成功是 1.3 到 1.7 秒，预建之前是 21 秒多。
- 主 Topic 在环境启动后 10 到 16 秒建好，通常比把四个服务启动起来快。想确定它已经跑完，先执行 `docker compose wait rocketmq-topic-init`，它会等到容器退出并打印退出码，0 表示成功。

### 身份与权限

| 角色 | 可执行操作 |
| --- | --- |
| CLIENT | POST /notify/send |
| OPERATOR | 提交通知、查询链路、读取渠道配置、重试 DEAD 记录 |
| ADMIN | 上述操作、其他管理操作及同步压测。人工核查仍需单独启用 |
| SERVICE | 仅直连内部接口和调度提交通知，网关不接受服务令牌 |

网关和服务分别校验 HS256 签名、签发方、受众、时效和角色。缺失或无效凭证返回 401，角色不足返回 403，网关对 /internal/ 返回 404。管理请求由 notify.audit 记录操作者、方法、路径和响应状态。业务请求尚未存储调用方归属，CLIENT 无权查询链路。

用户令牌有效期 15 分钟，Feign 自动签发的服务令牌有效期 60 秒。仅在受信环境使用签发脚本，业务调用者只持有令牌。共享密钥的持有者可签发任意角色，当前未提供单令牌撤销。生产部署前应隔离签发权、启用 TLS 并配置密钥轮换。测试集群使用临时随机密钥，普通 MockMvc 业务测试通过测试配置关闭服务过滤器。

### 接口一览

都从网关（9100 端口）访问。「角色」一列是调用它所需的最小角色。

| 接口 | 作用 | 角色 |
| --- | --- | --- |
| `POST /notify/send` | 提交通知，立即返回 `requestId` | 任意（CLIENT 即可） |
| `GET /notify/{requestId}/trace` | 查一条通知的全链路：请求、outbox 消息、每个接收人的发送记录和状态变更历史 | OPERATOR |
| `POST /admin/records/{id}/retry` | 人工补偿一条 `DEAD` 的发送记录 | OPERATOR |
| `GET /admin/rate-limit/config` | 查看渠道限流当前生效的值 | OPERATOR |
| `GET /admin/quiet-hours/config` | 查看夜间屏蔽当前生效的值 | OPERATOR |
| `GET /admin/mock-sms/config` | 查看 mock 短信渠道当前生效的延迟和失败率 | OPERATOR |
| `POST /admin/remind/items` | 新增一条专利年费记录（演示用的业务数据） | ADMIN |
| `POST /admin/remind/scan` | 立即扫描一次到期提醒。平时每天 9 点自动扫 | ADMIN |
| `GET` / `DELETE /admin/mock-sms/sent-counts` | 查看每个接收人实际收到了几条短信 / 清空计数。计数是每个发送服务实例各记各的，直连该实例的端口查 | ADMIN |
| `POST /admin/records/{id}/resolve` | 人工核查一条 `UNKNOWN` 的记录，默认关闭，见「渠道回执与人工核查」 | ADMIN |
| `POST /notify/send-sync` | 同步对照接口，只用于压测，发送服务带 `--notify.compare.sync-endpoint-enabled=true` 启动时才有 | ADMIN |

配置只在 Nacos 里改，这几个 `/admin/*/config` 接口只能查看。直连服务的端口时还有一类 `/internal/**` 接口，只在服务之间调用（例如定时服务向接入服务取模板、接入服务向发送服务取发送记录），网关不转发，拿服务令牌也不能从网关访问。

## 核心设计与取舍

### 1. 可靠投递：本地消息表（Outbox）

先写库再发 MQ，进程在两步之间挂掉消息就丢了；先发 MQ 再写库，写库失败就发出了一条不存在的通知。

做法是发送接口在**同一个本地事务**里写两张表：`notify_request`（业务请求）和 `outbox_message`（待投递的消息），提交后立即返回。转发器在后台定时把 `outbox_message` 里 `NEW` 状态的行投递到 RocketMQ，成功后改成 `SENT`；投递失败就退避后重试，消息一直留在表里。

- **多实例怎么不重复投递**：多个转发器用 `SELECT … FOR UPDATE SKIP LOCKED` 各认领各的行，被认领的行锁到事务提交，不需要分布式锁。
- **转发器的事务用读已提交**：数据库默认的可重复读下，这个范围查询还会锁住扫描范围边缘的间隙。转发器要一边发 MQ 一边持有这些锁，接口往同一张表插入新行时只能等它提交。压测时量到接口 P95 被拖到 300 毫秒以上，改成读已提交后是 56 毫秒，见 [`OutboxServiceImpl`](notify-api/src/main/java/com/reliable/notify/api/service/outbox/OutboxServiceImpl.java) 上的注释和[压测报告](docs/load-test-report.md)。
- **代价是「至少一次」**：MQ 发成功、还没改成 `SENT` 时进程崩溃，重启后会再发一遍。所以消费端必须幂等（下一节）。
- **为什么不用 RocketMQ 事务消息**：事务消息省掉一张表和一次轮询，但和 RocketMQ 绑定，消息进了 Broker 就查不到也改不了。本地消息表和 MQ 无关，状态在自己的库里，可查、可补偿，也更好写测试。

### 2. 消费幂等：唯一索引 + 状态机 + 栅栏令牌

- **幂等键**：`send_record` 对 `(request_id, receiver, channel)` 建唯一索引。消费者先插入一条 `PENDING` 记录，插入成功说明是第一次处理；唯一键冲突说明这条消息之前投递过，查出已有的记录，由状态机决定要不要再发。
- **状态机**：`PENDING → SENDING → SUCCESS / FAILED`。每一次状态变更都是条件更新（`UPDATE … WHERE id = ? AND status = ?`），影响行数为 0 就说明别的线程已经处理过。这是数据库层面的 CAS。
- **栅栏令牌**：线程抢到 `SENDING` 时会拿到一个尝试号，之后改状态还要带上 `AND attempts = ?`。发送途中线程卡住太久，超时任务会把记录重置并由别的线程重发；卡住的线程醒过来后带着过时的结果来改状态，会因为号对不上被拒绝，覆盖不了新的那次发送。
- **SENDING 卡住怎么办**：超时任务先核对模拟短信回执，有回执则补记成功，无回执才重投。邮件结果不明时转入 `UNKNOWN`。
- **为什么不只用 Redis 去重**：Redis 的 key 会过期，主从切换时也可能丢。唯一索引是最后一道防线。

### 3. 失败重试与死信

- **先分类**：渠道返回的错误分两类。超时、限流、5xx 是**可重试**的，抛异常让 RocketMQ 重新投递；地址不合法、模板变量缺失是**不可重试**的，直接标 `FAILED`，不浪费重试次数。
- **重试**：用 RocketMQ 自带的消费重试，最多 3 次。
- **死信**：重试耗尽后消息进入死信队列。单独的消费组把它对应的发送记录标成 `DEAD`，等人工处理。完整的普通死信会按接收人补建缺失的 `DEAD` 记录和日志，发送次数从 0 开始，人工补偿前应核查实际送达情况。定向死信只处理同一请求的指定记录。旧格式死信在没有任何记录时会向 API 查询接收人。死信不会转回原 Topic，否则会循环重试。
- **人工补偿**：`POST /admin/records/{id}/retry` 把 `DEAD` 记录重置成 `PENDING`，并重新写一条 outbox 消息，走和正常消息一样的投递链路。

### 4. 定时提醒：分布式锁 + 业务键唯一索引

每天 9 点扫描 `patent_fee` 表，给到了提醒节点（到期前 30、7、1 天）的年费记录生成通知请求；某一天没扫成，下次扫描会补发最近一个已经到点的节点。

防重复有两道：

1. **Redisson 分布式锁**保证同一时刻只有一个实例在扫描，不让多个实例重复劳动。
2. **业务键唯一索引**是最后一道防线：请求的 `biz_key` 是 `patent-fee:{年费记录ID}:ahead-{提前天数}:{模板编码}:{到期日}`，同一个提醒节点不管任务跑多少次，`notify_request` 里都只有一行。锁可能因为 GC 停顿、网络分区而过期，数据库约束不会。

模板编码必须放进 `biz_key`：同一条年费提醒的邮件和短信是两个请求，不带它两条请求会撞唯一索引，负责人只能收到其中一种。

`patent_fee` 是演示用的业务表。真实项目里它属于业务系统，扫描任务也在业务系统里，只是通过发送接口提交通知。

定时服务不直接写通知相关的表：每条提醒都是调用接入服务的发送接口，和手工提交通知走同一个入口，「写请求、写 outbox」仍然在接入服务的一个本地事务里完成。接入服务不可用时，这一轮没提交成功的提醒留到下一轮再生成（见上面「漏了下次补发」）。调用有超时，也有熔断：接入服务卡住时，定时线程最多等满 5 次超时（30 秒窗口内），之后这一轮直接结束，不会被一直占着。

### 5. 限流与频次去重

- **渠道限流**：每个渠道一个 Redisson `RRateLimiter`，所有实例共用额度。拿不到令牌**不算发送失败**，不占 RocketMQ 的重试次数：发送记录退回 `PENDING`，往 outbox 写一条延迟消息，到点重新投递。默认在每个 Sender 实例内按渠道间隔安排重投，短信每秒 20 条时，相邻计划时间相差 50 毫秒。超过 30 秒排程范围的消息随机等 30～60 秒。实际投递受数据库时间精度和扫描周期影响，重投仍需获取 Redis 令牌。启动 Sender 时设置环境变量 `NOTIFY_PACED_RETRY=false` 可恢复指数退避。
  - 为什么不抛异常让 RocketMQ 重投：重试只有 3 次、间隔几秒，渠道一直很忙的话消息会被送进死信队列。限流是「等一等再发」，不是「发失败了」。
  - 为什么不在消费线程里等：等久了会被 Broker 认为消费卡住。
- **频次去重**：同一个接收人、同一个模板，任意 T 分钟内最多发 N 次。用 Redis 的 ZSET 做滑动窗口：成员是发送记录 ID，分数是占名额的时间。每次占名额是一段 Lua 脚本，清窗口、计数、判断、加入原子完成。超过上限的标 `FILTERED`。
  - 按发送记录计数：同一条通知重试、被重新投递多少次都只占一个名额，发送失败时归还。
  - 固定窗口在交界处能发到 2N 条，滑动窗口不会。
- **夜间屏蔽**：22:00 到 8:00 的非紧急通知推迟到 8 点发，紧急通知（模板 `urgent = 1`）照发。用的是和限流相同的 outbox 延迟投递。

### 6. Redis 不可用时，限流和频次去重是放行，不是拒绝

这个项目里 Redis 承担三件事：渠道限流、频次去重、定时任务的分布式锁。Redis 连不上时，三者都放行：

| 功能 | Redis 不可用时的行为 | 放行的代价 |
| --- | --- | --- |
| 渠道限流 | 不限流，直接发 | 短时间内可能超过渠道的限额，被渠道拒绝。渠道拒绝按可重试的错误处理，最终仍然发得出去 |
| 频次去重 | 不去重，直接发 | 同一个接收人短时间内可能多收到几条 |
| 定时任务锁 | 不加锁，照常扫 | 多个实例可能同时扫描。重复生成的请求由 `notify_request.biz_key` 的唯一索引挡住 |

这样选的理由：

1. **接入和消费幂等由 MySQL 支撑。** 本地消息表保留待发任务，唯一索引和条件更新保护业务记录。外部渠道仍需独立确认。Redis 只负责「少打扰用户、保护下游渠道」这一层，它出故障不应该波及前面的保证。
2. **拒绝的后果更重。** 如果 Redis 不可用时不发：每条消息都要等 Redis 恢复。RocketMQ 的消费重试只有 3 次、间隔几秒，Redis 多宕一会儿，积压的消息就会全部耗尽重试、进入死信，只能人工补偿。
3. **放行的代价是有界的。** 超发的部分由渠道自己的限流兜底；重复提醒由用户容忍。两种后果都是「多发了一点」，而不是「大面积发不出去」。
4. **Redis 卡死时不能拖住消费线程。** Redisson 默认超时 3 秒、重试 3 次，Redis 卡死不响应时一次调用要等十几秒才报错，消费线程会被它堵住。这里把超时调到 500 毫秒、只重试 1 次（见 `RedissonConfig`），实测 3 次调用约 2 秒就放弃并放行。

什么情况下应该反过来选拒绝：限流是为了保护按量付费、而且合同里有硬性上限的渠道（超发会被罚款或封号）。那时宁可延迟也不能超发，Redis 不可用应该让消息等着，而不是放行。

### 7. 过期数据：保留 30 天，分批删除

outbox 消息投递成功以后就没用了，状态变更日志也只在查链路时才用到。这几张表只增不减，时间长了扫描变慢、磁盘也被占满，所以每天凌晨 3 点半清理一次。

| 表 | 归谁 | 删什么 | 留什么 |
| --- | --- | --- | --- |
| `outbox_message` | 接入服务 | 30 天前就已经投递成功（`SENT`）的消息 | 还没投递的（`NEW`）一条都不碰，不管多旧 |
| `send_outbox` | 发送服务 | 30 天前就已经投递成功（`SENT`）的消息 | 还没投递的（`NEW`）一条都不碰，哪怕它的投递时间在很远的将来 |
| `send_record_log` | 发送服务 | 30 天前的日志 | 30 天内的 |
| `send_record` | 发送服务 | 不删 | 全部。每条通知的最终状态在这里，查链路时主体还得在，只是很老的记录查不到逐次的状态变更了 |

保留天数和下面提到的几个数字都在 `notify.cleanup` 下配置。

**为什么分批删。** 一张表里积压了几百万行过期数据时，一条 `DELETE` 删完就是一个大事务：undo log 很大，锁持有的时间很长，主从延迟也会被拉大。所以每一批只删 1000 条，一批一个短事务，只做「查出这一批的 id」「按 id 删除」两条语句；批与批之间停 200 毫秒，给正常的读写留出空隙。某一批没删满，说明过期的已经删完。一轮里每张表最多删 1000 批，也就是 100 万条，还剩的留到下一轮，免得积压很多的时候一轮跑太久。

**不影响投递。** 一轮清理可能要跑几分钟。Spring 的定时任务默认共用一条调度线程，转发器每 100 毫秒就要在它上面跑一轮，清理要是占着它，这期间消息就投递不出去。所以清理任务只负责按时触发，真正的删除在各自的线程里做。

**清理由定时服务触发，各服务删自己的表。** 定时服务的账号读写不了 `outbox_message`、`send_record_log`、`send_outbox`，所以它只算好截止时间，通过内部接口通知接入服务和发送服务，由这两个服务各自在自己的线程里分批删除。哪一边暂时联系不上，这一轮就跳过它，下一轮再清。

**多实例不会重复清理。** 和定时提醒一样用 Redisson 锁，同一时刻只有一个实例在清理。就算 Redis 不可用、没加上锁也不会出错：删除是按 id 进行的，两个实例删到同一批时，后删的那个删到 0 行。

**索引。** 找过期的日志靠 `send_record_log` 上的 `idx_created_at`，过期的 outbox 消息用现有的 `idx_status_next_retry` 就能定位。前一个索引是和清理任务一起加进建表脚本的，在此之前初始化过的库要手工补一个：`ALTER TABLE send_record_log ADD INDEX idx_created_at (created_at);`

## 从单体到微服务的演进

单体版保留在标签 `v1-monolith` 里，想看拆分之前的代码和文档：

```bash
git switch --detach v1-monolith
```

### 为什么拆

三个原因，说的是同一件事：受理通知和发送通知，该用不一样的方式扩容、隔离和发布。

- **发送服务需要单独扩容。** 受理通知只是写两张表，一个实例每秒能接几百条；发送要消费 MQ、调渠道，慢得多（短信渠道每条处理 50 毫秒，邮件要走 SMTP）。积压的时候需要加的是发送服务的实例，受理这一侧并不缺资源。单体里两者在同一个进程里，要扩只能一起扩，受理接口的连接池和 20 个消费线程还要互相争抢。
- **渠道故障要隔离。** 邮件服务器卡住、短信商超时，受影响的只该是发送服务。拆开之后渠道再慢，受理接口照常写完库就返回；发送服务的进程出了问题，接入服务已经受理的通知都还在 `outbox_message` 里，等它恢复后接着发。
- **发布节奏不同。** 加一个渠道只发布发送服务，改提醒规则只发布定时服务，受理接口不受影响。单体里任何一处改动都要整个应用重启。

### 怎么拆：按数据所有权划边界

先定「每张表归谁」，服务边界是从这里推出来的，不是按技术分层拆的：

| 归属 | 表 | 由所有权决定的职责 |
| --- | --- | --- |
| 接入服务 | `notify_request`、`outbox_message`、`notify_template` | 受理通知、Outbox 转发、积压保护 |
| 发送服务 | `send_record`、`send_record_log`、`send_outbox`、`sms_receipt` | 消费、幂等状态机、限流、去重、补偿 |
| 定时服务 | `patent_fee` | 提醒扫描；清理只负责触发 |

边界靠数据库强制，而不是靠约定：每个服务一个 MySQL 账号，`GRANT` 只授它自己那几张表（见 [`sql/03_accounts.sql`](sql/03_accounts.sql)），读写别人的表一执行就被拒绝。`DataOwnershipTest` 和每个服务模块里的 `DataSourceOwnershipTest` 盯着这一点。拆分时单体里那些跨表的访问，都是这样被找出来、改成调接口的。

由所有权推出来的几个设计：

- **消息带上发送所需的全部数据**（渠道、接收人、参数、模板快照）。发送服务消费时不用回表，接入服务在不在线都不影响它发送；模板在提交之后被改，也不影响已经在路上的通知。
- **发送服务自己的本地消息表 `send_outbox`。** 被限流或夜间屏蔽推迟的消息，人工补偿、超时重发的消息，都要「改发送记录的状态」和「写一条延迟投递的消息」两步，它们必须在同一个本地事务里，所以这张表必须归发送服务。
- **定时服务不写通知相关的表**，改成调用接入服务的发送接口，重复由 `biz_key` 唯一索引挡住。
- **链路查询由接入服务聚合**：自己的数据直接查，发送服务的数据通过内部接口去要。
- **清理由定时服务触发**，各服务删自己的表。

### 拆完多了什么代价

- **多了一层网关和几次网络调用。** 业务请求先到网关再转给服务；链路查询、定时服务提交提醒，都是一次服务之间的 HTTP 调用。压测量到网关这一跳的代价：单个请求多 4 毫秒左右，每秒受理的条数比绕过网关直接压接入服务少 6%；和单体版比整体低 4% 到 7%。接入服务本身不比单体版慢。和单体版同一天的对比见「压测结果」。
- **多了要运维的组件。** Nacos 做注册中心和配置中心，单机大约占 650 到 750 MB 内存；部署单元从一个变成四个，四个服务要配同一份签名密钥，日志和监控也是四份。
- **多了一类故障：对方不可用。** 单体里方法调用没有「对方挂了」这回事。对应的做法有三样：服务之间的调用都有超时（连接 1 秒、读 5 秒）；定时服务调接入服务有熔断（Sentinel：30 秒内失败 5 次就熔断 30 秒），熔断期间这一轮扫描直接结束，留到下一轮；链路查询拿不到发送服务的数据时返回已有的部分，并标明缺了哪部分。
- **实例下线有延迟。** 实例被强行结束时来不及从 Nacos 注销，最长要 15 秒才会被标成不健康；调用方还把实例列表缓存 5 秒。这段时间里别的服务还会往它发请求，结果是连接被拒绝，调用方按「对方暂时不可用」处理。
- **本地事务管不到跨服务的操作。** 见下一小节。

### 为什么不用 Seata

服务之间没有「必须同时改两边的表」的地方，所以不需要分布式事务：

| 操作 | 涉及的表 | 怎么保证一致 |
| --- | --- | --- |
| 受理通知 | `notify_request`、`outbox_message` | 都归接入服务，一个本地事务 |
| 消费一条消息 | `send_record`、`send_record_log` | 都归发送服务。失败靠 RocketMQ 重投，重复靠唯一索引和状态机 |
| 推迟、补偿一条消息 | `send_record`、`send_outbox` | 都归发送服务，一个本地事务 |
| 生成提醒 | `patent_fee`（定时服务）、`notify_request`（接入服务） | 不放进一个事务：调用接入服务的接口，失败了下一轮再生成，`biz_key` 唯一索引保证重复调用只生成一条 |

每张表只被一个服务拥有、只被那个服务的本地事务修改，服务之间靠「本地消息表 + MQ」传递，是最终一致的。Seata 的 AT 模式能跨服务保持强一致，代价是全局锁、一个额外的事务协调中心（它自己也可能出故障），以及每张表的写入都要经过它的代理。这里没有需要强一致的跨表操作，引不来对应的收益。

### 依赖版本

拆分本身没有换掉单体在用的库的版本。Spring Cloud Alibaba 的依赖管理会把 rocketmq-client、fastjson、guava 等几个库管成别的版本，父 POM 里把它们钉回了单体时的版本。把单体版的可执行 jar 和三个业务服务的运行时类路径逐个比对过，只有一处不同：`objenesis` 从 3.3 变成了 3.4（一个在运行时动态生成类的工具库；单体里是依赖解析时被测试框架的传递版本压成了 3.3，拆分后的服务里是 Redisson 自己声明的版本）。这个小版本号没有去动它。

新带进来的依赖都是微服务这一层要用的：Spring Cloud（网关、OpenFeign、客户端负载均衡）、Nacos 客户端、Sentinel（定时服务）、JWT 校验（nimbus-jose-jwt），以及后来加监控时的 Actuator、Micrometer 和 Prometheus 客户端。

拆分没有改变对外的保证：不丢、不重、重试、死信、频次去重、夜间屏蔽的行为和单体版一致，原有的六个故障注入场景在微服务架构下全部重跑过，见「故障注入」。

## 全链路追踪

`GET /notify/{requestId}/trace` 返回四部分：请求本身、接入服务写的 outbox 消息、发送服务写的延迟投递消息（`sendOutbox`）、每个接收人的发送记录和它完整的状态变更历史。前三部分里，前两部分在接入服务自己的库里直接查；后两部分归发送服务，接入服务通过内部接口向它要，再拼在一起返回。

发送服务暂时不可用时，接口照样返回接入服务自己的那一部分，取不到的部分是 `null`，并在 `missingParts` 里写明缺了什么（`records`、`sendOutbox`），不会整个报错。

```json
{
  "requestId": "f912c4d841e240439051486843d3077f",
  "bizKey": "readme-example-limited",
  "templateCode": "PATENT_FEE_DUE_SMS",
  "channel": "SMS",
  "receivers": ["13800000003"],
  "outbox": [
    {"id": 162574, "status": "SENT", "retryCount": 0}
  ],
  "sendOutbox": [
    {"id": 7986, "status": "SENT", "retryCount": 0},
    {"id": 7987, "status": "SENT", "retryCount": 0}
  ],
  "records": [
    {
      "id": 170833,
      "receiver": "13800000003",
      "status": "SUCCESS",
      "attempts": 1,
      "deferCount": 2,
      "failReason": "渠道限流（每 10000 毫秒最多 1 条），没有发送",
      "logs": [
        {"fromStatus": "", "toStatus": "PENDING", "detail": "第一次处理这条消息，创建发送记录"},
        {"fromStatus": "PENDING", "toStatus": "SENDING", "detail": "抢占成功，准备第 1 次调用渠道"},
        {"fromStatus": "SENDING", "toStatus": "PENDING", "detail": "第 1 次推迟：渠道限流（每 10000 毫秒最多 1 条），没有发送，2026-12-22 20:40:26 再重新投递"},
        {"fromStatus": "PENDING", "toStatus": "SENDING", "detail": "抢占成功，准备第 1 次调用渠道"},
        {"fromStatus": "SENDING", "toStatus": "PENDING", "detail": "第 2 次推迟：渠道限流（每 10000 毫秒最多 1 条），没有发送，2026-12-22 20:40:36 再重新投递"},
        {"fromStatus": "PENDING", "toStatus": "SENDING", "detail": "抢占成功，准备第 1 次调用渠道"},
        {"fromStatus": "SENDING", "toStatus": "SUCCESS", "detail": "发送成功"}
      ]
    }
  ],
  "missingParts": []
}
```

这是真实输出，只去掉了消息体和时间戳。能直接读出这条通知的来龙去脉：它被限流推迟了 2 次，但真正调用渠道只有 1 次，最终发送成功。每推迟一次，发送服务就在自己的 `send_outbox` 里写一条延迟投递的消息，所以 `sendOutbox` 里有 2 条；接入服务的 `outbox` 里始终只有 1 条。第 1 次推迟按最短等待时间（1 秒）排，回来时这个渠道的额度（10 秒 1 条）还没恢复，第 2 次就按配额的间隔排到了 10 秒之后。`send_record_log` 只追加不修改，记录改错了也能从头查。

## 测试

```bash
mvn test                    # 单元测试 + Testcontainers（真实的 MySQL 和 Redis）
mvn test -Dcompose=true     # 再加上真实 RocketMQ 链路：需要先 docker compose up -d，终端要能找到 docker 命令
```

跑 `-Dcompose=true` 之前先停掉平时启动的那几个服务。它们和测试里另起的实例在同一个消费组，会分走一部分消息；mock 短信的延迟、失败率和发送计数都是每个实例各记各的，对账就对不上了。链路测试还会在 Nacos 上改发送服务的配置，跑完恢复成 `docker/nacos/config/` 里的默认值，这期间别在控制台里留着手工改的值。

单元测试覆盖状态机的合法和非法转换、错误分类、模板渲染、退避和等待时间的边界（注入固定的随机源，不靠抽样）、夜间屏蔽的时间判断（用可以拨动的时钟）、配置的绑定与刷新、熔断的打开与恢复。集成测试用 Testcontainers 起真实的 MySQL 和 Redis；服务之间调用的 Feign 接口，在用例里是对着一个假的 HTTP 服务测的（`StubServer`），和线上用的是同一套编码器、解码器。

Testcontainers 起的 MySQL 时区跟着测试 JVM 走，用例跑之前会校验两边一致（见 `MySqlServer` 上的说明）。所以测试在哪个时区的机器上跑结果都一样。

每次 push 和 pull request，GitHub Actions 都会在一台干净的 Linux 机器上用 JDK 17 跑一遍 `mvn test`，配置见 [`.github/workflows/ci.yml`](.github/workflows/ci.yml)。依赖本机 compose 环境的链路测试在 CI 里不跑。

测试里的应用实例（包括测试另起的子进程）都关掉了夜间屏蔽和定时提醒。不关的话，晚上跑测试时通知会被推迟到第二天早上，用例全部超时。

### 故障注入

每个场景都走真实的 RocketMQ 链路，跑完都对账：发出的通知数等于 `SUCCESS + FAILED + DEAD + FILTERED` 的记录数，并且每条记录恰好被渠道发送了一次（到 Mailpit 里数邮件，或看 mock 短信的发送计数）。

| 场景 | 怎么制造 | 期望结果 | 对应的测试 |
| --- | --- | --- | --- |
| 写库后进程崩溃 | 另起一个应用进程，打开故障注入开关 `notify.fault.halt-after-tx-commit`：事务一提交进程就直接退出；转发器关着。连续三次 | 库里留下 3 条待投递的消息。关掉故障注入开关再启动一次，全部补发出去，每个接收人只收到 1 封 | `ProcessCrashComposeTest` |
| 投递 MQ 后、改状态前崩溃 | 打开故障注入点 `notify.fault.after-send-before-mark`，转发器在两步之间抛异常，事务回滚 | 同一条消息被反复投递，但只有一条 `SUCCESS` 的记录，只发出 1 封 | `IdempotencyComposeTest` |
| MQ 宕机 | `docker compose stop rocketmq-broker`，期间提交 20 条，再启动 | 接口照常受理；Broker 恢复后积压的消息全部发出 | `BrokerOutageComposeTest` |
| 渠道持续失败 | mock 短信失败率调到 100% | 重试耗尽后 `DEAD`；把失败率调回 0 并调补偿接口后 `SUCCESS`，接收人只收到 1 条 | `DeadLetterComposeTest` |
| 永久错误 | 收件人是 `not-an-email` | 不重试，直接 `FAILED`，原因写明地址不合法，6 秒后尝试次数仍是 1 | `PermanentErrorComposeTest` |
| 定时任务重复执行 | 另起第二个定时服务进程，两个进程在同一时刻各自调 `POST /admin/remind/scan` | 只生成 1 条提醒请求；没拿到锁的进程直接跳过 | `MultiInstanceRemindComposeTest` |

拆成微服务之后，多了一类故障：对方的服务不可用。下面几个场景是拆分之后补的，前三个在原来那六个之外，每一个都真的起了多个进程：

| 场景 | 怎么制造 | 期望结果 | 对应的测试 |
| --- | --- | --- | --- |
| 发送服务在发送途中被杀 | 一条短信已经进入发送、模拟供应商的回执已经写进库，这时强制结束发送服务进程 | 发送记录停在 `SENDING`。发送服务重启后，超时任务先核对回执，确认这条其实已经被受理，补记成 `SUCCESS`，不会再发一遍。回执只有 1 条 | `ReceiptCrashComposeTest` |
| 接入服务停了 | 停掉接入服务进程，反复触发提醒扫描 | 每次扫描很快返回「依赖的服务暂时不可用」；连续 5 次失败后熔断器打开，之后的扫描不再发起调用。接入服务恢复后，下一轮扫描把没提交的提醒补上，再扫一次不会重复 | `ApiOutageRemindComposeTest` |
| 积压过载 | 停掉 Broker，让接入服务的 outbox 越积越多 | 积压到阈值后，普通通知被拒绝（HTTP 429，`Retry-After: 5`），不写库；积压降下来后自动恢复受理，这期间已受理的消息照常补发，不丢不重 | `BacklogComposeTest` |
| 配置动态下发 | 起 2 个发送服务实例，在 Nacos 上把短信限流从每秒 20 条改成 2 条 | 两个实例都生效：各自读到的配置变了，也各自按新规则推迟过消息 | `NacosDynamicConfigComposeTest` |
| 网关 | 只连网关端口，访问四个服务的接口和 `/internal/**` | 按路径转到对应的服务，链路查询这种跨服务的调用也是通的；`/internal/**` 是 404 | `GatewayRoutingComposeTest` |

另外两个测试直接盯着实现细节，防止被改坏：`SendRecordFencingTest` 模拟「线程卡住、被重置重发、卡住的线程又回来改状态」，验证迟到的写入被拒绝；`OutboxRelayIsolationTest` 复现「转发器锁住一批行期间插入新行被挡住」，验证读已提交下不再被挡。

## 压测结果

数字都来自本机 Docker 环境：一台笔记本上同时跑应用、JMeter 和所有中间件，只能说明量级和相对关系。完整的环境、方法和数据见[压测报告](docs/load-test-report.md)。

下面是微服务版（经网关压接入服务）在 2026-12-22 的数字。当天把单体版（标签 `v1-monolith`）也在同样的条件下压了一遍作对照：两个版本都先持续压 5 分钟以上、结果丢弃，再正式量。这台机器上同一个场景两次运行能差 30% 以上，刚启动的几分钟还会明显偏慢，所以数字只在「同一天、同样的做法」之间可比。过程和更多样本见报告里的[「微服务版与单体版对比」](docs/load-test-report.md#微服务版与单体版对比)。

发送接口不限速地压，渠道限流关掉：

| 条件 | 微服务版 QPS | 接口延迟 P50 / P95 / P99 | 单体版同一天 QPS | 丢失 / 重复 |
| --- | --- | --- | --- | --- |
| 1 个并发，30 秒 | 34 | 27 / 37 / 44 毫秒 | 35 | 0 / 0 |
| 10 个并发，30 秒 | 142 | 65 / 90 / 107 毫秒 | 150 | 0 / 0 |
| 50 个并发，15 秒 | 274 | 167 / 262 / 338 毫秒 | 294 | 0 / 0 |

- **和单体版比，低 4% 到 7%。** 差的部分是网关这一跳：同一个接入服务，绕过网关直连是 151 QPS、每个请求 62 毫秒（单体版 150 QPS、63 毫秒），经网关是 142 QPS、67 毫秒。接入服务本身和单体版一样快。
- 按固定速率提交时，两个版本的端到端延迟没有差别：每秒 42 条时 P95 是 0.29 秒（单体版 0.31），每秒 67 条时是 0.54 秒（0.58）。
- 接口每秒能受理两百多条，但后台消费、发送这一段每秒只能处理七十九条到八十二条（受理条数除以「压测时长加排空耗时」，单体版一样）。提交得比这快，消息就在 outbox 和 MQ 里排队，端到端延迟随之变长：10 个并发那档，端到端 P50 是 14 秒。
- 短信渠道限流在 20 条每秒时，渠道每秒被调用的次数被压在 20 上下（单秒峰值 21）。
- **下游变慢时接口不受影响。** 把短信渠道的处理耗时调到 500 毫秒，接口是 204 QPS、P95 63 毫秒，和渠道正常时差不多；同样条件下的同步对照接口只有 18 QPS、P95 520 毫秒。
- 这一天微服务版一共压了 81 组，受理 148697 次，丢失 0、重复 0。
- 压测中发现并修掉了五个问题。单体版时的三个是转发器的事务挡住接口写入、数据库连接池太小、转发器扫描间隔太大；拆分之后又出现两个：服务之间不缓存实例列表，网关到上游的连接池太小。改前改后的对照都在报告里。

## 已知限制

- 站内信渠道没有实现，只做了邮件和 mock 短信。
- 短信是 mock 渠道，不接真实短信商。
- 应用刚启动时，第一条通知比之后的慢：全新环境里实测是 1.3 到 1.7 秒，之后只要不堆积，端到端延迟在半秒左右。
- 一条通知在消费时要提交 4 次事务。本机 Docker 环境下，消费、发送这一段持续每秒能处理八十条左右，单秒峰值 106 到 115 条（2026-12-22 稳定之后的测量，两个版本一样）；提交得比这快就会在 outbox 和 MQ 里排队，端到端延迟随之变长。12 月 10 日测出的每秒 123 条、峰值 160 多条，今天在单体版上也复现不出来，原因见压测报告。
- 旧版指数退避压测（大批量新策略尚待同环境复测，另见 [30 条链路对照](docs/load-test-report.md#限流重投小批量对照)）中，被限流推迟的消息要等退避时间到了才回来，这段时间配额是空着的。实测限 20 条每秒、积压 1400 多条时，实际每秒只发了 10.6 条，配额用了五成左右。
- 渠道正常时，异步接口的延迟并不比同步接口低，因为它要等事务提交落盘。异步换来的是下游变慢或出故障时接口不受影响，以及不丢、可重试、可追踪。
- 压测数字是单机本地压测，应用、JMeter 和所有中间件在同一台笔记本上，只能说明量级和各部分的相对关系。
- 服务的 JVM 时区必须和 MySQL 的时区一致，见「快速开始」。两边不一致时应用不会报错，但被推迟的消息会提前或推后几个小时投递，夜间屏蔽的时段也会算错。
- compose 里的 Nacos 默认没有开鉴权：本机 8848 端口上的接口谁都能读写配置、上下线实例。这和 MySQL 用 root/root 一样，只适合本地开发，对外部署时要打开。
- 实例被强行结束（`kill -9`、进程崩溃）时来不及从 Nacos 注销，最长要 15 秒才被标成不健康，调用方缓存的实例列表再晚最多 5 秒才更新，这期间别的服务还会往它发请求。正常关闭（`SIGTERM`）时会自己注销，这时只剩缓存的那最多 5 秒。
- `notify_request` 和 `sms_receipt` 目前没有清理，会一直增长。`send_record` 不删是有意的（查链路要用），这两张表是还没做。
- CI 只跑 `mvn test`，依赖本机 compose 环境的 15 个链路测试类要在本机手动跑。

## 设计问答

| 问题 | 看哪里 |
| --- | --- |
| 为什么用本地消息表？和 RocketMQ 事务消息比怎么样？ | 核心设计 1 |
| 为什么说是「至少一次」而不是「恰好一次」？ | 核心设计 1 的「代价」、核心设计 2 |
| 幂等键怎么设计？只用 Redis 去重行不行？ | 核心设计 2 |
| 消息卡在 `SENDING` 怎么办？卡住的线程回来覆盖结果怎么办？ | 核心设计 2、`SendRecordFencingTest` |
| 重试会不会把顺序打乱？消息堆积了怎么办？ | 核心设计 3、5 和已知限制 |
| 分布式锁已经保证单实例扫描，为什么还要唯一索引？ | 核心设计 4 |
| 拿不到令牌怎么办？被限流的消息算失败吗？ | 核心设计 5 |
| 频次去重怎么过期？计数和添加是不是原子的？重试会不会多算？ | 核心设计 5、`ChannelRuleIntegrationTest` |
| Redis 挂了怎么办，放行还是拒绝？ | 核心设计 6 |
| Outbox 转发器为什么不会挡住写入？ | 核心设计 1、`OutboxRelayIsolationTest` |
| outbox 表和日志表越来越大怎么办？清理的时候会不会影响投递？ | 核心设计 7 |
| 为什么拆成微服务？拆完多了什么代价？ | 从单体到微服务的演进 |
| 服务边界按什么划的？为什么不按技术分层拆？ | 从单体到微服务的演进「怎么拆」、`DataOwnershipTest` |
| 服务之间为什么不用分布式事务（Seata）？ | 从单体到微服务的演进「为什么不用 Seata」 |
| 对方的服务挂了、卡住了怎么办？ | 从单体到微服务的演进「拆完多了什么代价」、`NotifyApiCircuitBreakerTest`、`ApiOutageRemindComposeTest` |
| 发送服务拿不到数据时，链路查询返回什么？ | 全链路追踪、`NotifyTraceApiTest` |
| 限流、夜间屏蔽的配置怎么在运行时改？多个实例怎么保持一致？ | 快速开始（Nacos）、`DynamicConfigTest`、`NacosDynamicConfigComposeTest` |
| 管理接口怎么鉴权？令牌被冒用怎么办？ | 身份与权限 |

## 渠道回执与人工核查

新库由初始化脚本建表。已有数据库需在升级 Sender 前使用管理账号执行 [04_sms_receipt.sql](sql/04_sms_receipt.sql)，脚本可重复执行。先停旧版消费者并核查历史 SENDING，旧数据无法补造回执。Docker 已有数据卷不会自动执行新脚本。

- 模拟短信使用 request_id 与 record_id 的联合主键。独立事务写入 sms_receipt 代表模拟供应商受理，重复请求只记一次。Sender 账号只有查询和插入权限。回执不随日志清理，需保留至所有重投窗口结束。同步对照接口没有发送记录，不参与此机制。
- 已受理的短信在回写中断后可由超时任务直接确认，无需请求 API。内存计数只统计当前进程的调用。真实供应商接入时需要对方提供幂等键和可查询受理凭证，本地回执无法证明外部手机实际收到短信。
- SMTP 连接明确被拒绝时允许重试。其他 MailSendException、邮件发送中超时或处于发送中收到死信时，标记 UNKNOWN，停止自动重发。用链路查询取得记录 ID 和 attempts，结合邮件服务器日志核实。监控指标为 notify_sender_records_unknown。
- 核查接口默认关闭。只在已隔离、受控的管理环境设置 NOTIFY_REVIEW_ENABLED=true。向 POST /admin/records/{id}/resolve?attempt=1&accepted=true 提交 text/plain 正文，写入 1 到 300 字的核查依据。确认已受理转 SUCCESS，确认未受理用 accepted=false 转 DEAD，再按需单独调用 retry。证据不足时保留 UNKNOWN。旧尝试号或重复核查返回 409。

## 消息积压与过载保护

API 定时采样三路积压。请求线程只在查到模板后读取本机快照，无需同步调用 MQ 或 Sender。默认每路达到 10,000 条时暂停普通通知，降至 5,000 条或以下才解除该路保护。所有触发保护的有效信号都解除后恢复受理。阈值为初始配置，需要结合实际消费速度和可接受的延迟调整。

| 来源 | 计数范围 |
| --- | --- |
| api | outbox_message 的 NEW 行，包括投递失败后正在退避的消息 |
| mq | 主 Topic 各队列 Broker 最大偏移与消费组提交偏移的正差之和，含尚未提交偏移的在途消息，不包含重试和死信 Topic |
| sender | send_outbox 已到投递时间的 NEW 行，排除未到期的计划重投 |

三路独立判断，不相加。每个 API 实例启动三个后台采样任务，每次完成后间隔 5 秒。Sender 使用已有的 15 秒数据库快照。某一路连续 45 秒未取得有效新采样时，该路放行并标记失效，其他信号继续生效。启动时尚无数据也会放行。按实例采样存在延迟，水位不是硬容量上限。

普通请求过载时返回 HTTP 429 和 `Retry-After: 5`，本次不写通知请求和 Outbox。调用方应保留原 bizKey，至少等待 5 秒并增加随机退避。过载判断早于唯一键检查，重复请求也可能先收到 429。紧急模板由数据库 urgent 字段标识，只享受受理优先，仍走同一队列和渠道限流。已受理消息的转发、消费和补偿继续运行。

API 环境变量为 `NOTIFY_GUARD_HIGH`、`NOTIFY_GUARD_LOW`、`NOTIFY_GUARD_ENABLED`。要求 0 ≤ low < high。设置 enabled=false 仅监控。MQ 消费组默认 notify_consumer_group，若自定义请让 API 与 Sender 的 `notify.consumer-group` 一致。API 使用现有 RocketMQ 客户端的 Broker 统计接口，需要相应读权限。

[API 大盘](http://127.0.0.1:13000/d/notify-api) 下半部分展示积压、采样有效性、保护状态及每秒拒绝数。Prometheus 对暂停超过 10 秒、采样失效超过 1 分钟分别告警。测试环境运行 `pwsh -NoProfile -File docker/monitoring/verify.ps1` 包含 Broker 停机与保护恢复验证。

## 性能优化

见[六阶段计划与基准数据](docs/optimization-plan.md)。API 和 Sender 的 MyBatis 日志默认 INFO，排查 SQL 时可临时设置环境变量 `NOTIFY_SQL_LOG_LEVEL=DEBUG`，注意 SQL 参数可能含接收人信息。

单实例 API 启动前设置 `API_METRICS_PORT=19101`，多实例分别指定独立端口。访问 [API 性能大盘](http://127.0.0.1:13000/d/notify-api) 查看发送接口速率、服务端 P95、连接等待、堆内存和进程 CPU。管理端口只绑定本机，默认随机分配。API 每 2 秒采样，短时峰值可能漏采。

使用下方隔离环境的前提条件，先启动监控，再执行 `pwsh -NoProfile -File docker/monitoring/verify.ps1 -SqlBenchmark`。脚本先跑 DEBUG 再跑 INFO，各 3 轮，日志位于 target 目录。常规故障验证使用随机 API 管理端口，避免多个 API 进程抢占端口。

### API 批次与连接池对照

使用上面的监控环境和下方隔离测试条件。在仓库根目录执行以下命令。默认只修改 API 的两个参数，Sender 配置不变。汇总依赖 Python 3.9+ 和运行中的本机 Prometheus，请在监控数据保留期内执行。

```powershell
pwsh -NoProfile -File docker/monitoring/verify.ps1 -PoolBenchmark
$sample = Get-ChildItem target/notify-verify-*-db.tsv | Sort-Object LastWriteTime -Descending | Select-Object -First 1
python docker/monitoring/summarize-pool.py $sample.FullName target/pool-results.csv
```

单独启动 API 时可用 `NOTIFY_API_BATCH_SIZE` 设置每次领取上限，用 `NOTIFY_API_POOL_SIZE` 设置 HikariCP 最大连接数。单组 CSV 中的 group 字段是三轮共用的数据，不应重复求和。

## Sender 监控

### 本地 Grafana 与验证

在仓库根目录运行以下命令。监控使用独立的 Compose 项目，默认只在本机提供只读访问。使用 Docker Desktop 的 host.docker.internal 采集宿主机 Sender。

```powershell
docker compose -f docker/monitoring/compose.yml up -d
$env:SENDER_METRICS_PORT = '19102'
```

在上述终端启动单个 Sender，或运行下方的隔离测试。打开 [Grafana 发送服务大盘](http://127.0.0.1:13000/d/notify-sender) 查看状态、速率和积压。在 [Prometheus 目标](http://127.0.0.1:19090/targets) 核对 up，在 [告警页](http://127.0.0.1:19090/alerts) 查看离线、快照过期、死信和逾期告警。规则仅在本地评估，未配置外部通知。Prometheus 每 5 秒采集一次，数据库快照默认每 15 秒刷新，短峰值可能落在两次刷新之间。

以下命令会创建新的临时业务环境，写入测试配置、启停测试 Broker、强制退出测试 API，最后删除该次创建的容器和数据卷。使用独立的本地开发环境，确保默认端口空闲、无 .env 和外部服务地址覆盖。需要 Docker Desktop、PowerShell 7、Maven 和 JDK 17 或更高版本。

```powershell
pwsh -NoProfile -File docker/monitoring/verify.ps1
```

测试结束时 Sender 随测试进程停止，离线告警会触发。选择测试时间段可回看历史数据。停止监控并保留历史用 `docker compose -f docker/monitoring/compose.yml down`。详见[实测记录](docs/verification-1213.md)。

### 指标查询

启动发送服务前设置环境变量 `SENDER_METRICS_PORT=19102`，同机部署多个实例时分别指定不同端口。默认随机分配管理端口，绑定 127.0.0.1。业务端口和网关无需开放管理路由。

本机访问 [健康检查](http://127.0.0.1:19102/actuator/health) 和 [Prometheus 指标](http://127.0.0.1:19102/actuator/prometheus)。在同一主机运行 Prometheus 时可以参考 [抓取配置](docs/prometheus-sender.yml)。容器内的 127.0.0.1 指向容器自身。

| PromQL | 用途 |
| --- | --- |
| `sum(rate(notify_sender_transitions_total{to="SUCCESS"}[5m]))` | 每秒进入成功状态的记录数 |
| `sum(rate(notify_sender_transitions_total{to="DEAD"}[5m]))` | 每秒新增死信记录数 |
| `max(notify_sender_records_dead)` | 当前等待人工核查的死信记录数 |
| `max(notify_sender_outbox_ready)` | 已到投递时间的发送侧 Outbox 消息数 |
| `max(notify_sender_outbox_delayed)` | 计划将来投递的消息数 |
| `max(notify_sender_outbox_overdue_seconds)` | 最早到期消息已等待的秒数 |
| `time() - notify_sender_snapshot_timestamp_seconds > 60` | 每个实例的数据库快照超过一分钟未更新 |

状态计数在事务提交后增加，重启会清零，首次状态用 NEW 表示。进入 PENDING 的原因包括首次建档、限流和重试，不能直接当作发送失败数。数据库快照默认每 15 秒刷新一次，可通过 `notify.metrics.refresh-ms` 调整。共享同一数据库的多个实例读取相同存量，按库取最大值，避免重复求和。此处的积压仅覆盖 send_outbox，API 的 outbox_message 和 RocketMQ 消费积压需分别监测。快照告警应搭配 `up{job="notify-sender"} == 0` 发现抓取失败。
