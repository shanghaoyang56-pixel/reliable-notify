# 压测

在受信的本地终端用已配置的密钥签发短期 ADMIN 令牌。JMeter 和辅助脚本从环境读取，15 分钟内有效；要连着跑好几组的话，每组开始前重新签一个。

    $env:NOTIFY_TOKEN = python tools/notify_token.py ADMIN --subject local-load

用 JMeter 压发送接口，再对账。结论和数字见 [`docs/load-test-report.md`](../docs/load-test-report.md)，这里只讲怎么复现。

## 准备

1. 装 JMeter 5.6.3（解压即用），设置环境变量 `JMETER_HOME` 指向安装目录。
2. 启动中间件：`docker compose up -d`。
3. 按 README「快速开始」启动四个服务（网关、接入、发送、定时），入口是网关的 9100 端口。启动参数和环境变量与那里相同。
4. 需要 Python 3（只用标准库）和 docker 命令。**不要在跑 `mvn test -Dcompose=true` 的同时压测**，两边用的是同一套环境。

压测期间关掉夜间屏蔽和提醒任务，免得压测的时间点影响结果：发送服务带 `--notify.quiet-hours.enabled=false` 启动，定时服务带 `--notify.remind.cron=-` 启动（启动参数优先于 Nacos 上的配置）。要压同步对照接口的话，再给发送服务加上 `--notify.compare.sync-endpoint-enabled=true`。发送服务只起一个实例：脚本通过网关调配置接口来确认「配置已经生效」，网关每次只把请求转给其中一个实例，实例多了就确认不全。

渠道限流和 mock 短信的耗时改在 Nacos 上（`notify-sender.yaml`），脚本发布之后会等发送服务报告新配置生效了再开始压，压完等消息全部发完再恢复。

## 跑一组

```bash
# 异步接口，邮件渠道，50 个并发，不限速，压 60 秒
python jmeter/run.py --name async-email-50 --template PATENT_FEE_DUE_EMAIL --threads 50 --duration 60

# 控制提交速率：10 个并发、目标每秒 100 条，用来量端到端延迟
python jmeter/run.py --name async-sms-100 --template PATENT_FEE_DUE_SMS --threads 10 --tps 100

# 关掉渠道限流再压一遍，对比渠道每秒最多被调用多少次
python jmeter/run.py --name async-sms-nolimit --template PATENT_FEE_DUE_SMS --threads 10 --tps 100 --rate-limit off

# 同步对照接口
python jmeter/run.py --name sync-sms --path /notify/send-sync --template PATENT_FEE_DUE_SMS --threads 10

# 下游渠道变慢：mock 短信每条要处理 500 毫秒。同步接口和异步接口各跑一遍，对比接口的表现
python jmeter/run.py --name sync-sms-slow --path /notify/send-sync --template PATENT_FEE_DUE_SMS --threads 10 --sms-delay 500
python jmeter/run.py --name async-sms-slow --template PATENT_FEE_DUE_SMS --threads 10 --sms-delay 500 --rate-limit off
```

常用参数：

| 参数 | 含义 |
| --- | --- |
| `--path` | `/notify/send`（异步，默认）或 `/notify/send-sync`（同步对照） |
| `--template` | 模板编码，`PATENT_FEE_DUE_EMAIL` 走邮件，`PATENT_FEE_DUE_SMS` 走 mock 短信 |
| `--threads` `--duration` `--ramp` | 并发线程数、持续秒数、线程启动的秒数 |
| `--tps` | 目标提交速率（条/秒），`0` 表示不限速 |
| `--rate-limit off` | 压测期间关掉渠道限流，等这一组的消息全部发完再恢复 |
| `--sms-delay` | 压测期间把 mock 短信的处理耗时改成多少毫秒，模拟下游渠道变慢，跑完恢复 |
| `--port` | 压哪个端口，默认是网关的 9100 |
| `--admin-port` | 管理接口在哪个端口，默认和 `--port` 相同。绕过网关直接压接入服务时（`--port 9101`），管理接口在发送服务上，要写 `--admin-port 9102` |
| `--note` | 备注，写进结果 |

## 和单体版对比

单体版在标签 `v1-monolith` 里，用它自己带的这份脚本压（那一版还没有网关和令牌，改配置走的是 `PUT /admin/*/config`）。同一个 compose 环境就能跑，不用另外起中间件，但**不能和微服务版同时跑**：两边用的是同一个消费组。

```powershell
git worktree add ..\reliable-notify-v1 v1-monolith      # 在仓库根目录执行，把单体版检出到旁边的目录
mvn -DskipTests package -f ..\reliable-notify-v1\pom.xml
java -jar ..\reliable-notify-v1\target\reliable-notify-0.1.0-SNAPSHOT.jar `
  --spring.datasource.username=root --spring.datasource.password=root `
  --notify.quiet-hours.enabled=false --notify.remind.cron=-
```

单体版的数据库账号 `notify` 在现在的初始化脚本里已经没有了（拆分后每个服务一个账号），所以这里直接用 root。启动之后在 `..\reliable-notify-v1` 目录下执行它的 `jmeter\run.py`，参数和微服务版一模一样。

**怎么比才靠得住。** 这台开发机上同一个场景两次运行的差别能到 30% 以上：一次请求的时间主要是等数据库提交落盘，磁盘一忙整个数字就变；机器上别的程序跑测试也会带偏。刚启动的几分钟还明显偏慢，微服务版偏得更多：这台机器内存超卖，Docker 虚拟机的内存大部分被换到了页面文件，数据库的热页要靠负载慢慢换回来。12 月 22 日那次的对比是这样做的：

1. 两个版本交替跑，各跑几轮（每一轮之前都把另一个版本停掉、自己重新启动）。
2. 每一轮先压一组 20 秒的，结果丢弃。`run.py` 自带的预热只发一条请求，刚启动的前几十秒仍然明显偏慢。
3. 报告里每一档列出各轮的样本，不取最好的一次。
4. 要拿来做结论的那一遍，每个版本先持续压 5 分钟以上，全部丢弃，再正式跑（报告里叫「稳定下来的对比」）。
5. 压同步对照接口的那几组带 `--path /notify/send-sync`。在 Git Bash 里要先执行 `export MSYS_NO_PATHCONV=1`，否则这个参数会被自动改写成一个 Windows 路径（前面被加上 Git 的安装目录），请求全部失败。PowerShell 里没有这个问题。

对比的结果见[压测报告](../docs/load-test-report.md#微服务版与单体版对比)。

## 每组压测做了什么

0. **预热**：先发一条通知，等它发送成功之后才开始计时。应用刚启动时第一条消息明显更慢，类要现加载、JIT 还没热身；要是应用抢在预建 Topic 的容器跑完之前启动，消费者还要多等二十多秒才开始消费。不预热的话，这些等待会算进最早的一批消息里。
1. JMeter 按 `notify-send.jmx` 压接口。每个请求的业务键和接收人都不重复，否则会被唯一索引或频次去重拦下，测出来的吞吐就失真了。短信的手机号里带了这一组的启动时刻，所以组和组之间也不重复。
2. 等这一组提交的通知全部到终态。
3. 对账，任何一项不为 0 脚本都以非 0 退出：
   - **丢失**：接口受理的条数减去库里 `notify_request` 的条数。
   - **重复**：`SUCCESS` 的记录数减去渠道实际收到的条数。短信数的是 mock 渠道的发送计数，邮件看 Mailpit 通过 SMTP 收下了多少封。
4. 从数据库算端到端延迟：发送成功那一行日志的时间减去请求落库的时间，两列都精确到毫秒。

注意「受理条数」和「`SUCCESS` 条数」不一定相等：短信模板有频次去重，接收人重复的话多出来的会被标成 `FILTERED`，这属于正常结果，结果文件里 `states` 字段能看到。

## 输出

结果写在 `jmeter/results/`（不提交）：`<名字>.jtl` 是 JMeter 的原始结果，`<名字>.json` 是对账后的全部数字。终端会把 JSON 打印一遍。
