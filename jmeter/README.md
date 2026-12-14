# 压测

在受信的本地终端用已配置的密钥签发短期 ADMIN 令牌。JMeter 和辅助脚本从环境读取，15 分钟内有效。

    $env:NOTIFY_TOKEN = python tools/notify_token.py ADMIN --subject local-load

用 JMeter 压发送接口，再对账。结论和数字见 [`docs/load-test-report.md`](../docs/load-test-report.md)，这里只讲怎么复现。

## 准备

1. 装 JMeter 5.6.3（解压即用），设置环境变量 `JMETER_HOME` 指向安装目录。
2. 启动中间件：`docker compose up -d`。
3. 启动应用。关掉夜间屏蔽和提醒任务，免得压测的时间点影响结果；要压同步对照接口的话再把对照接口打开：

   ```bash
   mvn spring-boot:run "-Dspring-boot.run.arguments=--notify.quiet-hours.enabled=false --notify.remind.cron=- --notify.compare.sync-endpoint-enabled=true"
   ```

4. 需要 Python 3（只用标准库）和 docker 命令。**不要在跑 `mvn test -Dcompose=true` 的同时压测**，两边用的是同一套环境。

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
| `--note` | 备注，写进结果 |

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
