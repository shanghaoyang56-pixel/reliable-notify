#!/bin/sh
# 预建应用用到的 Topic。docker-compose.yml 里的 rocketmq-topic-init 服务会在环境启动时执行一次这个脚本
#
# 为什么要预建：Broker 是全新的时候 Topic 还不存在，要等第一条消息发出去才会自动创建。
# 而消费者在应用启动时已经查过一次路由了，查不到就要等下一次路由刷新（30 秒一次）和重新负载（20 秒一次）
# 之后才开始消费。实测全新环境里启动应用后立刻提交一条通知，从提交到发送成功要 21 秒多。
# Topic 提前建好，消费者一启动就能查到路由，第一条通知立刻被处理
#
# 建三个 Topic：
#   notify-send-topic               应用投递通知用的主 Topic
#   %RETRY%notify_consumer_group    消费重试用的 Topic。RocketMQ 按消费组名起名，消费失败的消息先回到这里，再重新投递
#   %DLQ%notify_consumer_group      死信 Topic。重试耗尽的消息进这里，由死信消费者处理
# 后两个不建的话，第一次消费重试、第一条死信在全新环境里同样要多等几十秒。
# Topic 名和消费组名要和 application.yml 里的 notify.topic、notify.consumer-group 保持一致
# 队列数和 Broker 自动创建时一样：主 Topic 4 个，重试和死信各 1 个
#
# 连 Broker 用的是 compose 里的服务名和端口，不是集群名：Broker 把自己登记成了 127.0.0.1
# （应用在宿主机上，见 broker.conf 里的 brokerIP1），从别的容器里连不上这个地址

NAMESRV_ADDR="rocketmq-namesrv:9876"
BROKER_HOST="rocketmq-broker"
BROKER_PORT="10911"
BROKER_ADDR="$BROKER_HOST:$BROKER_PORT"
MQADMIN="/home/rocketmq/rocketmq-5.3.2/bin/mqadmin"
MAX_ATTEMPTS=30

MAIN_TOPIC='notify-send-topic'
RETRY_TOPIC='%RETRY%notify_consumer_group'
DLQ_TOPIC='%DLQ%notify_consumer_group'

# mqadmin 失败时不返回非 0 的退出码，只在输出里打印一段带异常堆栈的信息。
# 所以不能看退出码，要看输出里有没有「success.」
create_topic() {
    output=$("$MQADMIN" updateTopic -n "$NAMESRV_ADDR" -b "$BROKER_ADDR" -t "$1" -r "$2" -w "$3" 2>&1)
    case "$output" in
        *"success."*) return 0 ;;
        *) return 1 ;;
    esac
}

# 建一个 Topic，失败就重试。重复建同一个 Topic 只是覆盖配置，没有副作用
# 参数：Topic 名、读队列数、写队列数
ensure_topic() {
    attempt=1
    until create_topic "$1" "$2" "$3"; do
        if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
            echo "预建 Topic 失败：$1（试了 $attempt 次）。检查 rocketmq-namesrv 和 rocketmq-broker 是否正常" >&2
            return 1
        fi
        echo "建 Topic 失败，1 秒后重试：$1（第 $attempt 次）"
        attempt=$((attempt + 1))
        sleep 1
    done
}

# 消费者是从 NameServer 查 Topic 的路由的。Broker 上建好了、NameServer 还没拿到路由的话，对消费者来说等于没建。
# 所以最后到 NameServer 上确认一遍，参数是要检查的 Topic 名
all_routes_visible() {
    topics=$("$MQADMIN" topicList -n "$NAMESRV_ADDR" 2>/dev/null)
    for topic in "$@"; do
        echo "$topics" | grep -q -x -F "$topic" || return 1
    done
    return 0
}

# 1. 等 Broker 的监听端口打开。这个容器和 Broker 同时启动，用 bash 自带的 /dev/tcp 每秒探一次，
#    比启动一个 mqadmin 进程过去才发现连不上要快
attempt=1
until timeout 1 bash -c "</dev/tcp/$BROKER_HOST/$BROKER_PORT" 2>/dev/null; do
    if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
        echo "等了 $attempt 次，Broker 的 $BROKER_PORT 端口一直没有打开。检查 rocketmq-broker 是否正常" >&2
        exit 1
    fi
    attempt=$((attempt + 1))
    sleep 1
done

# 2. 建 Topic。主 Topic 排在第一个：它决定第一条通知能不能被及时消费
ensure_topic "$MAIN_TOPIC" 4 4 || exit 1
echo "已创建 Topic：$MAIN_TOPIC"
ensure_topic "$RETRY_TOPIC" 1 1 || exit 1
echo "已创建 Topic：$RETRY_TOPIC"
ensure_topic "$DLQ_TOPIC" 1 1 || exit 1
echo "已创建 Topic：$DLQ_TOPIC"

# 3. 到 NameServer 上确认三个 Topic 的路由都查得到
attempt=1
until all_routes_visible "$MAIN_TOPIC" "$RETRY_TOPIC" "$DLQ_TOPIC"; do
    if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
        echo "Topic 已经建好，但 NameServer 上一直查不到它们的路由（试了 $attempt 次）。检查 rocketmq-namesrv 是否正常" >&2
        exit 1
    fi
    echo "NameServer 上还查不到 Topic 的路由，1 秒后重试（第 $attempt 次）"
    attempt=$((attempt + 1))
    sleep 1
done
