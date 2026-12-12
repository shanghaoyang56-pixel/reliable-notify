#!/bin/sh
# 把 docker/nacos/config/ 下的默认配置发布到 Nacos 配置中心。docker-compose.yml 里的 nacos-config-init 服务会在环境启动时执行一次这个脚本
#
# 为什么要发布：发送服务的渠道限流、夜间屏蔽、mock 短信配置改由 Nacos 下发，application.yml 里不再写具体取值
# （那样才能做到「Nacos 里是什么，生效的就是什么」，例如取消某个渠道的限流）。全新环境里 Nacos 是空的，所以要有人把默认值放进去
#
# 只在 Nacos 里还没有这份配置时才发布。之后在控制台里改过的值，不会被下一次 docker compose up 覆盖回去。
# 想恢复默认值：把 docker/nacos/config/ 下对应文件的内容重新发布到控制台（dataId 就是文件名，分组 DEFAULT_GROUP）
#
# 用的是 Nacos 的 v1 配置接口。Nacos 3.x 已经把它标成废弃，但在 3.0.3 里仍然可用；新的 v3 管理接口要管理员登录后的令牌，
# 而这个版本的管理员密码得在控制台里第一次打开时设置，没法自动化。compose 里把镜像版本钉在了 v3.0.3，升级 Nacos 时要重新确认这个接口还能用。
# 和它配套的还有「写入后不是立刻能读到」：发布之后要回读确认，所以下面的发布函数会一直等到读回来的内容和文件一致
#
# 环境变量：NACOS_SERVER   Nacos 的地址，默认是 compose 里的服务名

NACOS_SERVER="${NACOS_SERVER:-http://nacos:8848}"
GROUP="DEFAULT_GROUP"
MAX_ATTEMPTS=40

# 读一份配置。存在时输出内容、返回 0；不存在时返回 1。参数：dataId
read_config() {
    curl -s -f "$NACOS_SERVER/nacos/v1/cs/configs?dataId=$1&group=$GROUP" 2>/dev/null
}

# 发布一份配置并回读确认。参数：dataId、文件路径
publish_config() {
    data_id="$1"
    file="$2"
    if ! curl -s -f -o /dev/null -X POST "$NACOS_SERVER/nacos/v1/cs/configs" \
            --data-urlencode "content@$file" -d "dataId=$data_id" -d "group=$GROUP" -d "type=yaml"; then
        echo "发布 $data_id 失败。检查 nacos 是否正常" >&2
        return 1
    fi
    attempt=1
    until [ "$(read_config "$data_id")" = "$(cat "$file")" ]; do
        if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
            echo "发布了 $data_id，但回读到的内容和文件不一致（试了 $attempt 次）" >&2
            return 1
        fi
        attempt=$((attempt + 1))
        sleep 0.5
    done
    echo "已发布配置：$data_id"
}

status=0
for file in /config/*; do
    [ -f "$file" ] || continue
    data_id="$(basename "$file")"
    if read_config "$data_id" >/dev/null; then
        echo "配置已存在，保持不变：$data_id"
        continue
    fi
    publish_config "$data_id" "$file" || status=1
done
exit $status
