#!/usr/bin/env python3
"""
跑一组压测，然后对账。

依赖：Python 3 标准库、JMeter（用环境变量 JMETER_HOME 指定安装目录，或者 jmeter 在 PATH 上）、
docker compose 里的 MySQL（通过 docker exec 查询）和 Nacos、一套正在运行的服务（网关、接入服务、发送服务）。

用法示例：
    python jmeter/run.py --name async-email --template PATENT_FEE_DUE_EMAIL --threads 50 --duration 60
    python jmeter/run.py --name async-sms-100 --template PATENT_FEE_DUE_SMS --threads 10 --tps 100
    python jmeter/run.py --name sync-sms --path /notify/send-sync --template PATENT_FEE_DUE_SMS --threads 20

压测之前的准备：
    1. docker compose up -d
    2. 启动服务（四个服务各开一个终端，入口是网关的 9100 端口）：
         java -jar notify-gateway/target/notify-gateway-0.1.0-SNAPSHOT.jar
         java -jar notify-api/target/notify-api-0.1.0-SNAPSHOT.jar
         java -jar notify-sender/target/notify-sender-0.1.0-SNAPSHOT.jar --notify.quiet-hours.enabled=false
       启动参数优先于 Nacos 上的配置，所以夜间屏蔽、提醒任务照原来那样用启动参数关掉；要压同步对照接口的话，
       再给发送服务加上 --notify.compare.sync-endpoint-enabled=true
    3. 发送服务只起一个实例。这个脚本是通过网关调配置接口来确认「配置已经生效」的，网关每次只把请求转给其中一个实例，
       实例多了就确认不全
       注意不要在跑测试（mvn test -Dcompose=true）的同时压测，两边会用同一套环境。

每组压测会做三件事：
    1. 用 JMeter 按 -J 传进去的参数压接口，得到接口的吞吐和延迟
    2. 等这一组提交的通知全部到终态
    3. 对账：受理了多少条、丢了多少、有没有哪条被发送超过一次，再从数据库算出端到端延迟

压测期间临时改的配置（渠道限流、mock 短信的耗时）改的是 Nacos 上发送服务的配置（notify-sender.yaml），
和在控制台里改是同一回事：改完 Nacos 推给发送服务，不用重启
"""
import argparse
import csv
import json
import math
import os
import random
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import ExitStack, contextmanager

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT_DIR = os.path.dirname(HERE)
RESULTS_DIR = os.path.join(HERE, "results")
ASYNC_PATH = "/notify/send"

# 发送服务在 Nacos 上的配置，和服务里的 spring.config.import 一致。Nacos 上还没有这份配置时，以仓库里的这个文件为准
SENDER_CONFIG = "notify-sender.yaml"
SENDER_CONFIG_FILE = os.path.join(ROOT_DIR, "docker", "nacos", "config", SENDER_CONFIG)
NACOS_GROUP = "DEFAULT_GROUP"

# 不走系统代理：压的是本机
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def http(method, url, body=None):
    """调一个接口。响应是 JSON 就返回解析后的对象，是纯文本（例如 Mailpit 的清空接口）就原样返回"""
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    request = urllib.request.Request(url, data=data, method=method,
                                     headers={"Content-Type": "application/json;charset=UTF-8"})
    if urllib.parse.urlsplit(url).path.startswith(("/notify/", "/admin/")):
        token = os.getenv("NOTIFY_TOKEN")
        if not token:
            raise RuntimeError("请为本地压测设置短期 ADMIN 令牌 NOTIFY_TOKEN")
        request.add_header("Authorization", "Bearer " + token)
    with OPENER.open(request, timeout=60) as response:
        raw = response.read()
    if not raw:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except ValueError:
        return raw.decode("utf-8", "replace")


def mysql(sql, container):
    """在 compose 的 MySQL 容器里执行一条查询，返回按行、按列拆开的结果"""
    result = subprocess.run(
        ["docker", "exec", container, "mysql", "-uroot", "-proot",
         "--default-character-set=utf8mb4", "-N", "-e", sql],
        capture_output=True)
    if result.returncode != 0:
        raise RuntimeError("SQL 执行失败：" + result.stderr.decode("utf-8", "replace"))
    text = result.stdout.decode("utf-8", "replace").strip()
    return [line.split("\t") for line in text.splitlines()] if text else []


def mailpit_accepted(base_url):
    """Mailpit 启动以来通过 SMTP 收下的邮件数。它只保留最新的 500 封，所以不能到收件箱里数"""
    return http("GET", base_url + "/api/v1/info")["RuntimeStats"]["SMTPAccepted"]


# ---------------------------------------------------------------------------
# 改发送服务的配置：在 Nacos 上发布，再等发送服务生效
# ---------------------------------------------------------------------------


def env_file_value(key, default):
    """仓库根目录的 .env 里的一项。没有这个文件、或者里面没有这一项，就用默认值"""
    try:
        with open(os.path.join(ROOT_DIR, ".env"), encoding="utf-8") as env_file:
            for line in env_file:
                name, _, value = line.strip().partition("=")
                if name == key and value:
                    return value
    except OSError:
        pass
    return default


NACOS_BASE = "http://" + env_file_value("NACOS_ADDR", "127.0.0.1:8848") + "/nacos"


def nacos_get_config(data_id):
    """Nacos 上的一份配置的内容；这份配置还没发布过时返回 None"""
    query = urllib.parse.urlencode({"dataId": data_id, "groupName": NACOS_GROUP})
    try:
        result = http("GET", NACOS_BASE + "/v3/client/cs/config?" + query)
    except urllib.error.URLError as ex:
        raise SystemExit("连不上 Nacos（" + NACOS_BASE + "），先 docker compose up -d。原因：" + str(ex))
    return result["data"]["content"] if result.get("code") == 0 else None


def nacos_publish_config(data_id, content):
    """
    发布一份配置，等 Nacos 能读回同样的内容才算发布完成（写入之后要过一小会儿才读得到）。

    用的是 Nacos 的 v1 配置接口，理由见 docker/nacos/push-configs.sh
    """
    form = urllib.parse.urlencode({
        "dataId": data_id, "group": NACOS_GROUP, "type": "yaml", "content": content}).encode("utf-8")
    request = urllib.request.Request(NACOS_BASE + "/v1/cs/configs", data=form, method="POST",
                                     headers={"Content-Type": "application/x-www-form-urlencoded"})
    with OPENER.open(request, timeout=60) as response:
        if response.read().decode("utf-8").strip() != "true":
            raise SystemExit("Nacos 没有接受这份配置：" + data_id)
    deadline = time.time() + 30
    published = nacos_get_config(data_id)
    while published is None or published.strip() != content.strip():
        if time.time() > deadline:
            raise SystemExit("发布了配置 " + data_id + "，30 秒后读回来的还是旧的内容")
        time.sleep(0.2)
        published = nacos_get_config(data_id)


def set_yaml_scalar(text, dotted_key, value):
    """
    把一份 YAML 里某个键的值换掉，其余的行（包括注释）原样保留。dotted_key 例如 notify.rate-limit.enabled。

    只认一层一层缩进写下来的写法（仓库里的默认配置就是这种），认不出花括号连写的
    """
    keys = dotted_key.split(".")
    lines = text.split("\n")
    start, parent_indent, found = 0, -1, -1
    for key in keys:
        found, child_indent = -1, None
        index = start
        while index < len(lines):
            line = lines[index]
            if not line.strip() or line.lstrip().startswith("#"):
                index += 1
                continue
            indent = len(line) - len(line.lstrip(" "))
            if indent <= parent_indent:
                # 缩进回到了上一层，说明已经走出了上一层键的范围
                break
            if child_indent is None:
                child_indent = indent
            if indent == child_indent and re.match(re.escape(key) + r"\s*:", line.strip()):
                found = index
                break
            index += 1
        if found < 0:
            raise SystemExit("发送服务的配置里找不到 " + dotted_key + "。Nacos 上的内容要是一层一层缩进写的，"
                             "对照 " + SENDER_CONFIG_FILE + " 的写法")
        start, parent_indent = found + 1, child_indent
    lines[found] = " " * parent_indent + keys[-1] + ": " + yaml_scalar(value)
    return "\n".join(lines)


def yaml_scalar(value):
    """一个布尔、数字或普通单词写成 YAML 里的样子"""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def update_sender_config(changes):
    """改 Nacos 上发送服务配置里的几项，再整份发布回去。没改到的项保持 Nacos 上现在的值"""
    content = nacos_get_config(SENDER_CONFIG)
    if content is None or not content.strip():
        with open(SENDER_CONFIG_FILE, encoding="utf-8") as config_file:
            content = config_file.read()
    for dotted_key, value in changes.items():
        content = set_yaml_scalar(content, dotted_key, value)
    nacos_publish_config(SENDER_CONFIG, content)


def effective_config(base):
    """通过服务的接口读当前生效的渠道限流和 mock 短信配置"""
    return {
        "rate_limit": http("GET", base + "/admin/rate-limit/config")["data"],
        "mock_sms": http("GET", base + "/admin/mock-sms/config")["data"],
    }


def await_effective(base, check, what):
    """
    等发送服务报告的配置满足 check。Nacos 把变更推给服务、服务刷新完要一点时间，
    发布接口返回时不代表已经生效，不等着的话这一组压测的前几秒用的还是旧配置
    """
    deadline = time.time() + 60
    while not check(effective_config(base)):
        if time.time() > deadline:
            raise SystemExit("在 Nacos 上改了配置，但发送服务 60 秒内没有生效：" + what)
        time.sleep(0.5)


@contextmanager
def channel_limiter_off(base, saved):
    """
    压测期间关掉渠道限流，跑完恢复成原来的配置。

    必须等这一组的消息全部发完才能恢复。JMeter 一停就恢复的话，还在 outbox 里排队的消息会被重新打开的限流
    挡住，量出来的端到端延迟和排空时间就不是「不限流」的了
    """
    update_sender_config({"notify.rate-limit.enabled": False})
    await_effective(base, lambda config: config["rate_limit"]["enabled"] is False, "关掉渠道限流")
    print("[prepare] 渠道限流已关掉，等这一组的消息全部发完之后恢复")
    try:
        yield
    finally:
        update_sender_config({"notify.rate-limit.enabled": bool(saved["enabled"])})
        await_effective(base, lambda config: config["rate_limit"]["enabled"] == saved["enabled"], "恢复渠道限流")
        print("[prepare] 渠道限流已恢复")


@contextmanager
def mock_sms_delay(base, saved, delay_ms):
    """压测期间把 mock 短信渠道的处理耗时改成 delay_ms 毫秒，模拟「下游渠道变慢」，跑完恢复"""
    changed = {"delayMs": delay_ms, "failRate": 0.0, "failKind": "RETRYABLE"}
    apply_mock_sms(changed)
    await_effective(base, lambda config: config["mock_sms"] == changed, "修改 mock 短信渠道的耗时")
    print("[prepare] mock 短信渠道的处理耗时已改成 " + str(delay_ms) + " 毫秒")
    try:
        yield
    finally:
        apply_mock_sms(saved)
        await_effective(base, lambda config: config["mock_sms"] == saved, "恢复 mock 短信渠道的耗时")
        print("[prepare] mock 短信渠道的处理耗时已恢复")


def apply_mock_sms(config):
    """把一份 mock 短信配置（接口返回的格式）发布到 Nacos"""
    update_sender_config({
        "notify.channel.mock-sms.delay-ms": config["delayMs"],
        "notify.channel.mock-sms.fail-rate": config["failRate"],
        "notify.channel.mock-sms.fail-kind": config["failKind"],
    })


def warm_up(base, args, run_id, container):
    """
    正式计时之前先发一条通知，等它发送成功。

    应用刚启动时第一条消息明显更慢：类要现加载、JIT 还没热身。另外，要是应用抢在预建 Topic 的容器
    跑完之前启动（见 docker/rocketmq/create-topics.sh），消费者要多等二十多秒才开始消费。
    不先预热的话，这些等待会算进这一组最早的消息里，端到端延迟就不准了
    """
    is_sms = args.template.endswith("SMS")
    if is_sms:
        receiver = "1" + run_second_of(run_id) + "99999"
    else:
        receiver = "warmup-" + run_id + "@example.com"
    biz_key = "warmup-" + run_id
    http("POST", base + "/notify/send", {
        "bizKey": biz_key, "templateCode": args.template, "receivers": [receiver],
        "params": {"name": "张三", "patentName": "某种电池", "dueDate": "2027-01-10"}})
    started = time.time()
    deadline = started + 120
    while time.time() < deadline:
        rows = mysql("SELECT r.status FROM notify.notify_request n JOIN notify.send_record r "
                     "ON r.request_id = n.request_id WHERE n.biz_key = '" + biz_key + "'", container)
        if rows and rows[0][0] in ("SUCCESS", "FAILED", "DEAD", "FILTERED"):
            print("[prepare] 预热用的通知 " + str(round(time.time() - started, 1)) + " 秒后被处理，状态 " + rows[0][0])
            if rows[0][0] != "SUCCESS":
                raise SystemExit("预热用的通知没有发送成功，先查原因：" + rows[0][0])
            return
        time.sleep(1)
    raise SystemExit("预热用的通知 120 秒内没有被处理。检查应用是否在运行、消费者是否已启动")


def percentile(sorted_values, percent):
    """已经排好序的数值的第 percent 百分位（线性插值）"""
    if not sorted_values:
        return None
    position = (len(sorted_values) - 1) * percent / 100.0
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return sorted_values[int(position)]
    return sorted_values[lower] * (upper - position) + sorted_values[upper] * (position - lower)


def fmt(value, digits=1):
    if value is None:
        return "-"
    if isinstance(value, float):
        return ("%." + str(digits) + "f") % value
    return str(value)


def find_jmeter_command(jmeter_home):
    """优先用 JMETER_HOME/bin/ApacheJMeter.jar（直接用 java 启动，不依赖 shell 脚本），其次用 PATH 上的 jmeter"""
    if jmeter_home:
        jar = os.path.join(jmeter_home, "bin", "ApacheJMeter.jar")
        if not os.path.exists(jar):
            raise SystemExit("JMETER_HOME 下找不到 bin/ApacheJMeter.jar：" + jmeter_home)
        return ["java", "-Xmx1g", "-Dfile.encoding=UTF-8", "-jar", jar]
    executable = shutil.which("jmeter")
    if not executable:
        raise SystemExit("找不到 JMeter：请设置环境变量 JMETER_HOME 指向 JMeter 的安装目录，或者把 jmeter 加到 PATH 上")
    return [executable]


def run_second_of(run_id):
    """
    这一组压测的启动时刻在当天是第几秒，5 位数字，例如 23:05:17 启动就是 83117。
    手机号里带上它，每组压测生成的手机号就互不重复
    """
    seconds = int(run_id[0:2]) * 3600 + int(run_id[2:4]) * 60 + int(run_id[4:6])
    return format(seconds % 86400, "05d")


def run_jmeter(args, run_id, jtl_path, log_path):
    command = find_jmeter_command(args.jmeter) + [
        "-n", "-t", os.path.join(HERE, "notify-send.jmx"),
        "-Jhost=" + args.host, "-Jport=" + str(args.port), "-Jpath=" + args.path,
        "-Jtemplate=" + args.template, "-Jthreads=" + str(args.threads),
        "-Jramp=" + str(args.ramp), "-Jduration=" + str(args.duration),
        "-JdelayMs=" + str(args.delay_ms), "-JrunId=" + run_id,
        "-JrunSecond=" + run_second_of(run_id),
        "-l", jtl_path, "-j", log_path]
    print("[jmeter] " + " ".join(command))
    # JMeter 默认不覆盖已有的结果文件，而是往后面追加。同名的结果必须清掉，否则数字是几次累加的
    if os.path.exists(jtl_path):
        os.remove(jtl_path)
    started = time.time()
    result = subprocess.run(command)
    if result.returncode != 0:
        raise SystemExit("JMeter 运行失败，退出码 " + str(result.returncode) + "，日志见 " + log_path)
    return time.time() - started


def read_jtl(jtl_path):
    """从 JMeter 的结果文件里读出每个请求的耗时和是否成功"""
    elapsed_ok, elapsed_all, failed = [], [], 0
    first_ts = last_ts = None
    with open(jtl_path, newline="", encoding="utf-8") as jtl:
        for row in csv.DictReader(jtl):
            elapsed = int(row["elapsed"])
            timestamp = int(row["timeStamp"])
            elapsed_all.append(elapsed)
            first_ts = timestamp if first_ts is None else min(first_ts, timestamp)
            last_ts = timestamp if last_ts is None else max(last_ts, timestamp)
            if row["success"].lower() == "true":
                elapsed_ok.append(elapsed)
            else:
                failed += 1
    elapsed_ok.sort()
    return {
        "samples": len(elapsed_all),
        "ok": len(elapsed_ok),
        "failed": failed,
        "seconds": (last_ts - first_ts + 1) / 1000.0 if first_ts is not None else 0.0,
        "avg_ms": sum(elapsed_ok) / len(elapsed_ok) if elapsed_ok else None,
        "p50_ms": percentile(elapsed_ok, 50),
        "p95_ms": percentile(elapsed_ok, 95),
        "p99_ms": percentile(elapsed_ok, 99),
        "max_ms": elapsed_ok[-1] if elapsed_ok else None,
    }


def await_settled(marker, run_id, container, timeout_seconds, expected):
    """
    等这一组提交的通知全部处理完，返回（已有的发送记录数，还没到终态的条数）。

    必须同时满足两个条件：受理的每一条都有了发送记录，并且这些记录都到了终态。
    只看「已有的记录里没有 PENDING / SENDING」是不够的：消息可能还在 outbox 里排队，连发送记录都还没建，
    这时提前恢复限流或者提前数数，结果都是错的
    """
    scope = ("FROM notify.notify_request n JOIN notify.send_record r ON r.request_id = n.request_id "
             "WHERE n.id > {} AND n.biz_key LIKE 'load-{}-%'").format(marker, run_id)
    deadline = time.time() + timeout_seconds
    while True:
        # 还一条发送记录都没有时 SUM 是 NULL，用 COALESCE 当成 0
        rows = mysql("SELECT COUNT(*), COALESCE(SUM(r.status IN ('PENDING', 'SENDING')), 0) " + scope, container)
        total, in_progress = (int(rows[0][0]), int(rows[0][1])) if rows else (0, 0)
        if total >= expected and in_progress == 0:
            return total, 0
        if time.time() > deadline:
            return total, max(in_progress, expected - total)
        time.sleep(2)


def main():
    parser = argparse.ArgumentParser(description="跑一组压测并对账")
    parser.add_argument("--name", required=True, help="这组压测的名字，用作结果文件名")
    parser.add_argument("--note", default="", help="备注，写进结果表")
    parser.add_argument("--path", default=ASYNC_PATH,
                        help="要压的接口：/notify/send（异步，默认）或 /notify/send-sync（同步对照）")
    parser.add_argument("--template", default="PATENT_FEE_DUE_EMAIL", help="模板编码，决定走邮件还是短信")
    parser.add_argument("--threads", type=int, default=20, help="并发线程数")
    parser.add_argument("--duration", type=int, default=60, help="持续多少秒")
    parser.add_argument("--ramp", type=int, default=5, help="线程在多少秒内启动完")
    parser.add_argument("--tps", type=float, default=0, help="目标提交速率（条/秒）。0 表示不限速")
    parser.add_argument("--rate-limit", choices=["keep", "off"], default="keep",
                        help="off 表示压测期间把渠道限流关掉，跑完恢复原来的配置")
    parser.add_argument("--settle", type=int, default=300, help="压测结束后最多等多少秒让消息全部发完")
    parser.add_argument("--sms-delay", type=int, default=None,
                        help="压测期间把 mock 短信渠道的处理耗时改成多少毫秒，模拟下游渠道变慢；跑完恢复")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9100)
    parser.add_argument("--admin-port", type=int, default=None,
                        help="管理接口所在的端口，默认和 --port 相同。压网关时不用管；绕过网关直连接入服务压测时"
                             "管理接口在发送服务上（默认 9102），要单独指出来")
    parser.add_argument("--jmeter", default=os.environ.get("JMETER_HOME"), help="JMeter 安装目录，默认取环境变量 JMETER_HOME")
    parser.add_argument("--mysql-container", default="notify-mysql")
    parser.add_argument("--mailpit", default="http://localhost:8025", help="Mailpit 的地址")
    args = parser.parse_args()

    # 限速的办法是每个线程两次请求之间等一会儿：N 个线程、目标 T 条/秒，平均每个线程每 1000·N/T 毫秒发一条。
    # 减掉 5 毫秒是留给接口本身的耗时，实际速率以测出来的为准
    args.delay_ms = max(0, round(args.threads * 1000.0 / args.tps) - 5) if args.tps > 0 else 0

    os.makedirs(RESULTS_DIR, exist_ok=True)
    run_id = time.strftime("%H%M%S") + random.choice("abcdefgh")
    base = "http://{}:{}".format(args.host, args.port)
    # 查配置、清计数这些管理接口的地址。压网关时和 base 是同一个；直连接入服务时管理接口在发送服务上
    admin = "http://{}:{}".format(args.host, args.admin_port or args.port)
    container = args.mysql_container
    is_sms = args.template.endswith("SMS")
    is_async = args.path == ASYNC_PATH

    # 0. 应用得在运行
    rate_limit_before = http("GET", admin + "/admin/rate-limit/config")["data"]

    # 压测期间临时改掉的配置（渠道限流、mock 短信的耗时）都要等这一组的消息全部发完才恢复：
    # JMeter 一停就恢复的话，还在排队的消息会被恢复后的配置挡住，量出来的结果就不是这组配置的了
    with ExitStack() as overrides:
        if args.sms_delay is not None:
            sms_before = http("GET", admin + "/admin/mock-sms/config")["data"]
            overrides.enter_context(mock_sms_delay(admin, sms_before, args.sms_delay))
        if args.rate_limit == "off":
            overrides.enter_context(channel_limiter_off(admin, rate_limit_before))
        run_once(args, base, admin, container, is_sms, is_async, run_id)


def run_once(args, base, admin, container, is_sms, is_async, run_id):
    """一组压测的全部步骤：准备、压测、等消息发完、对账、输出"""
    # 0. 预热：先发一条并等它发送成功，再开始计时（同步对照接口不经过这条链路，不用预热）
    if is_async:
        warm_up(base, args, run_id, container)

    # 1. 清点数用的计数器：mock 短信的发送计数、Mailpit 的 SMTP 接收计数。
    #    邮件不能到 Mailpit 的收件箱里数：它默认只保留最新的 500 封，超出的会被淘汰
    http("DELETE", admin + "/admin/mock-sms/sent-counts")
    smtp_accepted_before = mailpit_accepted(args.mailpit)

    # 2. 记下现在最大的请求 ID，之后只统计这一组压测提交的
    marker = int(mysql("SELECT COALESCE(MAX(id), 0) FROM notify.notify_request", container)[0][0])

    # 3. 压测
    jtl_path = os.path.join(RESULTS_DIR, args.name + ".jtl")
    log_path = os.path.join(RESULTS_DIR, "jmeter.log")
    wall_seconds = run_jmeter(args, run_id, jtl_path, log_path)
    interface = read_jtl(jtl_path)

    if interface["ok"] == 0:
        raise SystemExit("没有一个请求成功，先看 " + jtl_path + " 和应用的日志")

    result = {
        "name": args.name, "note": args.note, "path": args.path, "template": args.template,
        "threads": args.threads, "duration": args.duration, "target_tps": args.tps,
        "rate_limit": "off" if args.rate_limit == "off" else "default",
        "sms_delay_ms": args.sms_delay,
        "wall_seconds": round(wall_seconds, 1),
        "accepted": interface["ok"], "rejected": interface["failed"],
        "interface_qps": round(interface["ok"] / interface["seconds"], 1) if interface["seconds"] else None,
        "interface_avg_ms": interface["avg_ms"], "interface_p50_ms": interface["p50_ms"],
        "interface_p95_ms": interface["p95_ms"], "interface_p99_ms": interface["p99_ms"],
        "interface_max_ms": interface["max_ms"],
    }

    # 4. 等这一组的通知全部发完，然后对账（只有异步接口写库，同步对照接口什么都不写）
    if is_async:
        scope = ("FROM notify.notify_request n JOIN notify.send_record r ON r.request_id = n.request_id "
                 "WHERE n.id > {} AND n.biz_key LIKE 'load-{}-%'").format(marker, run_id)
        settled_at = time.time()
        _, unfinished = await_settled(marker, run_id, container, args.settle, result["accepted"])
        result["settle_seconds"] = round(time.time() - settled_at, 1)
        result["unfinished"] = unfinished

        # 入库数只看 notify_request：发送记录要等消费者处理过才有，不能拿来数「受理了多少」
        request_scope = "FROM notify.notify_request n WHERE n.id > {} AND n.biz_key LIKE 'load-{}-%'".format(marker, run_id)
        result["requests_in_db"] = int(mysql("SELECT COUNT(*) " + request_scope, container)[0][0])
        result["lost"] = result["accepted"] - result["requests_in_db"]
        result["states"] = {row[0]: int(row[1]) for row in mysql(
            "SELECT r.status, COUNT(*) " + scope + " GROUP BY r.status", container)}
        result["max_attempts"] = int(mysql("SELECT COALESCE(MAX(r.attempts), 0) " + scope, container)[0][0])

        # 端到端延迟 = 发送成功那一行日志的时间 − 请求落库的时间（两列都精确到毫秒）
        e2e = sorted(float(row[0]) for row in mysql(
            "SELECT TIMESTAMPDIFF(MICROSECOND, n.created_at, l.created_at) / 1000.0 "
            "FROM notify.notify_request n JOIN notify.send_record r ON r.request_id = n.request_id "
            "JOIN notify.send_record_log l ON l.record_id = r.id AND l.to_status = 'SUCCESS' "
            "WHERE n.id > {} AND n.biz_key LIKE 'load-{}-%'".format(marker, run_id), container))
        result["e2e_count"] = len(e2e)
        result["e2e_avg_ms"] = sum(e2e) / len(e2e) if e2e else None
        result["e2e_p50_ms"] = percentile(e2e, 50)
        result["e2e_p95_ms"] = percentile(e2e, 95)
        result["e2e_p99_ms"] = percentile(e2e, 99)
        result["e2e_max_ms"] = e2e[-1] if e2e else None

        # 渠道每秒最多被调用多少次。按「调用渠道有了结果」的日志逐秒数（成功或失败都算一次调用）。
        # 不能数进入 SENDING 的次数：被限流推迟的尝试也会先进入 SENDING 再退回去，并没有真的调用渠道
        peak = mysql(
            "SELECT MAX(c) FROM (SELECT COUNT(*) c "
            "FROM notify.send_record_log l JOIN notify.send_record r ON r.id = l.record_id "
            "JOIN notify.notify_request n ON n.request_id = r.request_id "
            "WHERE n.id > {} AND n.biz_key LIKE 'load-{}-%' AND l.to_status IN ('SUCCESS', 'FAILED') "
            "GROUP BY DATE_FORMAT(l.created_at, '%Y-%m-%d %H:%i:%s')) t".format(marker, run_id), container)
        result["channel_peak_per_second"] = int(peak[0][0]) if peak and peak[0][0] != "NULL" else None

    # 5. 渠道实际被调用了多少次：短信看 mock 的发送计数，邮件看 Mailpit 通过 SMTP 收下了多少封
    if is_sms:
        counts = http("GET", admin + "/admin/mock-sms/sent-counts")["data"]
        delivered = sum(counts.values())
        sent_more_than_once = sum(1 for count in counts.values() if count > 1)
    else:
        stats = http("GET", args.mailpit + "/api/v1/info")["RuntimeStats"]
        delivered = stats["SMTPAccepted"] - smtp_accepted_before
        sent_more_than_once = None
        if stats["SMTPRejected"] or stats["SMTPIgnored"]:
            print("Mailpit 拒绝或忽略了邮件：rejected " + str(stats["SMTPRejected"])
                  + "，ignored " + str(stats["SMTPIgnored"]))
    result["delivered"] = delivered
    # 还没有一条成功时按 0 算
    result["success_records"] = result.get("states", {}).get("SUCCESS", 0) if is_async else None
    result["duplicates"] = (result["success_records"] - delivered) if is_async else None
    result["receivers_sent_more_than_once"] = sent_more_than_once

    # 6. 输出
    with open(os.path.join(RESULTS_DIR, args.name + ".json"), "w", encoding="utf-8") as output:
        json.dump(result, output, ensure_ascii=False, indent=2)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if is_async and (result["lost"] != 0 or result["duplicates"] != 0 or result["unfinished"] != 0):
        print("对账不通过：丢失 " + str(result["lost"]) + "，重复 " + str(result["duplicates"])
              + "，没发完 " + str(result["unfinished"]))
        sys.exit(2)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
