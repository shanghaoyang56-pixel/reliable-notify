#!/usr/bin/env python3
"""
跑一组压测，然后对账。

依赖：Python 3 标准库、JMeter（用环境变量 JMETER_HOME 指定安装目录，或者 jmeter 在 PATH 上）、
docker compose 里的 MySQL（通过 docker exec 查询）、一个正在运行的应用实例。

用法示例：
    python jmeter/run.py --name async-email --template PATENT_FEE_DUE_EMAIL --threads 50 --duration 60
    python jmeter/run.py --name async-sms-100 --template PATENT_FEE_DUE_SMS --threads 10 --tps 100
    python jmeter/run.py --name sync-sms --path /notify/send-sync --template PATENT_FEE_DUE_SMS --threads 20

压测之前的准备：
    1. docker compose up -d
    2. 启动应用时关掉夜间屏蔽和提醒任务；要压同步对照接口的话，再把对照接口打开：
       mvn spring-boot:run "-Dspring-boot.run.arguments=--notify.quiet-hours.enabled=false --notify.remind.cron=- --notify.compare.sync-endpoint-enabled=true"
       注意不要在跑测试（mvn test -Dcompose=true）的同时压测，两边会用同一套环境。

每组压测会做三件事：
    1. 用 JMeter 按 -J 传进去的参数压接口，得到接口的吞吐和延迟
    2. 等这一组提交的通知全部到终态
    3. 对账：受理了多少条、丢了多少、有没有哪条被发送超过一次，再从数据库算出端到端延迟
"""
import argparse
import csv
import json
import math
import os
import random
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from contextlib import ExitStack, contextmanager

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS_DIR = os.path.join(HERE, "results")
ASYNC_PATH = "/notify/send"

# 不走系统代理：压的是本机
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def http(method, url, body=None):
    """调一个接口。响应是 JSON 就返回解析后的对象，是纯文本（例如 Mailpit 的清空接口）就原样返回"""
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    request = urllib.request.Request(url, data=data, method=method,
                                     headers={"Content-Type": "application/json;charset=UTF-8"})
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


@contextmanager
def channel_limiter_off(base, saved):
    """
    压测期间关掉渠道限流，跑完恢复成原来的配置。

    必须等这一组的消息全部发完才能恢复。JMeter 一停就恢复的话，还在 outbox 里排队的消息会被重新打开的限流
    挡住，量出来的端到端延迟和排空时间就不是「不限流」的了
    """
    http("PUT", base + "/admin/rate-limit/config", {"enabled": False, "rules": {}})
    print("[prepare] 渠道限流已关掉，等这一组的消息全部发完之后恢复")
    try:
        yield
    finally:
        http("PUT", base + "/admin/rate-limit/config", saved)
        print("[prepare] 渠道限流已恢复")


@contextmanager
def mock_sms_delay(base, saved, delay_ms):
    """压测期间把 mock 短信渠道的处理耗时改成 delay_ms 毫秒，模拟「下游渠道变慢」，跑完恢复"""
    http("PUT", base + "/admin/mock-sms/config", {"delayMs": delay_ms, "failRate": 0.0, "failKind": "RETRYABLE"})
    print("[prepare] mock 短信渠道的处理耗时已改成 " + str(delay_ms) + " 毫秒")
    try:
        yield
    finally:
        http("PUT", base + "/admin/mock-sms/config", saved)
        print("[prepare] mock 短信渠道的处理耗时已恢复")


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
    container = args.mysql_container
    is_sms = args.template.endswith("SMS")
    is_async = args.path == ASYNC_PATH

    # 0. 应用得在运行
    rate_limit_before = http("GET", base + "/admin/rate-limit/config")["data"]

    # 压测期间临时改掉的配置（渠道限流、mock 短信的耗时）都要等这一组的消息全部发完才恢复：
    # JMeter 一停就恢复的话，还在排队的消息会被恢复后的配置挡住，量出来的结果就不是这组配置的了
    with ExitStack() as overrides:
        if args.sms_delay is not None:
            sms_before = http("GET", base + "/admin/mock-sms/config")["data"]
            overrides.enter_context(mock_sms_delay(base, sms_before, args.sms_delay))
        if args.rate_limit == "off":
            overrides.enter_context(channel_limiter_off(base, rate_limit_before))
        run_once(args, base, container, is_sms, is_async, run_id)


def run_once(args, base, container, is_sms, is_async, run_id):
    """一组压测的全部步骤：准备、压测、等消息发完、对账、输出"""
    # 0. 预热：先发一条并等它发送成功，再开始计时（同步对照接口不经过这条链路，不用预热）
    if is_async:
        warm_up(base, args, run_id, container)

    # 1. 清点数用的计数器：mock 短信的发送计数、Mailpit 的 SMTP 接收计数。
    #    邮件不能到 Mailpit 的收件箱里数：它默认只保留最新的 500 封，超出的会被淘汰
    http("DELETE", base + "/admin/mock-sms/sent-counts")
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
        counts = http("GET", base + "/admin/mock-sms/sent-counts")["data"]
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
