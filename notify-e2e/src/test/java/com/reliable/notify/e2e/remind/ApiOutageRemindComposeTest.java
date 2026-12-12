package com.reliable.notify.e2e.remind;

import com.reliable.notify.test.cluster.SentinelTestWindow;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.vo.NotifyTraceRespVO;
import com.reliable.notify.common.vo.RemindScanResult;
import com.reliable.notify.e2e.ComposeTestBase;
import com.reliable.notify.test.cluster.ServiceProcess;
import com.reliable.notify.test.cluster.ServiceType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClientResponseException;

import java.time.Duration;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 接入服务停了的时候，定时服务的提醒扫描怎么表现。对应拆分方案里「服务间调用」那一项的验证：
 * 停掉 notify-api，跑提醒扫描，断言熔断生效、扫描线程不被卡住；恢复后下一轮补齐，而且不重复。
 *
 * 接入服务「卡死」（进程还在但一直不响应）时熔断省下的时间最多，那种情况没法在进程级别稳定地造出来，
 * 放在定时服务自己的 NotifyApiCircuitBreakerTest 里用假的接入服务测。这里测的是真的停掉进程、真的经过 Nacos
 */
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class ApiOutageRemindComposeTest extends ComposeTestBase {

    /**
     * 和 application.yml 里 notify.remind.templates 的第一个一致
     */
    private static final String EMAIL_TEMPLATE = "PATENT_FEE_DUE_EMAIL";

    /**
     * 熔断规则：30 秒内失败 5 次打开，打开 30 秒。和 NotifyApiCircuitBreakerRules 里的一致
     */
    private static final int FAILURES_TO_OPEN = 5;
    private static final Duration OPEN_WINDOW = Duration.ofSeconds(30);

    /**
     * 一次扫描最长不该超过这么久。接入服务停了的时候调用要么立刻被拒，要么等一次连接超时（1 秒），都是很快的；
     * 这么写是为了「扫描线程不被卡住」这句话有一个能验证的边界
     */
    private static final Duration MAX_SCAN_TIME = Duration.ofSeconds(10);

    /**
     * 定时服务打在应用日志里的这一行：熔断器打开，这次调用没有发出去
     */
    private static final Pattern BLOCKED = Pattern.compile("\\[templatesBlocked\\]\\[接入服务的熔断器是打开的");

    private static final ParameterizedTypeReference<CommonResult<RemindScanResult>> SCAN_RESPONSE =
            new ParameterizedTypeReference<>() {
            };

    /**
     * 这个用例插入的年费记录，用例结束时删掉
     */
    private Long patentFeeId;

    @AfterEach
    void deletePatentFee() {
        if (patentFeeId != null) {
            db.deletePatentFee(patentFeeId);
        }
    }

    @Test
    void testScanFailsFastWhileTheApiIsDownAndCatchesUpAfterItRecovers() throws Exception {
        // 1. 一条 7 天后到期的年费记录。只留邮箱：留了手机号的话，短信那一条还会受频次去重和限流的影响
        ServiceProcess scheduler = cluster.ensure(ServiceType.SCHEDULER);
        String receiver = uniqueReceiver("outage");
        LocalDate dueDate = LocalDate.now().plusDays(7);
        patentFeeId = addPatentFee(scheduler, receiver, dueDate);
        String bizKey = "patent-fee:" + patentFeeId + ":ahead-7:" + EMAIL_TEMPLATE + ":" + dueDate;
        assertEquals(0L, db.countRequestsByBizKey(bizKey), "还没扫描过，这条年费还没有提醒请求");

        // 2. 停掉接入服务：Nacos 上立刻看不到它了（测试把它摘掉了，不等心跳超时）
        cluster.stop(ServiceType.API);
        nacos.awaitHealthyInstances("notify-api", 0, Duration.ofSeconds(30));

        SentinelTestWindow.awaitRoom(30_000, 8000);
        // 3. 接入服务不在，连续触发扫描。阈值是失败 5 次：这 5 次都是真的去调了、失败了才回来的。
        //    每一次都很快返回 503，库里一条提醒请求都没生成
        for (int attempt = 1; attempt <= FAILURES_TO_OPEN; attempt++) {
            ScanOutcome outcome = scan(scheduler);
            assertTrue(outcome.unavailable(), "接入服务停着，第 " + attempt + " 次扫描应该回答「依赖的服务暂时不可用」：" + outcome.response);
            assertFalse(outcome.circuitOpen(), "第 " + attempt + " 次失败还没到熔断的条件，这一轮是真的去调了：" + outcome.response);
            assertTrue(outcome.elapsed.compareTo(MAX_SCAN_TIME) < 0, "扫描线程不能被卡住，第 " + attempt + " 次扫描用了 " + outcome.elapsed);
        }
        assertEquals(0L, db.countRequestsByBizKey(bizKey));

        // 4. 熔断器已经打开：再扫描，同样是 503，但这回的原因是「熔断器已打开」，调用没有发出去。
        //    停着的接入服务一直不回来，这里就一直是这样，定时线程每次只用几毫秒
        ScanOutcome blocked = scan(scheduler);
        assertTrue(blocked.circuitOpen(), "连续失败 5 次之后熔断器应该打开：" + blocked.response);
        assertTrue(blocked.elapsed.compareTo(MAX_SCAN_TIME) < 0);
        assertEquals(0L, db.countRequestsByBizKey(bizKey));
        assertTrue(scheduler.countLogLines(BLOCKED) >= 1, "定时服务的日志里应该有「熔断器打开、没有发起调用」：" + scheduler.logTail());
        System.out.println("[outage] 接入服务停着的时候：" + FAILURES_TO_OPEN + " 次扫描调用失败，第 " + (FAILURES_TO_OPEN + 1)
                + " 次被熔断器挡下来，用了 " + blocked.elapsed.toMillis() + " 毫秒");

        // 5. 接入服务回来。熔断器要等打开的 30 秒过去才会放请求过去试探，所以这里反复扫描直到它恢复
        cluster.ensure(ServiceType.API);
        nacos.awaitHealthyInstances("notify-api", 1, Duration.ofSeconds(60));
        RemindScanResult recovered = awaitSuccessfulScan(scheduler);

        // 6. 补齐：停机期间没提交成功的那条提醒，这一轮生成出来了
        assertFalse(recovered.circuitOpen(), "恢复之后的扫描不该被熔断：" + recovered);
        String requestId = db.requestIdByBizKey(bizKey);
        assertNotNull(requestId, "接入服务恢复之后，下一轮扫描应该把这条提醒补上。bizKey: " + bizKey);
        requestIds.add(requestId);
        assertEquals(1L, db.countRequestsByBizKey(bizKey), "补上是补一条，不是两条");

        // 7. 再扫一次：这个节点已经提醒过，不会重复生成
        RemindScanResult again = scan(scheduler).response.getBody().getData();
        assertTrue(again.duplicated() >= 1, "恢复之后再扫描应该把这条提醒算作重复：" + again);
        assertEquals(1L, db.countRequestsByBizKey(bizKey));

        // 8. 补上的提醒照常走完整条链路，对账通过
        await(() -> record(requestId, receiver) != null && "SUCCESS".equals(record(requestId, receiver).getStatus()),
                Duration.ofSeconds(60), () -> "补上的提醒邮件没有发出去：" + record(requestId, receiver));
        NotifyTraceRespVO trace = getTrace(requestId);
        assertEquals(List.of(), trace.getMissingParts());
        assertReconciled();
    }

    /**
     * 熔断器打开满 30 秒之后才会放请求过去试探。每 2 秒扫一次，直到有一次真的扫起来了
     */
    private RemindScanResult awaitSuccessfulScan(ServiceProcess scheduler) throws InterruptedException {
        await(() -> {
            ScanOutcome outcome = scan(scheduler);
            return outcome.response.getStatusCode().value() == 200;
        }, OPEN_WINDOW.plusSeconds(60), () -> "接入服务已经回来了，但熔断器 90 秒内没有恢复，扫描一直没有成功");
        RemindScanResult result = scan(scheduler).response.getBody().getData();
        assertFalse(result.skipped(), "只有一个定时服务在跑，这一轮应该真的扫了：" + result);
        return result;
    }

    /**
     * 调一次扫描接口，记下花了多久。不管状态码是多少都不抛异常，由调用方去看
     */
    private ScanOutcome scan(ServiceProcess scheduler) {
        long started = System.nanoTime();
        ResponseEntity<CommonResult<RemindScanResult>> response;
        try {
            response = exchange(scheduler, HttpMethod.POST, "/admin/remind/scan", null, SCAN_RESPONSE);
        } catch (RestClientResponseException ex) {
            throw new IllegalStateException("扫描接口返回了读不懂的响应：" + ex.getResponseBodyAsString(), ex);
        }
        Duration elapsed = Duration.ofNanos(System.nanoTime() - started);
        return new ScanOutcome(response, elapsed);
    }

    private Long addPatentFee(ServiceProcess scheduler, String receiver, LocalDate dueDate) {
        Map<String, Object> item = new HashMap<>();
        item.put("patentNo", "ZL-OUTAGE-" + UUID.randomUUID().toString().substring(0, 8));
        item.put("patentName", "某种电池及其制备方法");
        item.put("ownerName", "张三");
        item.put("ownerEmail", receiver);
        item.put("dueDate", dueDate.toString());
        ResponseEntity<CommonResult<Long>> added = exchange(scheduler, HttpMethod.POST, "/admin/remind/items", item,
                new ParameterizedTypeReference<CommonResult<Long>>() {
                });
        assertEquals(200, added.getStatusCode().value(), "新增年费记录失败：" + added.getBody());
        return added.getBody().getData();
    }

    /**
     * 一次扫描接口调用的结果
     *
     * @param unavailable 接入服务不可用：503（依赖的服务暂时不可用），而不是定时服务自己的 500
     * @param circuitOpen  503 的原因是熔断器打开
     */
    private record ScanOutcome(ResponseEntity<CommonResult<RemindScanResult>> response, Duration elapsed) {

        boolean unavailable() {
            return response.getStatusCode().value() == ErrorCode.UPSTREAM_UNAVAILABLE.getCode()
                    && response.getBody() != null && response.getBody().getCode() == ErrorCode.UPSTREAM_UNAVAILABLE.getCode();
        }

        boolean circuitOpen() {
            return unavailable() && response.getBody().getMsg().contains("熔断器已打开");
        }
    }
}
