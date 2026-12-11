package com.reliable.notify.service.remind;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.dal.dataobject.PatentFeeDO;
import com.reliable.notify.dal.mysql.PatentFeeMapper;
import com.reliable.notify.service.outbox.ComposeTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;

import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 故障场景：定时任务重复执行，两个实例同时触发扫描。
 *
 * 对应方案里的验收：启动两个实例，同时触发扫描，同一天同一条提醒只生成一个请求
 *
 * RemindServiceTest 里用两个线程验证过同样的逻辑。这里更进一步，真的起了第二个应用进程，
 * 两个进程各自有自己的 Redisson 客户端和定时任务，和线上多实例部署时一样
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class MultiInstanceRemindComposeTest extends ComposeTestBase {

    @Resource
    private PatentFeeMapper patentFeeMapper;

    /**
     * 这个用例插入的年费记录，用例结束时删掉
     */
    private Long patentFeeId;

    @AfterEach
    void deletePatentFee() {
        if (patentFeeId != null) {
            patentFeeMapper.deleteById(patentFeeId);
        }
    }

    @Test
    void testTwoInstancesScanningAtTheSameTimeGenerateOneRequest() throws Exception {
        // 0. 先单独扫一遍，把库里其他年费记录的提醒都生成完。
        //    这样下面两个实例同时扫描时，全场只有「步骤 1 插入的那一条」需要生成，生成的总数才是确定的
        scanOnThisInstance();

        // 1. 一条 7 天后到期的年费记录，只留邮箱
        String receiver = uniqueReceiver("multi");
        LocalDate dueDate = LocalDate.now().plusDays(7);
        PatentFeeDO fee = new PatentFeeDO();
        fee.setPatentNo("ZL-MULTI-" + UUID.randomUUID().toString().substring(0, 8));
        fee.setPatentName("某种电池及其制备方法");
        fee.setOwnerName("张三");
        fee.setOwnerEmail(receiver);
        fee.setDueDate(dueDate);
        patentFeeMapper.insert(fee);
        patentFeeId = fee.getId();
        String bizKey = "patent-fee:" + patentFeeId + ":ahead-7:" + EMAIL_TEMPLATE + ":" + dueDate;

        // 2. 第二个实例。它的转发器关掉：这个用例只看「生成请求」，投递交给测试里的这个实例
        try (ChildApp other = startChildApp(Map.of("notify.outbox.enabled", "false"))) {
            // 3. 两个实例在同一时刻触发扫描
            CyclicBarrier barrier = new CyclicBarrier(2);
            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                Future<RemindScanResult> mine = executor.submit(() -> {
                    barrier.await();
                    return scanOnThisInstance();
                });
                Future<RemindScanResult> theirs = executor.submit(() -> {
                    barrier.await();
                    return scanOn(other);
                });
                RemindScanResult a = mine.get(90, TimeUnit.SECONDS);
                RemindScanResult b = theirs.get(90, TimeUnit.SECONDS);

                // 4. 两个实例加起来只生成了 1 条：全场只有这一条年费记录需要提醒
                assertEquals(1, a.created() + b.created(),
                        "两个实例同时扫描，生成的提醒加起来应该等于 1。实例 A：" + a + "，实例 B：" + b);
                // 锁有没有真的被争用取决于两个请求到达的先后，不是这里要保证的事情，打印出来作参考：
                // 如果 B 在 A 还没扫完时到达，B 会显示 skipped = true
                System.out.println("[multi] 实例 A：" + a + "，实例 B：" + b);
            } finally {
                executor.shutdownNow();
            }
        }

        // 5. 库里确实只有一条请求
        List<NotifyRequestDO> requests = notifyRequestMapper.selectList(
                Wrappers.lambdaQuery(NotifyRequestDO.class).eq(NotifyRequestDO::getBizKey, bizKey));
        assertEquals(1, requests.size(), "同一天同一条提醒只应该生成一个请求");
        assertNotNull(requests.get(0));
        requestIds.add(requests.get(0).getRequestId());

        // 6. 之后的投递和发送照常，最后对账
        awaitAllSent(Duration.ofSeconds(60));
        awaitAllTerminal(Duration.ofSeconds(60));
        assertReconciled();
    }

    private RemindScanResult scanOnThisInstance() {
        ResponseEntity<CommonResult<RemindScanResult>> response = restTemplate.exchange(
                "/admin/remind/scan", HttpMethod.POST, new HttpEntity<>(null),
                new ParameterizedTypeReference<CommonResult<RemindScanResult>>() {
                });
        assertEquals(200, response.getStatusCode().value(), "本实例扫描失败：" + response.getBody());
        return response.getBody().getData();
    }

    private RemindScanResult scanOn(ChildApp app) {
        CommonResult<RemindScanResult> result = app.restClient().post().uri("/admin/remind/scan").retrieve()
                .body(new ParameterizedTypeReference<CommonResult<RemindScanResult>>() {
                });
        assertEquals(0, result.getCode(), "另一个实例扫描失败：" + result);
        return result.getData();
    }
}
