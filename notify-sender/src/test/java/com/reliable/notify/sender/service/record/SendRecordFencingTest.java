package com.reliable.notify.sender.service.record;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.test.IntegrationTestBase;
import com.reliable.notify.common.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.common.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.common.dal.dataobject.SendRecordDO;
import com.reliable.notify.common.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.common.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.common.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.common.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.common.dal.mysql.SendRecordMapper;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SENDING 竞态 + 真实 MySQL 的集成测试。
 *
 * 场景：线程 A 抢到发送权之后去调用渠道，卡住了（很长的 GC 停顿、网络抖动）。
 * 超时任务以为它崩溃了，把记录重置成 PENDING；线程 B 重新投递，抢到发送权，开始发送。
 * 这时 A 醒过来，带着过时的结果回来改状态。
 *
 * 每一次抢占都会拿到一个号，改状态时要带上它。A 的号和 B 的号不一样，所以 A 迟到的写入会被拒绝
 */
@Tag("mysql")
// 只用到 MySQL：把后台任务关掉（间隔调到 1 小时），NameServer 指向一个没人监听的端口
@SpringBootTest(properties = {
        "notify.outbox.scan-interval-ms=3600000",
        "notify.send-record.stale-check-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
class SendRecordFencingTest extends IntegrationTestBase {

    private static final String PHONE = "13800000071";

    @Resource
    private SendRecordTransitionService transitionService;
    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;

    @AfterEach
    void cleanTables() {
        sendRecordLogMapper.delete(null);
        sendRecordMapper.delete(null);
        outboxMessageMapper.delete(null);
        notifyRequestMapper.delete(null);
    }

    @Test
    void testLateFailureFromStuckThreadCannotResetTheNewAttempt() {
        String requestId = insertRequest();
        SendRecordDO record = transitionService.createPendingRecord(requestId, "SMS", PHONE);

        // 1. 线程 A 抢到发送权，去调用渠道，然后卡住了
        int attemptOfA = transitionService.markSending(record.getId(), requestId);
        assertEquals(1, attemptOfA);

        // 2. 过了很久，超时任务认为 A 崩溃了：把记录重置成 PENDING
        assertTrue(transitionService.resetStaleSending(record.getId(), 2));

        // 3. 线程 B 重新投递，抢到发送权，开始发送。它拿到的号和 A 的不一样
        int attemptOfB = transitionService.markSending(record.getId(), requestId);
        assertEquals(2, attemptOfB);
        assertEquals("SENDING", reload(record).getStatus());

        // 4. A 这时醒了，报告「发送失败、可以重试」。
        //    只判断 status = 'SENDING' 的话，这一下会把 B 正在进行的发送打回 PENDING：
        //    B 成功之后改不动状态，这条通知会被再发一次
        transitionService.markFailure(record.getId(), requestId, attemptOfA, true, "线程 A 迟到的失败");

        SendRecordDO afterLateFailure = reload(record);
        assertEquals("SENDING", afterLateFailure.getStatus(), "A 迟到的失败不应该影响 B 的发送");
        assertEquals(attemptOfB, afterLateFailure.getAttempts());
        // 也没有多写一条 outbox 消息：库里只有超时任务写的那一条
        assertEquals(1, outboxCount(requestId));

        // 5. B 发送成功，正常记录下来
        transitionService.markSuccess(record.getId(), requestId, attemptOfB);

        SendRecordDO success = reload(record);
        assertEquals("SUCCESS", success.getStatus());
        assertEquals(2, success.getAttempts());
        // 状态变更历史里没有 A 那次迟到失败的痕迹
        assertEquals(List.of("PENDING", "SENDING", "PENDING", "SENDING", "SUCCESS"), toStatuses(record.getId()));
    }

    @Test
    void testLateSuccessFromStuckThreadIsIgnored() {
        String requestId = insertRequest();
        SendRecordDO record = transitionService.createPendingRecord(requestId, "SMS", PHONE);
        int attemptOfA = transitionService.markSending(record.getId(), requestId);
        transitionService.resetStaleSending(record.getId(), 2);
        transitionService.markSending(record.getId(), requestId);

        // A 醒过来报告成功。B 还在发送，这条记录不能被 A 标成 SUCCESS
        transitionService.markSuccess(record.getId(), requestId, attemptOfA);

        assertEquals("SENDING", reload(record).getStatus(), "A 迟到的成功不应该盖住 B 还没出结果的发送");
        assertEquals(List.of("PENDING", "SENDING", "PENDING", "SENDING"), toStatuses(record.getId()));
    }

    @Test
    void testLateDeferralAndFilterFromStuckThreadAreRejected() {
        String requestId = insertRequest();
        SendRecordDO record = transitionService.createPendingRecord(requestId, "SMS", PHONE);
        int attemptOfA = transitionService.markSending(record.getId(), requestId);
        transitionService.resetStaleSending(record.getId(), 2);
        transitionService.markSending(record.getId(), requestId);
        // 新的这一次发送开始之后的状态。A 迟到的写入不应该让它有任何变化
        SendRecordDO beforeLateWrites = reload(record);

        // A 迟到的「推迟」和「拦下」同样写不进去：既不改状态，也不写延迟的 outbox 消息
        transitionService.deferForRateLimit(record, attemptOfA, "渠道限流，没有发送", 1000);
        transitionService.deferUntil(record, attemptOfA, "夜间屏蔽", LocalDateTime.now().plusHours(1));
        transitionService.markFiltered(record.getId(), requestId, attemptOfA, "频次去重");

        SendRecordDO afterLateWrites = reload(record);
        assertEquals("SENDING", afterLateWrites.getStatus());
        assertEquals(0, afterLateWrites.getDeferCount());
        assertEquals(beforeLateWrites.getFailReason(), afterLateWrites.getFailReason(), "A 迟到的写入不应该改掉失败原因");
        assertEquals(1, outboxCount(requestId), "只有超时任务写的那一条 outbox 消息");
    }

    @Test
    void testAttemptNumberGrowsAfterStaleReset() {
        // 被推迟会把尝试次数减回去（被推迟的那次没有调用渠道），所以单看号码本身，下一条可能拿到和前面一样的号。
        // 栅栏在这种情况下仍然成立：推迟之后那个线程就结束了，不会再回来写状态。
        // 真正需要防的是「卡在渠道调用里、被超时任务重置」：那种情况下尝试次数不会退回去，新的号一定比旧的大
        String requestId = insertRequest();
        SendRecordDO record = transitionService.createPendingRecord(requestId, "SMS", PHONE);

        int first = transitionService.markSending(record.getId(), requestId);
        transitionService.deferForRateLimit(record, first, "渠道限流，没有发送", 1000);
        assertEquals(0, reload(record).getAttempts(), "推迟之后尝试次数退回去");
        assertEquals(1, reload(record).getDeferCount());

        int second = transitionService.markSending(record.getId(), requestId);
        assertEquals(first, second, "推迟之后的下一次抢占，号和上一次相同");

        // 卡在渠道调用里 → 超时任务重置 → 重新抢占：号一定变大，旧线程带着旧号回来就写不进去
        transitionService.resetStaleSending(record.getId(), 2);
        int afterReset = transitionService.markSending(record.getId(), requestId);
        assertTrue(afterReset > second, "被超时任务重置之后，新抢占拿到的号一定比旧的大");
    }

    // ====================================
    // 辅助方法
    // ====================================

    private String insertRequest() {
        NotifyRequestDO request = new NotifyRequestDO();
        request.setRequestId(java.util.UUID.randomUUID().toString().replace("-", ""));
        request.setBizKey("fencing:" + request.getRequestId());
        request.setTemplateCode("PATENT_FEE_DUE_SMS");
        request.setChannel("SMS");
        request.setReceivers("[\"" + PHONE + "\"]");
        request.setParams("{\"patentName\":\"某种电池\",\"dueDate\":\"2027-01-10\"}");
        notifyRequestMapper.insert(request);
        return request.getRequestId();
    }

    private SendRecordDO reload(SendRecordDO record) {
        return sendRecordMapper.selectById(record.getId());
    }

    private long outboxCount(String requestId) {
        return outboxMessageMapper.selectCount(
                Wrappers.lambdaQuery(OutboxMessageDO.class).eq(OutboxMessageDO::getRequestId, requestId)).longValue();
    }

    private List<String> toStatuses(Long recordId) {
        return sendRecordLogMapper.selectList(Wrappers.lambdaQuery(SendRecordLogDO.class)
                        .eq(SendRecordLogDO::getRecordId, recordId)
                        .orderByAsc(SendRecordLogDO::getId))
                .stream().map(SendRecordLogDO::getToStatus).toList();
    }
}
