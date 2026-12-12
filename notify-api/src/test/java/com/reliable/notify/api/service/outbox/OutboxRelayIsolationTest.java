package com.reliable.notify.api.service.outbox;

import com.reliable.notify.test.IntegrationTestBase;
import com.reliable.notify.common.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.common.dal.mysql.OutboxMessageMapper;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.messaging.Message;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

/**
 * 转发器事务的隔离级别 + 真实 MySQL。
 *
 * 压测时发现：转发器在一个事务里锁住一批待投递的行，然后逐条发 MQ，锁一直持有到提交。
 * 数据库默认的可重复读下，这个范围查询还会锁住扫描范围边缘的间隙，接口往同一张表插入新行时只能等它提交。
 * 把转发器的事务指定成读已提交之后，只锁真正匹配到的行，接口不再被挡住。
 * 这里的第二个、第三个用例把这个现象原样复现出来
 */
@Tag("mysql")
// 转发器的定时任务关掉，由用例自己调用 relayBatch；NameServer 指向一个没人监听的端口，MQ 用 Mock
@SpringBootTest(properties = {
        "notify.outbox.enabled=false",
        "notify.outbox.scan-interval-ms=3600000",
        "notify.send-record.stale-check-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
class OutboxRelayIsolationTest extends IntegrationTestBase {

    /**
     * 转发器发 MQ 时正处在它的事务里，在这里记下事务用的是什么隔离级别
     */
    private volatile Integer isolationInsideRelay;

    @Resource
    private OutboxService outboxService;
    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private PlatformTransactionManager transactionManager;
    @Resource
    private DataSource dataSource;

    /**
     * MQ 换成 Mock：这里只关心事务，不需要真的发出去
     */
    @MockitoBean
    private RocketMQTemplate rocketMQTemplate;

    @BeforeEach
    void mockMq() {
        when(rocketMQTemplate.syncSend(anyString(), any(Message.class))).thenAnswer(invocation -> {
            isolationInsideRelay = TransactionSynchronizationManager.getCurrentTransactionIsolationLevel();
            return sendResult();
        });
    }

    @AfterEach
    void cleanTables() {
        outboxMessageMapper.delete(null);
    }

    // ====================================
    // 转发器用的是什么隔离级别
    // ====================================

    @Test
    void testRelayRunsAtReadCommitted() {
        insertDueOutbox("req-1");
        insertDueOutbox("req-2");

        assertEquals(2, outboxService.relayBatch());

        // 发 MQ 的时候正处在事务里，事务是读已提交的
        assertEquals(TransactionDefinition.ISOLATION_READ_COMMITTED, isolationInsideRelay);
        // 事务结束之后，隔离级别没有泄漏给后面的事务
        assertNull(TransactionSynchronizationManager.getCurrentTransactionIsolationLevel());
        assertEquals(2, countOutbox("SENT"));
    }

    // ====================================
    // 锁住一批行期间，往同一张表插新行会不会被挡住
    // ====================================

    @Test
    void testRangeQueryBlocksNewInsertsUnderRepeatableRead() throws Exception {
        // 改之前的情形：数据库默认的可重复读。转发器锁着一批行还没提交时，接口的新行插不进去
        assertTrue(scanAndInsertConcurrently(TransactionDefinition.ISOLATION_REPEATABLE_READ),
                "可重复读下，锁住一批行期间，插入新行应该被挡住");
    }

    @Test
    void testRangeQueryDoesNotBlockNewInsertsUnderReadCommitted() throws Exception {
        // 改之后的情形：读已提交。只锁真正匹配到的行，接口照常插入
        assertFalse(scanAndInsertConcurrently(TransactionDefinition.ISOLATION_READ_COMMITTED),
                "读已提交下，锁住一批行期间，插入新行不应该被挡住");
    }

    // ====================================
    // 辅助方法
    // ====================================

    /**
     * 模拟转发器和接口同时工作：一个事务按转发器的查询方式锁住一批行、先不提交；这时另一个连接往表里插一条新行。
     *
     * @return 插入新行时有没有被挡住（等锁直到超时）
     */
    private boolean scanAndInsertConcurrently(int isolation) throws Exception {
        insertDueOutbox("req-due");

        CountDownLatch scanned = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            // 转发器：认领一批，然后像在逐条发 MQ 一样，过一会儿才提交
            Future<?> relay = executor.submit(() -> {
                TransactionTemplate template = new TransactionTemplate(transactionManager);
                template.setIsolationLevel(isolation);
                template.executeWithoutResult(status -> {
                    outboxMessageMapper.selectNewBatch(100);
                    scanned.countDown();
                    awaitQuietly(release);
                });
            });
            assertTrue(scanned.await(10, TimeUnit.SECONDS), "转发器 10 秒内没有认领到那一批");

            // 接口：往同一张表插一条新行（还没到投递时间，和转发器认领的那一批不相干）
            Future<Boolean> insert = executor.submit(() -> insertNewRowAndWaitAtMost(2));
            boolean blocked = insert.get(20, TimeUnit.SECONDS);

            release.countDown();
            relay.get(20, TimeUnit.SECONDS);
            return blocked;
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * 用一个单独的连接插入新行。这个连接上等锁最多等 lockWaitSeconds 秒
     *
     * @return true 表示等锁超时了，新行没插进去
     */
    private boolean insertNewRowAndWaitAtMost(int lockWaitSeconds) throws Exception {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (Statement statement = connection.createStatement()) {
                statement.execute("SET SESSION innodb_lock_wait_timeout = " + lockWaitSeconds);
                try {
                    try (PreparedStatement insert = connection.prepareStatement(
                            "INSERT INTO outbox_message (request_id, topic, payload, status, next_retry_at) "
                                    + "VALUES ('req-new', 'notify-send-topic', '{}', 'NEW', ?)")) {
                        insert.setObject(1, LocalDateTime.now().plusMinutes(5));
                        insert.executeUpdate();
                    }
                    connection.commit();
                    return false;
                } catch (java.sql.SQLTimeoutException | java.sql.SQLTransactionRollbackException ex) {
                    // Lock wait timeout exceeded
                    connection.rollback();
                    return true;
                } finally {
                    // 把连接还回池之前，把等待时间恢复成默认值，不影响后面的用例
                    statement.execute("SET SESSION innodb_lock_wait_timeout = 50");
                }
            } finally {
                connection.setAutoCommit(true);
            }
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(15, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private void insertDueOutbox(String requestId) {
        OutboxMessageDO outbox = new OutboxMessageDO();
        outbox.setRequestId(requestId);
        outbox.setTopic("notify-send-topic");
        outbox.setPayload("{\"requestId\":\"" + requestId + "\"}");
        // 已经过了投递时间，转发器会认领它
        outbox.setNextRetryAt(LocalDateTime.now().minusMinutes(1));
        outboxMessageMapper.insert(outbox);
    }

    private long countOutbox(String status) {
        return outboxMessageMapper.selectList(null).stream()
                .filter(row -> status.equals(row.getStatus())).count();
    }

    private static SendResult sendResult() {
        SendResult result = new SendResult();
        result.setSendStatus(SendStatus.SEND_OK);
        return result;
    }
}
