package com.reliable.notify.scheduler.service.cleanup;

import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 过期数据清理 + 真实 MySQL 和 Redis 的集成测试。
 * 验证的是「哪些行会被删、哪些不会」「分批是不是按预期生效」「别的实例拿着锁时会不会跳过」。
 * 锁的三种结果、批与批之间的停顿、一轮最多删多少批这些判断见 RetentionCleanupServiceImplTest
 */
@Tag("mysql")
// 保留天数改成 10 天，用来验证 cleanup() 用的是配置里的天数；转发器关掉，NameServer 指向一个没人监听的端口：
// 这里造的待投递消息是给清理任务看的，不需要被投递
@SpringBootTest(properties = {
        "notify.cleanup.retention-days=10",
        "notify.outbox.enabled=false",
        "rocketmq.name-server=127.0.0.1:19876"
})
class RetentionCleanupTest extends IntegrationTestBase {

    /**
     * RetentionCleanupServiceImpl 里分布式锁的 key
     */
    private static final String LOCK_KEY = "notify:cleanup:retention";

    /**
     * 这个类的保留期是 10 天。过期数据造在 20 天前、没过期的造在 5 天前，离边界都远，
     * 不会因为造数据和清理之间隔了几秒就变得不确定
     */
    private static final LocalDateTime NOW = LocalDateTime.now();
    private static final LocalDateTime CUTOFF = NOW.minusDays(10);
    private static final LocalDateTime EXPIRED = NOW.minusDays(20);
    private static final LocalDateTime KEPT = NOW.minusDays(5);

    /**
     * 造数据时一条语句插入多少行
     */
    private static final int ROWS_PER_STATEMENT = 500;

    @Resource
    private RetentionCleanupService retentionCleanupService;
    @Resource
    private JdbcTemplate jdbcTemplate;
    @Resource
    private RedissonClient redissonClient;

    @BeforeEach
    @AfterEach
    void cleanTables() {
        // 这三张表是所有测试类共用的，只留这个类自己造的数据
        jdbcTemplate.update("DELETE FROM outbox_message");
        jdbcTemplate.update("DELETE FROM send_record_log");
        jdbcTemplate.update("DELETE FROM send_record");
    }

    // ====================================
    // 删什么、留什么
    // ====================================

    @Test
    void testOnlyExpiredDataIsDeletedInBatchesAndTheRestIsLeftAlone() {
        // 过期的、已投递成功的 outbox 消息 2500 条。每批 1000 条，要删 3 批：1000 + 1000 + 500
        List<String> expiredOutbox = insertOutbox("exp", 2500, "SENT", EXPIRED, EXPIRED);
        // 下面三种都不该删
        List<String> recentSent = insertOutbox("kept", 2, "SENT", KEPT, KEPT);
        List<String> notSent = insertOutbox("new", 3, "NEW", EXPIRED, EXPIRED);
        List<String> sentLate = insertOutbox("late", 1, "SENT", EXPIRED, KEPT);
        // 发送记录本身不删，它的日志按时间清理：记录 A 的日志都过期了，记录 B 的还在保留期内
        long recordA = insertSendRecord("cleanup-a@example.com");
        long recordB = insertSendRecord("cleanup-b@example.com");
        insertLogs(recordA, expiredOutbox, EXPIRED);
        insertLogs(recordB, recentSent, KEPT);

        RetentionCleanupResult result = retentionCleanupService.cleanup(CUTOFF, 1000, 1000, 0);

        assertFalse(result.skipped(), "拿到了锁，这一轮不该跳过");
        assertTrue(result.lockAcquired(), "Redis 正常时应该拿到锁");
        assertEquals(2500, result.outboxDeleted(), "outbox 删掉的条数");
        assertEquals(3, result.outboxBatches(), "outbox 的批数：1000 + 1000 + 500，最后一批没删满");
        assertEquals(2500, result.logDeleted(), "日志删掉的条数");
        assertEquals(3, result.logBatches(), "日志的批数：1000 + 1000 + 500");

        // 没过期的、还没投递的 outbox 消息一条不少
        Set<String> expected = new HashSet<>(recentSent);
        expected.addAll(notSent);
        expected.addAll(sentLate);
        assertEquals(expected, new HashSet<>(jdbcTemplate.queryForList("SELECT request_id FROM outbox_message", String.class)),
                "只剩没过期和还没投递的 outbox 消息");
        // 过期的日志没了，没过期的还在，并且还挂在原来的发送记录上
        assertEquals(List.of(recordB), jdbcTemplate.queryForList("SELECT DISTINCT record_id FROM send_record_log", Long.class),
                "只剩记录 B 的日志");
        assertEquals(2L, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM send_record", Long.class), "发送记录一条都不删");

        // 再清一轮：没有可删的了，也不该多出任何一批
        RetentionCleanupResult again = retentionCleanupService.cleanup(CUTOFF, 1000, 1000, 0);
        assertEquals(0, again.outboxDeleted() + again.logDeleted(), "第二轮没有可删的");
        assertEquals(0, again.outboxBatches() + again.logBatches(), "没删到东西的那一次不算一批");
    }

    @Test
    void testStopsAfterMaxBatchesAndTheRestIsDeletedInTheNextRun() {
        insertOutbox("exp", 2500, "SENT", EXPIRED, EXPIRED);

        // 一轮最多删 2 批：删掉 2000 条就停，剩下的 500 条还在
        RetentionCleanupResult first = retentionCleanupService.cleanup(CUTOFF, 1000, 2, 0);
        assertEquals(2000, first.outboxDeleted(), "第一轮删掉的条数");
        assertEquals(2, first.outboxBatches(), "第一轮到上限就停了");
        assertEquals(500L, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_message", Long.class), "第一轮没删完的");

        // 下一轮接着删
        RetentionCleanupResult second = retentionCleanupService.cleanup(CUTOFF, 1000, 1000, 0);
        assertEquals(500, second.outboxDeleted(), "第二轮删掉的条数");
        assertEquals(1, second.outboxBatches(), "第二轮只剩一批");
        assertEquals(0L, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_message", Long.class), "第二轮之后删完了");
    }

    @Test
    void testCleanupUsesTheConfiguredRetentionDays() {
        // 保留期配置的是 10 天：11 天前投递成功的删，9 天前的不删
        insertOutbox("old", 1, "SENT", NOW.minusDays(11), NOW.minusDays(11));
        insertOutbox("young", 1, "SENT", NOW.minusDays(9), NOW.minusDays(9));

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertEquals(1, result.outboxDeleted(), "只有超过保留期的那条被删");
        assertEquals(List.of("young-0"), jdbcTemplate.queryForList("SELECT request_id FROM outbox_message", String.class));
    }

    // ====================================
    // 分布式锁
    // ====================================

    @Test
    void testCleanupIsSkippedWhileAnotherInstanceHoldsTheLock() throws Exception {
        insertOutbox("exp", 5, "SENT", EXPIRED, EXPIRED);

        // 当前线程先拿住锁，扮演「另一个实例」。Redisson 的锁是按线程区分的，
        // 所以换一个线程来清理，看到的就是另一个实例持锁时的情形
        RLock lock = redissonClient.getLock(LOCK_KEY);
        lock.lock();
        try {
            RetentionCleanupResult result = runInOtherThread();

            assertTrue(result.skipped(), "锁在别人手里时，这一轮应该跳过");
            assertEquals(5L, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_message", Long.class), "跳过的这一轮什么都没删");
        } finally {
            lock.unlock();
        }

        // 锁释放之后，下一个实例照常清理
        assertEquals(5, runInOtherThread().outboxDeleted(), "锁释放之后照常清理");
    }

    private RetentionCleanupResult runInOtherThread() throws Exception {
        return CompletableFuture.supplyAsync(() -> retentionCleanupService.cleanup(CUTOFF, 1000, 1000, 0))
                .get(30, TimeUnit.SECONDS);
    }

    // ====================================
    // 造数据
    // ====================================

    /**
     * 插入 count 条 outbox 消息，返回它们的请求号
     */
    private List<String> insertOutbox(String prefix, int count, String status,
                                      LocalDateTime nextRetryAt, LocalDateTime updatedAt) {
        String row = "(?, 'notify-send-topic', '{}', ?, 0, ?, ?, ?)";
        Function<Integer, Object[]> rowValues = i -> new Object[]{prefix + "-" + i, status,
                Timestamp.valueOf(nextRetryAt), Timestamp.valueOf(updatedAt), Timestamp.valueOf(updatedAt)};
        insertInMultiRowStatements("INSERT INTO outbox_message"
                + " (request_id, topic, payload, status, retry_count, next_retry_at, created_at, updated_at) VALUES ", row, count,
                rowValues);
        List<String> requestIds = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            requestIds.add(prefix + "-" + i);
        }
        return requestIds;
    }

    private long insertSendRecord(String receiver) {
        jdbcTemplate.update("INSERT INTO send_record (request_id, channel, receiver, status, fail_reason, attempts, defer_count)"
                + " VALUES (?, 'EMAIL', ?, 'SUCCESS', '', 1, 0)", receiver.split("@")[0], receiver);
        return jdbcTemplate.queryForObject("SELECT id FROM send_record WHERE receiver = ?", Long.class, receiver);
    }

    /**
     * 给一条发送记录插入日志，每条日志挂在一个不同的请求号上
     */
    private void insertLogs(long recordId, List<String> requestIds, LocalDateTime createdAt) {
        Function<Integer, Object[]> rowValues = i -> new Object[]{recordId, requestIds.get(i), Timestamp.valueOf(createdAt)};
        insertInMultiRowStatements("INSERT INTO send_record_log"
                + " (record_id, request_id, from_status, to_status, detail, created_at) VALUES ",
                "(?, ?, '', 'PENDING', 'test', ?)", requestIds.size(), rowValues);
    }

    /**
     * 一条语句插入 ROWS_PER_STATEMENT 行。
     * 不用 JdbcTemplate.batchUpdate：MySQL 驱动默认把一批拆成一条一条的语句发过去，2500 行要十几秒
     *
     * @param rowValues 行号从 0 开始，返回这一行对应的参数
     */
    private void insertInMultiRowStatements(String insertPrefix, String row, int count, Function<Integer, Object[]> rowValues) {
        for (int from = 0; from < count; from += ROWS_PER_STATEMENT) {
            int to = Math.min(from + ROWS_PER_STATEMENT, count);
            StringBuilder sql = new StringBuilder(insertPrefix);
            List<Object> args = new ArrayList<>();
            for (int i = from; i < to; i++) {
                sql.append(i > from ? ", " : "").append(row);
                args.addAll(List.of(rowValues.apply(i)));
            }
            jdbcTemplate.update(sql.toString(), args.toArray());
        }
    }
}
