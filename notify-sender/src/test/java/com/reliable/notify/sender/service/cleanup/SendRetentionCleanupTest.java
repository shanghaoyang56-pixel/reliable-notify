package com.reliable.notify.sender.service.cleanup;

import com.reliable.notify.common.cleanup.RetentionCleanupWorker;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 发送服务的过期数据清理（状态变更日志、已投递的 send_outbox 消息）+ 真实 MySQL。
 * 验证的是「哪些行会被删、哪些不会」。分批、停顿这些判断见 notify-common 的 RetentionCleanupWorkerTest
 *
 * 这里关于日志的部分原来在定时服务的 RetentionCleanupTest 里；send_outbox 是拆分后才有的表
 */
@Tag("mysql")
// 两个转发器的定时任务在基类里关掉了：这里造的消息是给清理看的，不需要被投递
@SpringBootTest(properties = "rocketmq.name-server=127.0.0.1:19876")
class SendRetentionCleanupTest extends IntegrationTestBase {

    /**
     * 保留期按 10 天算。过期数据造在 20 天前、没过期的造在 5 天前，离边界都远，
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
    private SendBatchDeleter deleter;
    @Resource
    private DataSource dataSource;

    /**
     * 用应用自己的数据源造数据：发送服务的账号对这两张表有 INSERT 和 DELETE 权限，正好是清理要用的
     */
    private JdbcTemplate jdbcTemplate;

    /**
     * 每个用例用自己的执行者，上一轮是不是还在跑这类状态不会在用例之间串
     */
    private RetentionCleanupWorker worker;

    @BeforeEach
    void createWorker() {
        jdbcTemplate = new JdbcTemplate(dataSource);
        worker = new RetentionCleanupWorker("发送服务（测试）", List.of(
                new RetentionCleanupWorker.Table("send_record_log", deleter::deleteLogsBefore),
                new RetentionCleanupWorker.Table("send_outbox", deleter::deleteSentSendOutboxBefore)));
    }

    @BeforeEach
    @AfterEach
    void cleanTables() {
        clearTables("send_record_log", "send_record", "send_outbox");
    }

    @Test
    void testOnlyExpiredLogsAreDeleted() throws Exception {
        // 记录 A 的日志都过期了（2500 条：每批 1000，要删 3 批），记录 B 的还在保留期内
        long recordA = insertSendRecord("cleanup-a@example.com");
        long recordB = insertSendRecord("cleanup-b@example.com");
        insertLogs(recordA, 2500, EXPIRED);
        insertLogs(recordB, 3, KEPT);

        RetentionCleanupWorker.Report report = worker.cleanup(new RetentionCleanupRequest(CUTOFF, 1000, 1000, 0));

        assertEquals(new RetentionCleanupWorker.TableResult("send_record_log", 2500, 3), report.tables().get(0),
                "日志删掉的条数和批数：1000 + 1000 + 500，最后一批没删满");
        assertEquals(new RetentionCleanupWorker.TableResult("send_outbox", 0, 0), report.tables().get(1));
        // 过期的日志没了，没过期的还在，并且还挂在原来的发送记录上
        assertEquals(List.of(recordB), jdbcTemplate.queryForList("SELECT DISTINCT record_id FROM send_record_log", Long.class),
                "只剩记录 B 的日志");
        assertEquals(3L, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM send_record_log", Long.class));
        // 发送记录本身一条都不删
        assertEquals(2L, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM send_record", Long.class));
    }

    @Test
    void testOnlyExpiredSentOutboxMessagesAreDeleted() throws Exception {
        // 过期的、已投递成功的 2500 条。每批 1000 条，要删 3 批：1000 + 1000 + 500
        insertSendOutbox("exp", 2500, "SENT", EXPIRED, EXPIRED);
        // 下面三种都不该删
        List<String> recentSent = insertSendOutbox("kept", 2, "SENT", KEPT, KEPT);
        List<String> notSent = insertSendOutbox("new", 3, "NEW", EXPIRED, EXPIRED);
        // 很早就写入、但最近才投递成功：next_retry_at 早于截止时间，投递成功的时间（updated_at）晚于它。不该删
        List<String> sentLate = insertSendOutbox("late", 1, "SENT", EXPIRED, KEPT);

        RetentionCleanupWorker.Report report = worker.cleanup(new RetentionCleanupRequest(CUTOFF, 1000, 1000, 0));

        assertEquals(new RetentionCleanupWorker.TableResult("send_outbox", 2500, 3), report.tables().get(1));
        // 没过期的、还没投递的一条不少
        Set<String> expected = new HashSet<>(recentSent);
        expected.addAll(notSent);
        expected.addAll(sentLate);
        assertEquals(expected, new HashSet<>(jdbcTemplate.queryForList("SELECT request_id FROM send_outbox", String.class)),
                "只剩没过期和还没投递的 send_outbox 消息");

        // 再清一轮：没有可删的了，也不该多出任何一批
        RetentionCleanupWorker.Report again = worker.cleanup(new RetentionCleanupRequest(CUTOFF, 1000, 1000, 0));
        assertEquals(0, again.deleted(), "第二轮没有可删的");
        assertEquals(0, again.tables().get(1).batches(), "没删到东西的那一次不算一批");
    }

    @Test
    void testStopsAfterMaxBatchesAndTheRestIsDeletedInTheNextRun() throws Exception {
        insertSendOutbox("exp", 2500, "SENT", EXPIRED, EXPIRED);

        // 一轮最多删 2 批：删掉 2000 条就停，剩下的 500 条还在
        RetentionCleanupWorker.Report first = worker.cleanup(new RetentionCleanupRequest(CUTOFF, 1000, 2, 0));
        assertEquals(2000, first.deleted(), "第一轮删掉的条数");
        assertEquals(2, first.tables().get(1).batches(), "第一轮到上限就停了");
        assertEquals(500L, countSendOutbox(), "第一轮没删完的");

        // 下一轮接着删
        RetentionCleanupWorker.Report second = worker.cleanup(new RetentionCleanupRequest(CUTOFF, 1000, 1000, 0));
        assertEquals(500, second.deleted(), "第二轮删掉的条数");
        assertEquals(1, second.tables().get(1).batches(), "第二轮只剩一批");
        assertEquals(0L, countSendOutbox(), "第二轮之后删完了");
    }

    // ====================================
    // 造数据
    // ====================================

    private long countSendOutbox() {
        return jdbcTemplate.queryForObject("SELECT COUNT(*) FROM send_outbox", Long.class);
    }

    private long insertSendRecord(String receiver) {
        jdbcTemplate.update("INSERT INTO send_record (request_id, channel, receiver, status, fail_reason, attempts, defer_count)"
                + " VALUES (?, 'EMAIL', ?, 'SUCCESS', '', 1, 0)", receiver.split("@")[0], receiver);
        return jdbcTemplate.queryForObject("SELECT id FROM send_record WHERE receiver = ?", Long.class, receiver);
    }

    /**
     * 给一条发送记录插入 count 条日志
     */
    private void insertLogs(long recordId, int count, LocalDateTime createdAt) {
        Function<Integer, Object[]> rowValues = i -> new Object[]{recordId, "log-" + recordId + "-" + i, Timestamp.valueOf(createdAt)};
        insertInMultiRowStatements("INSERT INTO send_record_log"
                + " (record_id, request_id, from_status, to_status, detail, created_at) VALUES ",
                "(?, ?, '', 'PENDING', 'test', ?)", count, rowValues);
    }

    /**
     * 插入 count 条 send_outbox 消息，返回它们的请求号
     */
    private List<String> insertSendOutbox(String prefix, int count, String status,
                                          LocalDateTime nextRetryAt, LocalDateTime updatedAt) {
        String row = "(?, 'notify-send-topic', '{}', ?, 0, ?, ?, ?)";
        Function<Integer, Object[]> rowValues = i -> new Object[]{prefix + "-" + i, status,
                Timestamp.valueOf(nextRetryAt), Timestamp.valueOf(updatedAt), Timestamp.valueOf(updatedAt)};
        insertInMultiRowStatements("INSERT INTO send_outbox"
                + " (request_id, topic, payload, status, retry_count, next_retry_at, created_at, updated_at) VALUES ", row, count,
                rowValues);
        List<String> requestIds = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            requestIds.add(prefix + "-" + i);
        }
        return requestIds;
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
