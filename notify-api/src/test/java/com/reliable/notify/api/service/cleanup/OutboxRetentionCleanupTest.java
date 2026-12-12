package com.reliable.notify.api.service.cleanup;

import com.reliable.notify.api.dal.mysql.OutboxMessageMapper;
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

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 接入服务的过期数据清理（只清 outbox_message）+ 真实 MySQL。
 * 验证的是「哪些行会被删、哪些不会」「分批是不是按预期生效」。
 * 停顿、到上限就停、触发之后在后台跑、上一轮没跑完时不重复触发这些判断见 notify-common 的 RetentionCleanupWorkerTest
 *
 * 这几个用例原来在定时服务的 RetentionCleanupTest 里（单体时清理任务删的是两个服务的表）。
 * 拆分后定时服务只负责触发，删 outbox_message 的是接入服务自己，所以用例跟着搬了过来
 */
@Tag("mysql")
// 转发器关掉（notify.outbox.enabled=false），NameServer 指向一个没人监听的端口：
// 这里造的待投递消息是给清理任务看的，不需要被投递
@SpringBootTest(properties = {
        "notify.outbox.enabled=false",
        "rocketmq.name-server=127.0.0.1:19876"
})
class OutboxRetentionCleanupTest extends IntegrationTestBase {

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
    private OutboxBatchDeleter deleter;
    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private JdbcTemplate jdbcTemplate;

    /**
     * 每个用例用自己的执行者，上一轮是不是还在跑这类状态不会在用例之间串
     */
    private RetentionCleanupWorker worker;

    @BeforeEach
    void createWorker() {
        worker = new RetentionCleanupWorker("接入服务（测试）", List.of(
                new RetentionCleanupWorker.Table("outbox_message", deleter::deleteSentBefore)));
    }

    @BeforeEach
    @AfterEach
    void cleanTables() {
        clearTables("outbox_message");
    }

    // ====================================
    // 删什么、留什么
    // ====================================

    @Test
    void testOnlyExpiredSentMessagesAreDeletedAndTheRestIsLeftAlone() throws Exception {
        // 过期的、已投递成功的 outbox 消息 2500 条。每批 1000 条，要删 3 批：1000 + 1000 + 500
        insertOutbox("exp", 2500, "SENT", EXPIRED, EXPIRED);
        // 下面三种都不该删
        List<String> recentSent = insertOutbox("kept", 2, "SENT", KEPT, KEPT);
        List<String> notSent = insertOutbox("new", 3, "NEW", EXPIRED, EXPIRED);
        // 很早就写入、但最近才投递成功：next_retry_at 早于截止时间，投递成功的时间（updated_at）晚于它。不该删
        List<String> sentLate = insertOutbox("late", 1, "SENT", EXPIRED, KEPT);

        RetentionCleanupWorker.Report report = worker.cleanup(new RetentionCleanupRequest(CUTOFF, 1000, 1000, 0));

        assertEquals(1, report.tables().size());
        assertEquals("outbox_message", report.tables().get(0).table());
        assertEquals(2500, report.tables().get(0).deleted(), "outbox 删掉的条数");
        assertEquals(3, report.tables().get(0).batches(), "批数：1000 + 1000 + 500，最后一批没删满");
        assertEquals(2500, report.deleted());

        // 没过期的、还没投递的 outbox 消息一条不少
        Set<String> expected = new HashSet<>(recentSent);
        expected.addAll(notSent);
        expected.addAll(sentLate);
        assertEquals(expected, new HashSet<>(jdbcTemplate.queryForList("SELECT request_id FROM outbox_message", String.class)),
                "只剩没过期和还没投递的 outbox 消息");

        // 再清一轮：没有可删的了，也不该多出任何一批
        RetentionCleanupWorker.Report again = worker.cleanup(new RetentionCleanupRequest(CUTOFF, 1000, 1000, 0));
        assertEquals(0, again.deleted(), "第二轮没有可删的");
        assertEquals(0, again.tables().get(0).batches(), "没删到东西的那一次不算一批");
    }

    @Test
    void testStopsAfterMaxBatchesAndTheRestIsDeletedInTheNextRun() throws Exception {
        insertOutbox("exp", 2500, "SENT", EXPIRED, EXPIRED);

        // 一轮最多删 2 批：删掉 2000 条就停，剩下的 500 条还在
        RetentionCleanupWorker.Report first = worker.cleanup(new RetentionCleanupRequest(CUTOFF, 1000, 2, 0));
        assertEquals(2000, first.deleted(), "第一轮删掉的条数");
        assertEquals(2, first.tables().get(0).batches(), "第一轮到上限就停了");
        assertEquals(500L, countRows(), "第一轮没删完的");

        // 下一轮接着删
        RetentionCleanupWorker.Report second = worker.cleanup(new RetentionCleanupRequest(CUTOFF, 1000, 1000, 0));
        assertEquals(500, second.deleted(), "第二轮删掉的条数");
        assertEquals(1, second.tables().get(0).batches(), "第二轮只剩一批");
        assertEquals(0L, countRows(), "第二轮之后删完了");
    }

    // ====================================
    // 造数据
    // ====================================

    private long countRows() {
        return jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_message", Long.class);
    }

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
