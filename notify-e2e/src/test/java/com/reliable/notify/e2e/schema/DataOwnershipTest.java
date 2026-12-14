package com.reliable.notify.e2e.schema;

import com.reliable.notify.test.MySqlServer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MySQLContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 数据所有权由数据库强制执行：每个服务用自己的账号连库，读别的服务的表会被 MySQL 拒绝。
 *
 * 「不准查别人的表」如果不只是约定，就得有一个测试在约定被打破时失败：
 * 哪天有人图省事在初始化脚本里多授了一个权限，或者把某个服务的账号换成了 root，这里会第一个红。
 * 账号和权限都来自 sql/03_accounts.sql，这里连的是 Testcontainers 按这个脚本新建的库，和 compose 环境是同一套
 *
 * 权限表（和 03_accounts.sql 一致）：
 * <pre>
 *   notify_api        notify_request 查、写     outbox_message 查、写、改、删     notify_template 只读
 *   notify_sender     send_record 查、写、改     send_record_log 查、写、删     send_outbox 查、写、改、删
 *   notify_scheduler  patent_fee 查、写
 * </pre>
 */
@Tag("mysql")
class DataOwnershipTest {

    /**
     * 每个账号对哪些表有哪些权限。表名 → 权限集合，顺序和 03_accounts.sql 里的一致
     */
    private static final Map<String, Map<String, List<String>>> OWNED = Map.of(
            "notify_api", Map.of(
                    "notify_request", List.of("SELECT", "INSERT"),
                    "outbox_message", List.of("SELECT", "INSERT", "UPDATE", "DELETE"),
                    "notify_template", List.of("SELECT")),
            "notify_sender", Map.of(
                    "send_record", List.of("SELECT", "INSERT", "UPDATE"),
                    "send_record_log", List.of("SELECT", "INSERT", "DELETE"),
                    "send_outbox", List.of("SELECT", "INSERT", "UPDATE", "DELETE"),
                    "sms_receipt", List.of("SELECT", "INSERT")),
            "notify_scheduler", Map.of(
                    "patent_fee", List.of("SELECT", "INSERT")));

    /**
     * 库里所有的表。任何一个账号对不在这个自己名下的表做任何事，都必须被拒绝
     */
    private static final List<String> ALL_TABLES = List.of(
            "notify_request", "notify_template", "outbox_message",
            "send_record", "send_record_log", "send_outbox", "sms_receipt",
            "patent_fee");

    private static final MySQLContainer<?> MYSQL = MySqlServer.get().container();

    @ParameterizedTest
    @ValueSource(strings = {"notify_api", "notify_sender", "notify_scheduler"})
    void testAccountCanReadItsOwnTables(String account) throws SQLException {
        try (Connection connection = connect(account)) {
            for (String table : OWNED.get(account).keySet()) {
                // 能查自己名下的表。否则「读别人的表被拒绝」那几条用例可能只是因为这个账号什么都读不了才通过的
                connection.createStatement().execute("SELECT * FROM " + table + " LIMIT 1");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"notify_api", "notify_sender", "notify_scheduler"})
    void testReadingAnotherServicesTableIsDenied(String account) {
        for (String table : ALL_TABLES) {
            if (OWNED.get(account).containsKey(table)) {
                continue;
            }
            SQLException ex = assertThrows(SQLException.class,
                    () -> read(account, table), "账号 " + account + " 不应该能读 " + table);
            assertDenied(ex, account, "SELECT", table);
        }
    }

    @Test
    void testSenderCannotTouchTheOutboxOrTheRequestTable() {
        // 单体时发送服务消费要回表读 notify_request 和 notify_template、推迟重投要写 outbox_message。
        // 这正是拆分后要靠数据库拦住的三件事，所以单独写出来
        assertDenied(assertThrows(SQLException.class, () -> read("notify_sender", "notify_request")),
                "notify_sender", "SELECT", "notify_request");
        assertDenied(assertThrows(SQLException.class, () -> read("notify_sender", "notify_template")),
                "notify_sender", "SELECT", "notify_template");
        assertDenied(assertThrows(SQLException.class, () -> write("notify_sender", outboxInsert("read-back"))),
                "notify_sender", "INSERT", "outbox_message");
    }

    @Test
    void testSchedulerCannotWriteNotificationTables() {
        // 单体时定时任务生成提醒是直接往 notify_request、outbox_message 里写；现在只能调接入服务的接口
        assertDenied(assertThrows(SQLException.class,
                        () -> write("notify_scheduler", "INSERT INTO notify_request (request_id, biz_key, template_code, channel, receivers, params) "
                                + "VALUES ('r1', 'b1', 'T', 'EMAIL', '[]', '{}')")),
                "notify_scheduler", "INSERT", "notify_request");
        assertDenied(assertThrows(SQLException.class, () -> write("notify_scheduler", outboxInsert("scheduler"))),
                "notify_scheduler", "INSERT", "outbox_message");
        assertDenied(assertThrows(SQLException.class, () -> read("notify_scheduler", "notify_request")),
                "notify_scheduler", "SELECT", "notify_request");
    }

    @Test
    void testSchedulerCannotDeleteLogsOrOutboxRows() {
        // 单体时过期数据清理在定时服务里，删的是 outbox_message 和 send_record_log；现在它只有触发的份
        assertDenied(assertThrows(SQLException.class,
                        () -> write("notify_scheduler", "DELETE FROM send_record_log")),
                "notify_scheduler", "DELETE", "send_record_log");
        assertDenied(assertThrows(SQLException.class,
                        () -> write("notify_scheduler", "DELETE FROM outbox_message")),
                "notify_scheduler", "DELETE", "outbox_message");
    }

    @Test
    void testApiCannotReadSendRecords() {
        // 链路查询接口要展示发送记录，但在接入服务这里读不到，只能向发送服务要
        assertDenied(assertThrows(SQLException.class, () -> read("notify_api", "send_record")),
                "notify_api", "SELECT", "send_record");
        assertDenied(assertThrows(SQLException.class, () -> read("notify_api", "send_record_log")),
                "notify_api", "SELECT", "send_record_log");
        assertDenied(assertThrows(SQLException.class, () -> read("notify_api", "send_outbox")),
                "notify_api", "SELECT", "send_outbox");
    }

    @Test
    void testNobodyHasPrivilegesBeyondWhatIsListed() {
        // 就算是对自己名下的表，没授予的操作也不行：权限是按操作逐个给的，不是「这张表归你所以你都能干」。
        // 比如发送记录和通知请求都不删，所以没有 DELETE
        assertDenied(assertThrows(SQLException.class, () -> write("notify_sender", "DELETE FROM send_record")),
                "notify_sender", "DELETE", "send_record");
        assertDenied(assertThrows(SQLException.class, () -> write("notify_api", "DELETE FROM notify_request")),
                "notify_api", "DELETE", "notify_request");
        assertDenied(assertThrows(SQLException.class, () -> write("notify_api", "DROP TABLE notify_template")),
                "notify_api", "DROP", "notify_template");
        assertDenied(assertThrows(SQLException.class, () -> write("notify_scheduler", "DELETE FROM patent_fee")),
                "notify_scheduler", "DELETE", "patent_fee");
    }

    @Test
    void testPrivilegesAreLimitedToThisDatabase() {
        // 账号只能看到 notify 这一个库，别的库（比如 mysql 系统库里的用户表）里的表一律碰不了
        SQLException ex = assertThrows(SQLException.class,
                () -> write("notify_api", "SELECT * FROM mysql.user LIMIT 1"));
        assertDenied(ex, "notify_api", "SELECT", "mysql.user");
    }

    // ====================================
    // 辅助方法
    // ====================================

    private static void assertDenied(SQLException ex, String account, String operation, String table) {
        // MySQL 拒绝权限：SQLState 42000（语法错误或访问规则被违反），错误码 1142（命令被拒绝）
        assertEquals("42000", ex.getSQLState(), "应该是「访问被拒绝」，实际是别的错误：" + ex.getMessage());
        assertEquals(1142, ex.getErrorCode(), "应该是「命令被拒绝」，实际是别的错误：" + ex.getMessage());
        String message = ex.getMessage();
        assertTrue(message.contains(operation + " command denied to user '" + account + "'"),
                "错误信息里应该写明是哪个账号、哪个操作被拒绝了，实际：" + message);
        assertTrue(message.contains("for table '" + table + "'") || message.contains("for table '" + table.split("\\.")[1] + "'"),
                "错误信息里应该写明是哪张表，实际：" + message);
    }

    private static Connection connect(String account) throws SQLException {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), account, account);
    }

    private static void read(String account, String table) throws SQLException {
        try (Connection connection = connect(account); Statement statement = connection.createStatement()) {
            statement.execute("SELECT * FROM " + table + " LIMIT 1");
        }
    }

    private static void write(String account, String sql) throws SQLException {
        try (Connection connection = connect(account); Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    /**
     * 往 outbox_message 里插一行。各列都给上值，保证语句本身没有问题：被拒绝只能是因为权限
     */
    private static String outboxInsert(String requestId) {
        return "INSERT INTO outbox_message (request_id, topic, payload, status, retry_count, next_retry_at) "
                + "VALUES ('" + requestId + "', 'notify-send-topic', '{}', 'NEW', 0, NOW())";
    }
}
