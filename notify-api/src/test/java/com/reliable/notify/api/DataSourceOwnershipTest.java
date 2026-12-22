package com.reliable.notify.api;

import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 接入服务真的只能读写自己的表。
 *
 * DataOwnershipTest（notify-e2e）验证的是「账号」的权限；这里验证的是「应用」：服务启动时拿 application.yml 里的账号
 * 连上库，用这个连接去读别的服务的表，会被数据库拒绝。要是有人把配置里的账号换成了 root 或者别的权限大的账号，这里会失败
 */
@Tag("mysql")
// 转发器关掉（间隔调到 1 小时），NameServer 指向一个没人监听的端口：这里只看数据库权限
@SpringBootTest(properties = {
        "notify.outbox.scan-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
class DataSourceOwnershipTest extends IntegrationTestBase {

    /**
     * 归发送服务和定时服务的表。接入服务对它们没有任何权限
     */
    private static final List<String> OTHER_SERVICES_TABLES = List.of(
            "send_record", "send_record_log", "send_outbox", "patent_fee");

    @Resource
    private DataSource dataSource;

    @Test
    void testConnectsWithTheApiAccount() {
        assertEquals("notify_api@%", new JdbcTemplate(dataSource).queryForObject("SELECT CURRENT_USER()", String.class),
                "接入服务应该用它自己的账号连库，见 application.yml 的 spring.datasource.username");
    }

    @Test
    void testCanReadItsOwnTables() {
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        for (String table : List.of("notify_request", "outbox_message", "notify_template")) {
            jdbcTemplate.queryForList("SELECT * FROM " + table + " LIMIT 1");
        }
    }

    @Test
    void testReadingAnotherServicesTableIsDenied() {
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        for (String table : OTHER_SERVICES_TABLES) {
            // 链路查询接口要展示发送记录，但接入服务自己读不到，只能向发送服务要
            DataAccessException ex = assertThrows(DataAccessException.class,
                    () -> jdbcTemplate.queryForList("SELECT * FROM " + table + " LIMIT 1"),
                    "接入服务不应该能读 " + table);
            // Spring 把 SQLException 包了一层，具体原因在最里面那个异常里
            assertTrue(NestedExceptionUtils.getMostSpecificCause(ex).getMessage().contains("command denied to user 'notify_api'"),
                    "应该是因为权限被数据库拒绝，实际是别的错误：" + NestedExceptionUtils.getMostSpecificCause(ex).getMessage());
        }
    }

    @Test
    void testWritingAnotherServicesTableIsDenied() {
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        DataAccessException ex = assertThrows(DataAccessException.class, () -> jdbcTemplate.update(
                "INSERT INTO send_record (request_id, channel, receiver, status, fail_reason, attempts, defer_count) "
                        + "VALUES ('" + UUID.randomUUID().toString().replace("-", "") + "', 'EMAIL', 'a@example.com', 'PENDING', '', 0, 0)"));
        // Spring 把 SQLException 包了一层，具体原因在最里面那个异常里
        assertTrue(NestedExceptionUtils.getMostSpecificCause(ex).getMessage().contains("command denied to user 'notify_api'"),
                "应该是因为权限被数据库拒绝，实际是别的错误：" + NestedExceptionUtils.getMostSpecificCause(ex).getMessage());
    }

    @Test
    void testCanWriteItsOwnTables() {
        // 自己名下的表，授了的操作都做得成。否则上面几条「被拒绝」的用例可能只是因为这个账号什么都做不了才通过的
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        String requestId = UUID.randomUUID().toString().replace("-", "");
        jdbcTemplate.update("INSERT INTO notify_request (request_id, biz_key, template_code, channel, receivers, params) "
                + "VALUES (?, ?, 'PATENT_FEE_DUE_EMAIL', 'EMAIL', '[]', '{}')", requestId, "ownership:" + requestId);
        jdbcTemplate.update("INSERT INTO outbox_message (request_id, topic, payload, status, retry_count, next_retry_at) "
                + "VALUES (?, 'notify-send-topic', '{}', 'NEW', 0, NOW())", requestId);
        jdbcTemplate.update("UPDATE outbox_message SET status = 'SENT' WHERE request_id = ?", requestId);
        jdbcTemplate.update("DELETE FROM outbox_message WHERE request_id = ?", requestId);
        // notify_request 这一行接入服务的账号删不掉（没有授 DELETE，见 sql/03_accounts.sql），用 root 删。
        // 不删的话它会留在这个模块共用的测试库里：NotifySendRollbackTest 数的是整张表的行数，排在它后面的那次就会失败
        new JdbcTemplate(rootDataSource()).update("DELETE FROM notify_request WHERE request_id = ?", requestId);
    }
}
