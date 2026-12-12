package com.reliable.notify.scheduler;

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
 * 定时服务真的只能读写 patent_fee 这一张表。
 *
 * DataOwnershipTest（notify-e2e）验证的是「账号」的权限；这里验证的是「应用」：服务启动时拿 application.yml 里的账号
 * 连上库，用这个连接去读写别的服务的表，会被数据库拒绝。要是有人把配置里的账号换成了 root 或者别的权限大的账号，这里会失败
 *
 * 单体时定时服务生成提醒是直接写 notify_request 和 outbox_message，清理任务是直接删 outbox_message 和 send_record_log。
 * 这四件事正是拆分后要靠数据库拦住的：现在生成提醒走接入服务的发送接口，清理是通知各个服务自己去删
 */
@Tag("mysql")
// NameServer 指向一个没人监听的端口：这里只看数据库权限
@SpringBootTest(properties = "rocketmq.name-server=127.0.0.1:19876")
class DataSourceOwnershipTest extends IntegrationTestBase {

    /**
     * 归接入服务和发送服务的表。定时服务对它们没有任何权限
     */
    private static final List<String> OTHER_SERVICES_TABLES = List.of(
            "notify_request", "notify_template", "outbox_message",
            "send_record", "send_record_log", "send_outbox");

    @Resource
    private DataSource dataSource;

    @Test
    void testConnectsWithTheSchedulerAccount() {
        assertEquals("notify_scheduler@%", new JdbcTemplate(dataSource).queryForObject("SELECT CURRENT_USER()", String.class),
                "定时服务应该用它自己的账号连库，见 application.yml 的 spring.datasource.username");
    }

    @Test
    void testReadingAnotherServicesTableIsDenied() {
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        for (String table : OTHER_SERVICES_TABLES) {
            DataAccessException ex = assertThrows(DataAccessException.class,
                    () -> jdbcTemplate.queryForList("SELECT * FROM " + table + " LIMIT 1"),
                    "定时服务不应该能读 " + table);
            assertTrue(NestedExceptionUtils.getMostSpecificCause(ex).getMessage().contains("command denied to user 'notify_scheduler'"),
                    "应该是因为权限被数据库拒绝，实际是别的错误：" + NestedExceptionUtils.getMostSpecificCause(ex).getMessage());
        }
    }

    @Test
    void testWritingNotificationTablesIsDenied() {
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        String requestId = UUID.randomUUID().toString().replace("-", "");
        DataAccessException ex = assertThrows(DataAccessException.class, () -> jdbcTemplate.update(
                "INSERT INTO notify_request (request_id, biz_key, template_code, channel, receivers, params) "
                        + "VALUES (?, ?, 'PATENT_FEE_DUE_EMAIL', 'EMAIL', '[]', '{}')", requestId, "ownership:" + requestId));
        assertTrue(NestedExceptionUtils.getMostSpecificCause(ex).getMessage().contains("command denied to user 'notify_scheduler'"),
                "应该是因为权限被数据库拒绝，实际是别的错误：" + NestedExceptionUtils.getMostSpecificCause(ex).getMessage());
        DataAccessException delete = assertThrows(DataAccessException.class,
                () -> jdbcTemplate.update("DELETE FROM send_record_log"));
        assertTrue(NestedExceptionUtils.getMostSpecificCause(delete).getMessage().contains("command denied to user 'notify_scheduler'"),
                "应该是因为权限被数据库拒绝，实际是别的错误：" + NestedExceptionUtils.getMostSpecificCause(delete).getMessage());
    }

    @Test
    void testCanReadWriteItsOwnTable() {
        // 自己名下的表，授了的操作都做得成。否则上面几条「被拒绝」的用例可能只是因为这个账号什么都做不了才通过的
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        jdbcTemplate.update("INSERT INTO patent_fee (patent_no, patent_name, owner_name, owner_email, owner_phone, due_date) "
                + "VALUES ('ZL-OWNERSHIP', '某种电池', '张三', 'a@example.com', '', '2030-01-01')");
        assertEquals("张三", jdbcTemplate.queryForObject(
                "SELECT owner_name FROM patent_fee WHERE patent_no = 'ZL-OWNERSHIP'", String.class));
        clearTables("patent_fee");
    }
}
