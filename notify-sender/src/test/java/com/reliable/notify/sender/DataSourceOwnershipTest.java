package com.reliable.notify.sender;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.sender.dal.dataobject.SendOutboxMessageDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.sender.dal.mysql.SendOutboxMessageMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordMapper;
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
 * 发送服务真的只能读写自己的表。
 *
 * DataOwnershipTest（notify-e2e）验证的是「账号」的权限；这里验证的是「应用」：服务启动时拿 application.yml 里的账号
 * 连上库，用这个连接去读别的服务的表，会被数据库拒绝。要是有人把配置里的账号换成了 root 或者别的权限大的账号，这里会失败
 *
 * 单体时发送服务消费要回表读 notify_request 和 notify_template、推迟重投要写 outbox_message，
 * 这三件事正是拆分后要靠数据库拦住的
 */
@Tag("mysql")
// NameServer 指向一个没人监听的端口：这里只看数据库权限
@SpringBootTest(properties = "rocketmq.name-server=127.0.0.1:19876")
class DataSourceOwnershipTest extends IntegrationTestBase {

    /**
     * 归接入服务和定时服务的表。发送服务对它们没有任何权限
     */
    private static final List<String> OTHER_SERVICES_TABLES = List.of(
            "notify_request", "notify_template", "outbox_message", "patent_fee");

    @Resource
    private DataSource dataSource;
    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private SendOutboxMessageMapper sendOutboxMessageMapper;

    @Test
    void testConnectsWithTheSenderAccount() {
        assertEquals("notify_sender@%", new JdbcTemplate(dataSource).queryForObject("SELECT CURRENT_USER()", String.class),
                "发送服务应该用它自己的账号连库，见 application.yml 的 spring.datasource.username");
    }

    @Test
    void testReadingAnotherServicesTableIsDenied() {
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        for (String table : OTHER_SERVICES_TABLES) {
            DataAccessException ex = assertThrows(DataAccessException.class,
                    () -> jdbcTemplate.queryForList("SELECT * FROM " + table + " LIMIT 1"),
                    "发送服务不应该能读 " + table);
            assertTrue(NestedExceptionUtils.getMostSpecificCause(ex).getMessage().contains("command denied to user 'notify_sender'"),
                    "应该是因为权限被数据库拒绝，实际是别的错误：" + NestedExceptionUtils.getMostSpecificCause(ex).getMessage());
        }
    }

    @Test
    void testWritingTheOutboxIsDenied() {
        // 单体时被限流、被夜间屏蔽推迟的消息是写进 outbox_message 的。现在只能写发送服务自己的 send_outbox
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        DataAccessException ex = assertThrows(DataAccessException.class, () -> jdbcTemplate.update(
                "INSERT INTO outbox_message (request_id, topic, payload, status, retry_count, next_retry_at) "
                        + "VALUES ('x', 'notify-send-topic', '{}', 'NEW', 0, NOW())"));
        assertTrue(NestedExceptionUtils.getMostSpecificCause(ex).getMessage().contains("command denied to user 'notify_sender'"),
                "应该是因为权限被数据库拒绝，实际是别的错误：" + NestedExceptionUtils.getMostSpecificCause(ex).getMessage());
    }

    @Test
    void testCanReadWriteItsOwnTables() {
        // 自己名下的表，授了的操作都做得成。否则上面几条「被拒绝」的用例可能只是因为这个账号什么都做不了才通过的
        String requestId = UUID.randomUUID().toString().replace("-", "");
        SendRecordDO record = new SendRecordDO();
        record.setRequestId(requestId);
        record.setChannel("EMAIL");
        record.setReceiver("ownership@example.com");
        record.setStatus("PENDING");
        record.setFailReason("");
        record.setAttempts(0);
        sendRecordMapper.insert(record);
        sendRecordMapper.updateContent(record.getId(), "内容");

        SendRecordLogDO log = new SendRecordLogDO();
        log.setRecordId(record.getId());
        log.setRequestId(requestId);
        log.setFromStatus("");
        log.setToStatus("PENDING");
        log.setDetail("test");
        sendRecordLogMapper.insert(log);

        SendOutboxMessageDO outbox = new SendOutboxMessageDO();
        outbox.setRequestId(requestId);
        outbox.setTopic("notify-send-topic");
        outbox.setPayload("{}");
        outbox.setStatus("NEW");
        outbox.setRetryCount(0);
        sendOutboxMessageMapper.insert(outbox);
        assertEquals(1L, sendOutboxMessageMapper.selectCount(
                Wrappers.lambdaQuery(SendOutboxMessageDO.class).eq(SendOutboxMessageDO::getRequestId, requestId)).longValue());

        clearTables("send_record_log", "send_record", "send_outbox");
    }

    @Test
    void testSendRecordsAreNeverDeletedByTheService() {
        // send_record 不删：每条通知的最终状态在这里。所以发送服务的账号对它没有 DELETE
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        DataAccessException ex = assertThrows(DataAccessException.class,
                () -> jdbcTemplate.update("DELETE FROM send_record"));
        assertTrue(NestedExceptionUtils.getMostSpecificCause(ex).getMessage().contains("command denied to user 'notify_sender'"),
                "应该是因为权限被数据库拒绝，实际是别的错误：" + NestedExceptionUtils.getMostSpecificCause(ex).getMessage());
    }
}
