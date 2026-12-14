package com.reliable.notify.e2e.schema;

import com.reliable.notify.test.MySqlServer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 初始化脚本（sql/01_schema.sql、sql/02_init_data.sql）的回归测试。
 *
 * 这两个脚本只在数据卷为空的时候执行一次。本地那个库可能是以前初始化、后来手工打过补丁的，
 * 它能跑说明不了「别人克隆仓库、docker compose up 之后的库也能跑」。
 * Testcontainers 每次都从这两个脚本新建库，所以在这里验证的就是全新环境
 *
 * 放在跨服务的测试模块里：表分属三个服务，这些表建得对不对不是哪一个服务自己的测试该管的事。
 * 这里不启动任何服务，直接用 root 账号查库
 */
@Tag("mysql")
class SchemaScriptTest {

    private final JdbcTemplate jdbcTemplate = MySqlServer.get().rootJdbcTemplate();

    @Test
    void testEveryTableTheCodeUsesIsCreated() {
        // 顺序是 MySQL 按表名排序的结果
        List<String> expected = List.of("notify_request", "notify_template", "outbox_message",
                "patent_fee", "send_outbox", "send_record", "send_record_log", "sms_receipt");
        assertEquals(expected, queryStrings(
                "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() ORDER BY TABLE_NAME"));
    }

    @Test
    void testLaterAddedColumnsAndTablesAreInTheInitScript() {
        // 第 3 周新增的结构。只在本地库上 ALTER、忘了写进脚本的话，这里会第一个失败
        assertEquals(List.of("patent_fee"), queryStrings(
                "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'patent_fee'"));
        assertEquals("tinyint", queryString(
                "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = 'notify_template' AND COLUMN_NAME = 'urgent'"));
        assertEquals("0", queryString(
                "SELECT COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = 'notify_template' AND COLUMN_NAME = 'urgent'"));
        assertEquals("int", queryString(
                "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = 'send_record' AND COLUMN_NAME = 'defer_count'"));
        assertEquals("0", queryString(
                "SELECT COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = 'send_record' AND COLUMN_NAME = 'defer_count'"));
    }

    @Test
    void testTimestampsHaveMillisecondPrecision() {
        // 压测时「端到端延迟」= 发送成功日志的时间 − 请求落库的时间。这两列只精确到秒的话量不出来
        assertEquals("datetime(3)", queryString(
                "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = 'notify_request' AND COLUMN_NAME = 'created_at'"));
        assertEquals("datetime(3)", queryString(
                "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = 'send_record_log' AND COLUMN_NAME = 'created_at'"));
        assertEquals("CURRENT_TIMESTAMP(3)", queryString(
                "SELECT COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = 'send_record_log' AND COLUMN_NAME = 'created_at'"));
    }

    @Test
    void testCleanupIndexesAreInTheInitScript() {
        // 清理任务找过期数据靠这两个索引，缺了的话每一批都要扫一大段数据。和清理任务一起加的索引，后来只 ALTER 了本地库、
        // 忘了写进脚本的话，这里会第一个失败
        assertEquals("status,next_retry_at", queryString(
                "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) FROM information_schema.STATISTICS"
                        + " WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_message'"
                        + " AND INDEX_NAME = 'idx_status_next_retry'"));
        assertEquals("created_at", queryString(
                "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) FROM information_schema.STATISTICS"
                        + " WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'send_record_log'"
                        + " AND INDEX_NAME = 'idx_created_at'"));
    }

    @Test
    void testDeferredRedeliveryTableIsInTheInitScript() {
        // 拆分后才有的表：发送服务自己的本地消息表。只在本地库上建了、忘了写进脚本的话，这里会第一个失败
        assertEquals(List.of("id", "request_id", "topic", "payload", "status", "retry_count", "next_retry_at",
                "created_at", "updated_at"), queryStrings(
                "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = 'send_outbox' ORDER BY ORDINAL_POSITION"));
        assertEquals("status,next_retry_at", queryString(
                "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) FROM information_schema.STATISTICS"
                        + " WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'send_outbox'"
                        + " AND INDEX_NAME = 'idx_status_next_retry'"));
        assertEquals("request_id", queryString(
                "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) FROM information_schema.STATISTICS"
                        + " WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'send_outbox'"
                        + " AND INDEX_NAME = 'idx_request_id'"));
    }

    @Test
    void testServiceAccountsAreCreatedByTheInitScript() {
        // 三个业务服务各自的账号都在。应用连库用的就是它们（application.yml 里配的），少了哪个对应的服务就连不上库
        assertEquals(List.of("notify_api", "notify_scheduler", "notify_sender"), queryStrings(
                "SELECT user FROM mysql.user WHERE user LIKE 'notify\\_%' ORDER BY user"));
    }

    @Test
    void testChineseInCommentsIsNotGarbled() {
        // 脚本是 UTF-8 的，镜像里的 mysql 客户端默认按 latin1 读。脚本开头不写 SET NAMES utf8mb4 的话，
        // 注释和模板里的中文都会被错误转码后存进库
        assertEquals("实际调用渠道的次数", columnComment("send_record", "attempts"));
        assertEquals("被推迟重投的次数：渠道限流、夜间屏蔽。下一次要等多久按它递增",
                columnComment("send_record", "defer_count"));
        assertEquals("是否紧急：0 否，1 是。紧急的通知不受夜间屏蔽影响",
                columnComment("notify_template", "urgent"));
        assertEquals("发送服务的本地消息表：被推迟的、人工补偿的、超时重发的消息", queryString(
                "SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = 'send_outbox'"));
        assertEquals("专利年费记录（演示用的业务数据）", queryString(
                "SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = 'patent_fee'"));
    }

    @Test
    void testChineseInSeedTemplatesIsNotGarbled() {
        // 模板里的中文是对的。模板渲染出来的内容对不对，见 SendRecordConsumeTest
        assertEquals("【年费到期提醒】您的专利 ${patentName} 将于 ${dueDate} 到期", queryString(
                "SELECT title FROM notify_template WHERE code = 'PATENT_FEE_DUE_EMAIL'"));
        assertEquals("【专利平台】您好，您名下的专利${patentName}年费将于${dueDate}到期，请及时缴费。", queryString(
                "SELECT content FROM notify_template WHERE code = 'PATENT_FEE_DUE_SMS'"));
    }

    private String columnComment(String table, String column) {
        return queryString("SELECT COLUMN_COMMENT FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"
                + " AND TABLE_NAME = '" + table + "' AND COLUMN_NAME = '" + column + "'");
    }

    private String queryString(String sql) {
        return jdbcTemplate.queryForObject(sql, String.class);
    }

    private List<String> queryStrings(String sql) {
        return jdbcTemplate.queryForList(sql, String.class);
    }
}
