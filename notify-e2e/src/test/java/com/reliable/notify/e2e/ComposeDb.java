package com.reliable.notify.e2e;

import com.reliable.notify.test.EnvFile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.sql.Date;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 直接查 docker compose 里那个 MySQL。
 *
 * 用的是 root 账号，只给测试准备数据和对账用：测试要从外面看各个服务的表，不代表服务自己可以跨表读写
 * （服务用的是各自的账号，能碰哪些表由数据库的 GRANT 决定）
 */
public final class ComposeDb {

    private final JdbcTemplate jdbc;

    private ComposeDb() {
        // 端口、root 密码和 docker-compose.yml 里的保持一致（没有 .env 时就是那边的默认值）
        int port = EnvFile.getInt("MYSQL_PORT", 3306);
        String rootPassword = EnvFile.get("MYSQL_ROOT_PASSWORD", "root");
        jdbc = new JdbcTemplate(new DriverManagerDataSource(
                "jdbc:mysql://127.0.0.1:" + port + "/notify?useUnicode=true&characterEncoding=utf8", "root", rootPassword));
    }

    /**
     * 连接 compose 环境里的库
     */
    public static ComposeDb connect() {
        return new ComposeDb();
    }

    public boolean sendingWithContent(String id) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM send_record WHERE request_id=? AND status='SENDING' AND content<>''",
                Integer.class, id) == 1;
    }

    public int receipts(String id) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM sms_receipt WHERE request_id=?", Integer.class, id);
    }

    public void interruptBeforeWriteback(String id, Runnable interrupt) throws Exception {
        // 锁住这一条发送记录，回执事务仍能独立提交。故障只针对测试子进程。
        try (var connection = jdbc.getDataSource().getConnection()) {
            connection.setAutoCommit(false);
            try (var lock = connection.prepareStatement(
                    "SELECT id FROM send_record WHERE request_id=? AND status='SENDING' FOR UPDATE")) {
                lock.setString(1, id);
                try (var rows = lock.executeQuery()) {
                    if (!rows.next()) throw new AssertionError("未能锁定发送中的记录");
                }
                long limit = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(25);
                while (receipts(id) == 0 && System.nanoTime() < limit) Thread.sleep(100);
                if (receipts(id) != 1) throw new AssertionError("未收到供应商回执");
                interrupt.run();
            } finally {
                connection.rollback();
            }
        }
        jdbc.update("UPDATE send_record SET updated_at=DATE_SUB(NOW(), INTERVAL 10 MINUTE) WHERE request_id=?", id);
    }

    public void createUrgentEmail(String code) {
        jdbc.update("INSERT INTO notify_template(code,channel,title,content,urgent) VALUES (?, 'EMAIL', 'urgent', 'test', 1)", code);
    }

    public void deleteUrgentEmail(String code) {
        jdbc.update("DELETE FROM notify_template WHERE code=? AND urgent=1", code);
    }

    // ====================================
    // 通知相关的表
    // ====================================

    /**
     * @return 这个业务键对应的请求号；没有这样一条请求时返回 null
     */
    public String requestIdByBizKey(String bizKey) {
        List<String> ids = jdbc.queryForList("SELECT request_id FROM notify_request WHERE biz_key = ?", String.class, bizKey);
        return ids.isEmpty() ? null : ids.get(0);
    }

    /**
     * @return 这个业务键在 notify_request 里有几行（正常最多 1 行：biz_key 上有唯一索引）
     */
    public long countRequestsByBizKey(String bizKey) {
        Long count = jdbc.queryForObject("SELECT COUNT(*) FROM notify_request WHERE biz_key = ?", Long.class, bizKey);
        return count != null ? count : 0;
    }

    /**
     * 整个 outbox 表里处于这个状态的有多少行
     */
    public long countOutbox(String status) {
        Long count = jdbc.queryForObject("SELECT COUNT(*) FROM outbox_message WHERE status = ?", Long.class, status);
        return count != null ? count : 0;
    }

    /**
     * @return 一个请求的 outbox 消息的状态；一条都没有时返回 null
     */
    public String outboxStatus(String requestId) {
        List<String> statuses = jdbc.queryForList(
                "SELECT status FROM outbox_message WHERE request_id = ? ORDER BY id", String.class, requestId);
        return statuses.isEmpty() ? null : statuses.get(0);
    }

    /**
     * @return 这些请求对应的 outbox 消息里，处于指定状态的有多少条
     */
    public long countOutbox(List<String> requestIds, String status) {
        if (requestIds.isEmpty()) {
            return 0;
        }
        String placeholders = String.join(",", Collections.nCopies(requestIds.size(), "?"));
        List<Object> args = new ArrayList<>(requestIds);
        args.add(status);
        Long count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM outbox_message WHERE request_id IN (" + placeholders + ") AND status = ?",
                Long.class, args.toArray());
        return count != null ? count : 0;
    }

    /** 按批核对每个请求恰好有一条成功短信，避免逐条 HTTP 查询给压测增加额外负载。 */
    public long successfulSmsRequests(List<String> ids) {
        if (ids.isEmpty()) {
            return 0;
        }
        String slots = String.join(",", Collections.nCopies(ids.size(), "?"));
        return jdbc.queryForObject("SELECT COUNT(*) FROM (SELECT request_id FROM send_record "
                + "WHERE request_id IN (" + slots + ") GROUP BY request_id HAVING COUNT(*) = 1 "
                + "AND MAX(channel) = 'SMS' AND MAX(status) = 'SUCCESS' AND MAX(attempts) = 1) ok",
                Long.class, ids.toArray());
    }

    /**
     * @return 一个请求有几条发送记录（消费者还没处理到时是 0）
     */
    public long countSendRecords(String requestId) {
        Long count = jdbc.queryForObject("SELECT COUNT(*) FROM send_record WHERE request_id = ?", Long.class, requestId);
        return count != null ? count : 0;
    }

    /**
     * @return 这些请求对应的发送记录里，还没到终态的有多少条（终态见 ComposeTestBase）
     */
    public long countSendRecordsNotIn(List<String> requestIds, List<String> statuses) {
        if (requestIds.isEmpty()) {
            return 0;
        }
        String placeholders = String.join(",", Collections.nCopies(requestIds.size(), "?"));
        String statusPlaceholders = String.join(",", Collections.nCopies(statuses.size(), "?"));
        List<Object> args = new ArrayList<>(requestIds);
        args.addAll(statuses);
        Long count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM send_record WHERE request_id IN (" + placeholders + ") AND status IN ("
                        + statusPlaceholders + ")", Long.class, args.toArray());
        return count != null ? count : 0;
    }

    /**
     * 把一个请求的 outbox 行直接改成 SENT。只给预热消息用，见 ComposeTestBase#warmUpPipeline
     */
    public void markOutboxSent(String requestId) {
        jdbc.update("UPDATE outbox_message SET status = 'SENT' WHERE request_id = ? AND status = 'NEW'", requestId);
    }

    /**
     * 删掉这些请求在四张表里的数据。用例结束时调用，不把测试数据留在开发用的库里
     */
    public void deleteNotifications(List<String> requestIds) {
        if (requestIds.isEmpty()) {
            return;
        }
        String placeholders = String.join(",", Collections.nCopies(requestIds.size(), "?"));
        Object[] args = requestIds.toArray();
        jdbc.update("DELETE FROM sms_receipt WHERE request_id IN (" + placeholders + ")", args);
        jdbc.update("DELETE FROM send_record_log WHERE request_id IN (" + placeholders + ")", args);
        jdbc.update("DELETE FROM send_record WHERE request_id IN (" + placeholders + ")", args);
        jdbc.update("DELETE FROM notify_request WHERE request_id IN (" + placeholders + ")", args);
        jdbc.update("DELETE FROM outbox_message WHERE request_id IN (" + placeholders + ")", args);
        // 发送服务自己写的延迟投递消息（被推迟、人工补偿、超时重发时写的）
        jdbc.update("DELETE FROM send_outbox WHERE request_id IN (" + placeholders + ")", args);
    }

    // ====================================
    // 演示用的年费记录
    // ====================================

    /**
     * 直接往 patent_fee 里插一条年费记录（绕过接口，不用管参数校验）
     *
     * @return 新记录的 ID
     */
    public long insertPatentFee(String patentNo, String patentName, String ownerName, String ownerEmail, String ownerPhone,
                         LocalDate dueDate) {
        jdbc.update("INSERT INTO patent_fee (patent_no, patent_name, owner_name, owner_email, owner_phone, due_date) "
                        + "VALUES (?, ?, ?, ?, ?, ?)",
                patentNo, patentName, ownerName, ownerEmail, ownerPhone, Date.valueOf(dueDate));
        Long id = jdbc.queryForObject("SELECT id FROM patent_fee WHERE patent_no = ?", Long.class, patentNo);
        if (id == null) {
            throw new IllegalStateException("年费记录插入后查不到：" + patentNo);
        }
        return id;
    }

    public LocalDate patentFeeDueDate(long id) {
        Date dueDate = jdbc.queryForObject("SELECT due_date FROM patent_fee WHERE id = ?", Date.class, id);
        if (dueDate == null) {
            throw new IllegalStateException("查不到年费记录：" + id);
        }
        return dueDate.toLocalDate();
    }

    public void deletePatentFee(long id) {
        jdbc.update("DELETE FROM patent_fee WHERE id = ?", id);
    }

    /**
     * 库里现在所有未缴费的年费记录数。提醒扫描会把它们全都扫一遍
     */
    public long countUnpaidPatentFees() {
        Long count = jdbc.queryForObject("SELECT COUNT(*) FROM patent_fee WHERE paid = 0", Long.class);
        return count != null ? count : 0;
    }
}
