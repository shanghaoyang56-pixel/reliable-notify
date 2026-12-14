package com.reliable.notify.sender.channel;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** 模拟供应商的受理动作独立提交，不能随业务回写失败一起回滚。 */
@Component
public class SmsReceipts {
    private final JdbcTemplate jdbc;

    public SmsReceipts(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public boolean accepted(String requestId, long recordId) {
        return Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM sms_receipt WHERE request_id=? AND record_id=?)",
                Boolean.class, requestId, recordId));
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean accept(String requestId, long recordId) {
        try {
            jdbc.update("INSERT INTO sms_receipt(request_id,record_id) VALUES (?,?)", requestId, recordId);
            return true;
        } catch (DuplicateKeyException duplicate) {
            return false;
        }
    }
}
