USE notify;

CREATE TABLE IF NOT EXISTS sms_receipt (
    request_id VARCHAR(64) NOT NULL,
    record_id BIGINT NOT NULL,
    accepted_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (request_id, record_id)
) ENGINE=InnoDB COMMENT='模拟短信供应商受理回执，唯一键即幂等键';
GRANT SELECT, INSERT ON notify.sms_receipt TO 'notify_sender'@'%';
