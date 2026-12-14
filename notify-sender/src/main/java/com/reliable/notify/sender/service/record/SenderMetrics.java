package com.reliable.notify.sender.service.record;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionalEventListener;

@Component
public class SenderMetrics {
    record Transition(String from, String to) {}
    private record Snapshot(long ready, long delayed, long oldest, long dead, long unknown, long timestamp) {}

    private final MeterRegistry meters;
    private final JdbcTemplate jdbc;
    private volatile Snapshot snapshot = new Snapshot(0, 0, 0, 0, 0, 0);

    public long readyBacklog() {
        Snapshot current = snapshot;
        long age = System.currentTimeMillis() / 1000 - current.timestamp();
        return age >= 0 && age < 45 ? current.ready() : -1;
    }

    public SenderMetrics(MeterRegistry meters, JdbcTemplate jdbc) {
        this.meters = meters;
        this.jdbc = jdbc;
        meters.gauge("notify.sender.outbox.ready", this, m -> m.snapshot.ready());
        meters.gauge("notify.sender.outbox.delayed", this, m -> m.snapshot.delayed());
        meters.gauge("notify.sender.outbox.overdue.seconds", this, m -> m.snapshot.oldest());
        meters.gauge("notify.sender.records.unknown", this, m -> m.snapshot.unknown());
        meters.gauge("notify.sender.records.dead", this, m -> m.snapshot.dead());
        meters.gauge("notify.sender.snapshot.timestamp.seconds", this, m -> m.snapshot.timestamp());
    }

    // 事务提交后才计数。标签只有状态枚举，不包含请求号和接收人。
    @TransactionalEventListener
    public void committed(Transition event) {
        meters.counter("notify.sender.transitions", "from", event.from().isEmpty() ? "NEW" : event.from(),
                "to", event.to()).increment();
    }

    // 抓取只读快照，避免每次 Prometheus 请求都查询业务库。失败时保留上次的时间戳。
    @Scheduled(fixedDelayString = "${notify.metrics.refresh-ms:15000}")
    public void refresh() {
        snapshot = jdbc.queryForObject("""
                SELECT COUNT(CASE WHEN next_retry_at <= NOW() THEN 1 END),
                       COUNT(CASE WHEN next_retry_at > NOW() THEN 1 END),
                       GREATEST(0, IFNULL(TIMESTAMPDIFF(SECOND, MIN(next_retry_at), NOW()), 0)),
                       (SELECT COUNT(*) FROM send_record WHERE status = 'DEAD'),
                       (SELECT COUNT(*) FROM send_record WHERE status = 'UNKNOWN'),
                       UNIX_TIMESTAMP()
                FROM send_outbox WHERE status = 'NEW'
                """, (rs, row) -> new Snapshot(rs.getLong(1), rs.getLong(2), rs.getLong(3),
                        rs.getLong(4), rs.getLong(5), rs.getLong(6)));
    }
}
