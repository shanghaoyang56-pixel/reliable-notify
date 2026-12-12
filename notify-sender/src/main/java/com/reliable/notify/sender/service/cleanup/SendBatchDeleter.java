package com.reliable.notify.sender.service.cleanup;

import com.reliable.notify.sender.dal.mysql.SendOutboxMessageMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordLogMapper;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 删一批过期的数据。一批一个短事务。
 *
 * 单独放一个类，是为了让每一批都经过 Spring 的事务代理：清理的循环在 RetentionCleanupWorker 里，
 * 循环里每调一次下面的方法，就是一个独立的事务，事务里只有「找出这一批的 id」和「按 id 删除」两条语句。
 * 写在同一个类里自己调自己的话，事务注解不会生效
 */
@Component
public class SendBatchDeleter {

    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private SendOutboxMessageMapper sendOutboxMessageMapper;

    /**
     * 删一批 retention-days 之前的状态变更日志，最多 batchSize 条
     *
     * @return 这一批删了多少条，0 表示已经没有过期的了
     */
    @Transactional(rollbackFor = Exception.class)
    public int deleteLogsBefore(LocalDateTime cutoff, int batchSize) {
        // 先查出 id 再按 id 删，而不是 DELETE ... LIMIT：删除语句只按主键定位，只锁这一批要删的行，
        // 不会在扫描的时候顺带锁住别的行；删除的条数也是确定的
        List<Long> ids = sendRecordLogMapper.selectExpiredIds(cutoff, batchSize);
        return ids.isEmpty() ? 0 : sendRecordLogMapper.deleteByIds(ids);
    }

    /**
     * 删一批 retention-days 之前就已经投递成功的 send_outbox 消息，最多 batchSize 条。
     * 还没投递的（NEW）一条都不碰，不管多旧
     *
     * @return 这一批删了多少条，0 表示已经没有过期的了
     */
    @Transactional(rollbackFor = Exception.class)
    public int deleteSentSendOutboxBefore(LocalDateTime cutoff, int batchSize) {
        List<Long> ids = sendOutboxMessageMapper.selectExpiredSentIds(cutoff, batchSize);
        return ids.isEmpty() ? 0 : sendOutboxMessageMapper.deleteByIds(ids);
    }
}
