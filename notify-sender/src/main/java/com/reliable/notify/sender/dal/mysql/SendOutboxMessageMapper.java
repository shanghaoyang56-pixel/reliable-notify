package com.reliable.notify.sender.dal.mysql;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.reliable.notify.sender.dal.dataobject.SendOutboxMessageDO;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 发送服务的本地消息表。SQL 和接入服务的 OutboxMessageMapper 是一样的，只是表不同：
 * 两张表分属两个服务，谁也不能读写对方的
 */
public interface SendOutboxMessageMapper extends BaseMapper<SendOutboxMessageDO> {

    /**
     * 认领一批待投递的消息。
     *
     * 必须在事务里调用：FOR UPDATE 会给这些行加锁，SKIP LOCKED 让并发的事务跳过对方已锁住的行，
     * 于是多个实例可以同时扫同一张表而不会拿到同一行
     */
    @Select("""
            SELECT id, request_id, topic, payload, retry_count
            FROM send_outbox
            WHERE status = 'NEW' AND next_retry_at <= NOW()
            ORDER BY id
            LIMIT #{limit}
            FOR UPDATE SKIP LOCKED
            """)
    List<SendOutboxMessageDO> selectNewBatch(@Param("limit") int limit);

    /**
     * 投递成功，改成 SENT。带上 status 条件是为了保险：只有还处于 NEW 的行才会被改
     */
    @Update("""
            UPDATE send_outbox
            SET status = 'SENT'
            WHERE id = #{id} AND status = 'NEW'
            """)
    int markSent(@Param("id") Long id);

    /**
     * 投递失败：失败次数加一，并把下一次可投递时间推后 backoffSeconds 秒。
     * retry_count 直接在 SQL 里自增，不做「先查再改」
     */
    @Update("""
            UPDATE send_outbox
            SET retry_count = retry_count + 1,
                next_retry_at = DATE_ADD(NOW(), INTERVAL #{backoffSeconds} SECOND)
            WHERE id = #{id}
            """)
    int markRetry(@Param("id") Long id, @Param("backoffSeconds") int backoffSeconds);

    /**
     * 找出一批已经过期的、投递成功的消息的 id，给清理任务用。最多返回 limit 条。
     * 条件的含义同接入服务 OutboxMessageMapper.selectExpiredSentIds
     */
    @Select("""
            SELECT id
            FROM send_outbox
            WHERE status = 'SENT' AND next_retry_at < #{cutoff} AND updated_at < #{cutoff}
            LIMIT #{limit}
            """)
    List<Long> selectExpiredSentIds(@Param("cutoff") LocalDateTime cutoff, @Param("limit") int limit);
}
