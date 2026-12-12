package com.reliable.notify.common.dal.mysql;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.reliable.notify.common.dal.dataobject.OutboxMessageDO;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

public interface OutboxMessageMapper extends BaseMapper<OutboxMessageDO> {

    /**
     * 认领一批待投递的消息。
     *
     * 必须在事务里调用：FOR UPDATE 会给这些行加锁，SKIP LOCKED 让并发的事务跳过对方已锁住的行，
     * 于是多个实例可以同时扫同一张表而不会拿到同一行
     */
    @Select("""
            SELECT id, request_id, topic, payload, retry_count
            FROM outbox_message
            WHERE status = 'NEW' AND next_retry_at <= NOW()
            ORDER BY id
            LIMIT #{limit}
            FOR UPDATE SKIP LOCKED
            """)
    List<OutboxMessageDO> selectNewBatch(@Param("limit") int limit);

    /**
     * 投递成功，改成 SENT。带上 status 条件是为了保险：只有还处于 NEW 的行才会被改
     */
    @Update("""
            UPDATE outbox_message
            SET status = 'SENT'
            WHERE id = #{id} AND status = 'NEW'
            """)
    int markSent(@Param("id") Long id);

    /**
     * 投递失败：失败次数加一，并把下一次可投递时间推后 backoffSeconds 秒。
     * retry_count 直接在 SQL 里自增，不做「先查再改」
     */
    @Update("""
            UPDATE outbox_message
            SET retry_count = retry_count + 1,
                next_retry_at = DATE_ADD(NOW(), INTERVAL #{backoffSeconds} SECOND)
            WHERE id = #{id}
            """)
    int markRetry(@Param("id") Long id, @Param("backoffSeconds") int backoffSeconds);

    /**
     * 找出一批已经过期的、投递成功的 outbox 消息的 id，给清理任务用。最多返回 limit 条
     *
     * 过期 = 投递成功的时间（updated_at）早于 cutoff。前两个条件是为了走 idx_status_next_retry 这个索引、
     * 把扫描范围缩到最小：next_retry_at 不会晚于投递成功的时间，所以投递成功早于 cutoff 的消息，
     * 它的 next_retry_at 一定也早于 cutoff。再带上 updated_at 是为了不误删：很早就写入、但最近才投递成功的消息还没过期
     *
     * 不带 ORDER BY：顺着索引读到的本来就是最早的那些，够一批就停下。带上 ORDER BY id 的话，
     * 积压了几百万行过期数据时要先把它们全部看一遍，才能排出最前面的 limit 条
     */
    @Select("""
            SELECT id
            FROM outbox_message
            WHERE status = 'SENT' AND next_retry_at < #{cutoff} AND updated_at < #{cutoff}
            LIMIT #{limit}
            """)
    List<Long> selectExpiredSentIds(@Param("cutoff") LocalDateTime cutoff, @Param("limit") int limit);
}
