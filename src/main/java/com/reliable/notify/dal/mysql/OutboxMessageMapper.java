package com.reliable.notify.dal.mysql;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.reliable.notify.dal.dataobject.OutboxMessageDO;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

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
}
