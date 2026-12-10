package com.reliable.notify.dal.mysql;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.reliable.notify.dal.dataobject.SendRecordDO;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

public interface SendRecordMapper extends BaseMapper<SendRecordDO> {

    /**
     * 抢占一条记录：PENDING → SENDING，同时把尝试次数加一。
     *
     * 条件更新就是数据库层面的 CAS：多个线程同时抢同一条记录，只有一个能返回 1，其余返回 0
     */
    @Update("""
            UPDATE send_record
            SET status = 'SENDING', attempts = attempts + 1
            WHERE id = #{id} AND status = 'PENDING'
            """)
    int markSending(@Param("id") Long id);

    /**
     * 条件更新状态：只有当前状态还等于 from 时才改成 to。返回 0 说明别的线程已经先改过了
     *
     * @param failReason 失败原因；传 null 表示保持原来的不变
     */
    @Update("""
            UPDATE send_record
            SET status = #{to},
                fail_reason = COALESCE(#{failReason, jdbcType=VARCHAR}, fail_reason)
            WHERE id = #{id} AND status = #{from}
            """)
    int casStatus(@Param("id") Long id, @Param("from") String from, @Param("to") String to,
                  @Param("failReason") String failReason);

    /**
     * 进死信：还在 PENDING / SENDING 的记录改成 DEAD。已经 SUCCESS / FAILED 的记录不动
     */
    @Update("""
            UPDATE send_record
            SET status = 'DEAD', fail_reason = #{failReason}
            WHERE id = #{id} AND status IN ('PENDING', 'SENDING')
            """)
    int markDead(@Param("id") Long id, @Param("failReason") String failReason);

    /**
     * 记下最终要发出去的内容，排查问题时能直接看到发了什么
     */
    @Update("""
            UPDATE send_record
            SET content = #{content}
            WHERE id = #{id}
            """)
    int updateContent(@Param("id") Long id, @Param("content") String content);

    /**
     * 查出 SENDING 状态超过 staleMinutes 分钟的记录：疑似消费者在发送途中崩溃了
     */
    @Select("""
            SELECT id
            FROM send_record
            WHERE status = 'SENDING' AND updated_at < DATE_SUB(NOW(), INTERVAL #{staleMinutes} MINUTE)
            ORDER BY id
            LIMIT #{limit}
            """)
    List<Long> selectStaleSendingIds(@Param("staleMinutes") int staleMinutes, @Param("limit") int limit);
}
