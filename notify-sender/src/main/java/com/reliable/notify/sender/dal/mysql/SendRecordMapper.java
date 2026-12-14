package com.reliable.notify.sender.dal.mysql;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.reliable.notify.sender.dal.dataobject.SendRecordDO;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

public interface SendRecordMapper extends BaseMapper<SendRecordDO> {
    @Update("UPDATE send_record SET status=#{to}, fail_reason=#{reason} WHERE id=#{id} AND status='UNKNOWN' AND attempts=#{attempt}")
    int resolveUnknown(@Param("id") long id, @Param("attempt") int attempt, @Param("to") String to,
                       @Param("reason") String reason);

    @Update("""
            UPDATE send_record SET status=#{to}, fail_reason=#{reason}
            WHERE id=#{id} AND status='SENDING' AND attempts=#{attempt}
              AND updated_at < DATE_SUB(NOW(), INTERVAL #{minutes} MINUTE)
            """)
    int reconcileStale(@Param("id") long id, @Param("attempt") int attempt, @Param("minutes") int minutes,
                       @Param("to") String to, @Param("reason") String reason);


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
     * 读出一条记录当前的尝试次数。紧跟在 markSending 后面、同一个事务里调用，读到的就是这一次抢占拿到的号
     */
    @Select("""
            SELECT attempts
            FROM send_record
            WHERE id = #{id}
            """)
    int selectAttempts(@Param("id") Long id);

    /**
     * 条件更新状态：只有当前状态还等于 from 时才改成 to。返回 0 说明别的线程已经先改过了。
     * 不带尝试次数，给「不是这次发送的线程」用：人工补偿、SENDING 超时重置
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
     * 这次发送有了结果：SENDING → SUCCESS（成功）或 PENDING / FAILED（失败）。
     *
     * 除了状态，还要求尝试次数等于 attempt。attempt 是抢占时拿到的号，相当于一道栅栏：
     * 发送途中线程卡住太久，超时任务把记录重置、别的线程重发，这条记录会再次进入 SENDING，但号已经变了。
     * 卡住的那个线程醒过来之后迟到的结果会因为号对不上被拒绝，覆盖不了新的这一次发送
     *
     * @param attempt     抢占时拿到的号
     * @param failReason  失败原因；传 null 表示保持原来的不变
     */
    @Update("""
            UPDATE send_record
            SET status = #{to},
                fail_reason = COALESCE(#{failReason, jdbcType=VARCHAR}, fail_reason)
            WHERE id = #{id} AND status = 'SENDING' AND attempts = #{attempt}
            """)
    int finishSending(@Param("id") Long id, @Param("to") String to,
                      @Param("failReason") String failReason, @Param("attempt") int attempt);

    /**
     * 被规则拦下：SENDING → FILTERED。用在「抢到了发送权，但这一次没有调用渠道」的情况，例如频次去重。
     *
     * 抢占的时候把尝试次数加过一，这里减回去，attempts 这一列才能一直是「实际调用渠道的次数」
     *
     * @param failReason 写进 fail_reason 的说明
     * @param attempt    抢占时拿到的号，作用见 finishSending
     */
    @Update("""
            UPDATE send_record
            SET status = 'FILTERED',
                attempts = GREATEST(attempts - 1, 0),
                fail_reason = #{failReason}
            WHERE id = #{id} AND status = 'SENDING' AND attempts = #{attempt}
            """)
    int markFiltered(@Param("id") Long id, @Param("failReason") String failReason,
                     @Param("attempt") int attempt);

    /**
     * 被推迟：SENDING → PENDING，稍后重新投递。用在渠道限流、夜间屏蔽。
     *
     * 尝试次数同样减回去；另外把推迟次数加一，下一次计算「要等多久」时按它递增
     *
     * @param failReason 写进 fail_reason 的说明
     * @param attempt    抢占时拿到的号，作用见 finishSending
     */
    @Update("""
            UPDATE send_record
            SET status = 'PENDING',
                attempts = GREATEST(attempts - 1, 0),
                defer_count = defer_count + 1,
                fail_reason = #{failReason}
            WHERE id = #{id} AND status = 'SENDING' AND attempts = #{attempt}
            """)
    int deferSending(@Param("id") Long id, @Param("failReason") String failReason,
                     @Param("attempt") int attempt);

    /**
     * 进死信：还在 PENDING / SENDING 的记录改成 DEAD。已经 SUCCESS / FAILED 的记录不动
     */
    @Update("""
            UPDATE send_record
            SET status = 'DEAD', fail_reason = #{failReason}
            WHERE id = #{id} AND (status = 'PENDING' OR (status='SENDING' AND channel <> 'EMAIL'))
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
