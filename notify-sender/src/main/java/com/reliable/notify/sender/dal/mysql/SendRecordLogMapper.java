package com.reliable.notify.sender.dal.mysql;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.reliable.notify.sender.dal.dataobject.SendRecordLogDO;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.time.LocalDateTime;
import java.util.List;

public interface SendRecordLogMapper extends BaseMapper<SendRecordLogDO> {

    /**
     * 找出一批已经过期的状态变更日志的 id（发生时间早于 cutoff），给清理任务用。最多返回 limit 条，走 idx_created_at 索引
     */
    @Select("""
            SELECT id
            FROM send_record_log
            WHERE created_at < #{cutoff}
            LIMIT #{limit}
            """)
    List<Long> selectExpiredIds(@Param("cutoff") LocalDateTime cutoff, @Param("limit") int limit);
}
