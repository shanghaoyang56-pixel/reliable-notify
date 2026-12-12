package com.reliable.notify.scheduler.dal.mysql;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.reliable.notify.scheduler.dal.dataobject.PatentFeeDO;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.time.LocalDate;
import java.util.List;

public interface PatentFeeMapper extends BaseMapper<PatentFeeDO> {

    /**
     * 提醒任务用：按主键游标分批取出「未缴费、到期日在 [fromDate, toDate] 里」的记录。
     *
     * 每次只取 id 大于上一批最后一条（lastId）的 limit 条，也就是按 id 一段一段往后扫。
     * 不用 LIMIT offset：偏移量越大，MySQL 要跳过的行越多，越往后扫得越慢
     */
    @Select("""
            SELECT id, patent_no, patent_name, owner_name, owner_email, owner_phone, due_date
            FROM patent_fee
            WHERE paid = 0
              AND due_date BETWEEN #{fromDate} AND #{toDate}
              AND id > #{lastId}
            ORDER BY id
            LIMIT #{limit}
            """)
    List<PatentFeeDO> selectUnpaidDueBetween(@Param("fromDate") LocalDate fromDate, @Param("toDate") LocalDate toDate,
                                             @Param("lastId") long lastId, @Param("limit") int limit);
}
