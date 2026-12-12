package com.reliable.notify.scheduler.dal.dataobject;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDate;
import java.time.LocalDateTime;

/**
 * 专利年费记录：演示用的业务数据。真实项目里这张表属于业务系统（专利平台），不属于通知服务
 */
@TableName("patent_fee")
@Data
public class PatentFeeDO {

    @TableId(type = IdType.AUTO)
    private Long id;

    /**
     * 专利号，唯一
     */
    private String patentNo;

    private String patentName;

    /**
     * 负责人姓名
     */
    private String ownerName;

    /**
     * 负责人邮箱。为空表示这条记录不发邮件提醒
     */
    private String ownerEmail;

    /**
     * 负责人手机号。为空表示这条记录不发短信提醒
     */
    private String ownerPhone;

    /**
     * 年费到期日
     */
    private LocalDate dueDate;

    /**
     * 是否已缴费：0 未缴，1 已缴。已缴费的不再提醒
     */
    private Integer paid;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
