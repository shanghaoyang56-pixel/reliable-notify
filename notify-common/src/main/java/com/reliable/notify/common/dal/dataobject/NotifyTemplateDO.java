package com.reliable.notify.common.dal.dataobject;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 消息模板。一个模板只对应一个渠道，内容由它决定这条通知走邮件、短信还是站内信
 */
@TableName("notify_template")
@Data
public class NotifyTemplateDO {

    @TableId(type = IdType.AUTO)
    private Long id;

    /**
     * 模板编码，唯一
     */
    private String code;

    /**
     * 渠道：EMAIL / SMS / IN_APP
     */
    private String channel;

    /**
     * 标题，支持 ${var} 占位
     */
    private String title;

    /**
     * 正文，支持 ${var} 占位
     */
    private String content;

    /**
     * 频次去重配置（JSON），为空表示不去重
     */
    private String dedupRule;

    /**
     * 状态：0 开启，1 停用
     */
    private Integer status;

    /**
     * 是否紧急：false 不紧急，true 紧急。紧急的通知不受夜间屏蔽影响
     */
    private Boolean urgent;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
