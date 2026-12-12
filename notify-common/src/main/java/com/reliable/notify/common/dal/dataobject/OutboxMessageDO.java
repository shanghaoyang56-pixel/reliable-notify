package com.reliable.notify.common.dal.dataobject;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 本地消息表：待投递到 MQ 的消息。和 notify_request 在同一个事务里写入，由转发器投递到 RocketMQ 后改成 SENT
 */
@TableName("outbox_message")
@Data
public class OutboxMessageDO {

    @TableId(type = IdType.AUTO)
    private Long id;

    private String requestId;

    /**
     * 要投递到的 RocketMQ Topic
     */
    private String topic;

    /**
     * 消息体（JSON）
     */
    private String payload;

    /**
     * NEW 待投递，SENT 已投递
     */
    private String status;

    /**
     * 投递失败次数
     */
    private Integer retryCount;

    /**
     * 最早可以投递的时间；失败后退避到更晚的时间
     */
    private LocalDateTime nextRetryAt;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
