package com.reliable.notify.sender.dal.dataobject;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 发送服务的本地消息表：过一会儿要重新投递的消息。
 * 渠道限流、夜间屏蔽、人工补偿、SENDING 超时重发时会写一条，由发送服务自己的转发器投递到 RocketMQ 后改成 SENT
 */
@TableName("send_outbox")
@Data
public class SendOutboxMessageDO {

    @TableId(type = IdType.AUTO)
    private Long id;

    private String requestId;

    /**
     * 要投递到的 RocketMQ Topic
     */
    private String topic;

    /**
     * 消息体（JSON）。和接入服务最初投递过来的内容相同，只是多了只针对某一条发送记录的 recordId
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
     * 最早可以投递的时间；被推迟的消息这个时间在未来
     */
    private LocalDateTime nextRetryAt;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
