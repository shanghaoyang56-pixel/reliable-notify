package com.reliable.notify.sender.dal.dataobject;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 发送记录的状态变更日志。只追加不修改，用来回答「这条通知什么时候、因为什么失败了」
 */
@TableName("send_record_log")
@Data
public class SendRecordLogDO {

    @TableId(type = IdType.AUTO)
    private Long id;

    private Long recordId;

    /**
     * 冗余一份请求号，方便按请求查整条链路
     */
    private String requestId;

    /**
     * 变更前状态；记录第一次创建时为空
     */
    private String fromStatus;

    /**
     * 变更后状态
     */
    private String toStatus;

    /**
     * 说明：失败原因、第几次重试、由谁触发
     */
    private String detail;

    private LocalDateTime createdAt;
}
