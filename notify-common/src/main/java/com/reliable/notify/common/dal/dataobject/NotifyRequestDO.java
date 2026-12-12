package com.reliable.notify.common.dal.dataobject;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 一次业务发送请求。接口受理后这张表就有一行，是整条链路的起点
 */
@TableName("notify_request")
@Data
public class NotifyRequestDO {

    @TableId(type = IdType.AUTO)
    private Long id;

    /**
     * 请求号，接口返回给业务方，也是全链路追踪的钥匙
     */
    private String requestId;

    /**
     * 业务键，唯一：业务方或定时任务重复提交同一个 bizKey 会被拒绝
     */
    private String bizKey;

    private String templateCode;

    /**
     * 渠道，提交时从模板带过来：EMAIL / SMS。消费时即使模板被删了，也知道该走哪个渠道
     */
    private String channel;

    /**
     * 接收人列表（JSON 数组）
     */
    private String receivers;

    /**
     * 模板变量（JSON 对象）
     */
    private String params;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
