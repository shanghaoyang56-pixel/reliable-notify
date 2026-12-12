package com.reliable.notify.sender.dal.dataobject;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 发送记录：每个接收人、每个渠道一条，记录这条通知的完整生命周期
 */
@TableName("send_record")
@Data
public class SendRecordDO {

    @TableId(type = IdType.AUTO)
    private Long id;

    private String requestId;

    /**
     * 渠道：EMAIL / SMS
     */
    private String channel;

    /**
     * 接收人：邮箱 / 手机号
     */
    private String receiver;

    /**
     * 最终发出的内容
     */
    private String content;

    /**
     * 状态，取值见 SendRecordStatus：PENDING / SENDING / SUCCESS / FAILED / DEAD / FILTERED
     */
    private String status;

    /**
     * 最近一次失败的原因。成功之后不清空，用来回答「这条通知成功之前失败过吗」
     */
    private String failReason;

    /**
     * 实际调用渠道的次数
     */
    private Integer attempts;

    /**
     * 被推迟重投的次数：渠道限流、夜间屏蔽。下一次要等多久按它递增
     */
    private Integer deferCount;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
