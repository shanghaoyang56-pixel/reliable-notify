package com.reliable.notify.sender.service.record;

import com.reliable.notify.sender.dal.dataobject.SendRecordDO;
import com.reliable.notify.common.mq.OutboxPayload;

public interface SendRecordService {

    /**
     * 消费一条通知消息：给请求里的每个接收人（或者补偿消息指定的那一条记录）各发一次。
     *
     * 发送要用的数据都在消息体里（见 OutboxPayload），不用回表读接入服务的表。
     * 幂等靠 send_record 的唯一索引和状态机保证：同一条消息被重复投递时，已经成功的接收人不会重复发送。
     *
     * @throws RetryableSendException 有接收人发送失败、而且值得重试。抛出后 RocketMQ 会重新投递这条消息
     */
    void consume(OutboxPayload payload);

    /**
     * 死信消费者调用：消息重试耗尽进了死信队列，把对应还没到终态的发送记录标成 DEAD
     */
    void markDead(OutboxPayload payload);

    /**
     * 人工补偿：把一条 DEAD 记录重置为 PENDING，并往发送服务自己的本地消息表写一条只针对它的重新投递消息，
     * 走和正常消息一样的投递链路再发一次
     *
     * @return 重置后的记录
     * @throws com.reliable.notify.common.ServiceException 记录不存在、当前状态不是 DEAD，
     *         或者接入服务不可用（取不到这条通知的内容）
     */
    SendRecordDO retryDeadRecord(Long recordId);

    /**
     * 找出 SENDING 状态超过 staleMinutes 分钟的记录，重置并重新投递
     *
     * @return 重置的条数
     */
    int resetStaleSending(int staleMinutes);
}
