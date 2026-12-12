package com.reliable.notify.common.mq;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;
import java.util.Map;

/**
 * 投递到 MQ 的消息体：带上发送这条通知所需要的全部数据。
 *
 * 单体的时候消息里只有 requestId 和 bizKey，发送服务（那时和接入服务在同一个应用里）拿到后按 requestId 回表读
 * notify_request 和 notify_template。拆开之后这两张表归接入服务，发送服务的数据库账号读不到它们
 * （权限由数据库强制执行，见 sql/03_accounts.sql），所以改成提交的时候就把这些数据放进消息：
 * 渠道、模板编码、接收人、模板变量，以及模板当时的标题、正文、是否紧急、频次规则。
 *
 * 这样做的好处除了不跨表，还有发送服务不依赖接入服务是否在线：消息已经在 MQ 里了，接入服务挂了也照样发。
 * 代价是消息变大了一些，而且模板在提交之后被修改，不影响已经在路上的通知（它们用的是提交那一刻的模板）
 *
 * @param recordId      为空表示处理这个请求的全部接收人；不为空表示只处理这一条 send_record
 *                      （人工补偿、SENDING 超时重发、被限流或夜间屏蔽推迟之后的那一条）
 * @param channel       渠道：EMAIL / SMS。提交时从模板带过来
 * @param templateCode  模板编码
 * @param receivers     接收人列表
 * @param params        模板变量
 * @param template      模板在提交那一刻的内容，可以为空（旧格式的消息体里没有，见 {@link #isComplete()}）
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record OutboxPayload(String requestId, String bizKey, Long recordId,
                            String channel, String templateCode, List<String> receivers,
                            Map<String, Object> params, Template template) {

    /**
     * 只带请求号的旧格式消息体：拆分之前提交的消息就是长这样的。发送服务收到后要到接入服务去补全，见 {@link #isComplete()}
     */
    public OutboxPayload(String requestId, String bizKey) {
        this(requestId, bizKey, null, null, null, null, null, null);
    }

    /**
     * 同上，另外指定只针对哪一条发送记录
     */
    public OutboxPayload(String requestId, String bizKey, Long recordId) {
        this(requestId, bizKey, recordId, null, null, null, null, null);
    }

    /**
     * 模板在提交那一刻的内容
     *
     * @param urgent     是否紧急：紧急的通知不受夜间屏蔽影响
     * @param dedupRule  频次去重配置（JSON），为空表示不去重
     */
    public record Template(String title, String content, Boolean urgent, String dedupRule) {
    }

    /**
     * @return 消息体里有没有发送所需的全部数据。没有的话发送服务得先到接入服务去取，取不到就不能发。
     *
     * JsonIgnore：这是个判断方法，不是消息体的一部分。不加的话序列化时会多出一个 complete 字段
     */
    @JsonIgnore
    public boolean isComplete() {
        return channel != null && templateCode != null && receivers != null && template != null;
    }

    /**
     * 同一条通知，改成只针对某一条发送记录
     */
    public OutboxPayload forRecord(Long targetRecordId) {
        return new OutboxPayload(requestId, bizKey, targetRecordId, channel, templateCode, receivers, params, template);
    }

    /**
     * @return 这条消息是不是只针对某一条发送记录
     */
    @JsonIgnore
    public boolean isTargeted() {
        return recordId != null;
    }
}
