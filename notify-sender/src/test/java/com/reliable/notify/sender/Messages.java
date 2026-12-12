package com.reliable.notify.sender;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.sender.dal.dataobject.SendOutboxMessageDO;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.common.rpc.TemplateDetail;
import com.reliable.notify.test.MySqlServer;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 测试里造一条「接入服务投递到 MQ 的消息」。
 *
 * 拆分后发送服务消费时不再回表读通知请求和模板（它的账号也读不到），要用的数据都在消息体里。
 * 所以发送服务的用例不再往 notify_request 里插数据，而是直接造一条和接入服务放进 outbox 的一样的消息。
 * 这里照着接入服务 NotifyServiceImpl#send 的做法来造：模板的渠道、标题、正文、频次规则取的是初始化脚本里真实的模板行
 * （用 root 账号读，只给测试用），和单体时读的是同一份数据
 */
public final class Messages {

    public static final String SMS_TEMPLATE = "PATENT_FEE_DUE_SMS";
    public static final String EMAIL_TEMPLATE = "PATENT_FEE_DUE_EMAIL";

    /**
     * 两个初始模板都用到的变量
     */
    public static final Map<String, Object> PARAMS = Map.of(
            "name", "张三", "patentName", "某种电池", "dueDate", "2027-01-10");

    private static volatile JdbcTemplate root;

    private Messages() {
    }

    /**
     * 一条用初始短信模板发的通知，一个接收人
     */
    public static OutboxPayload sms(String requestId, String phone) {
        return sms(requestId, "it:" + requestId, phone, PARAMS);
    }

    /**
     * 一条用初始短信模板发的通知，一个接收人，业务键和模板变量自己指定
     */
    public static OutboxPayload sms(String requestId, String bizKey, String phone, Map<String, Object> params) {
        return fromTemplate(SMS_TEMPLATE, requestId, bizKey, List.of(phone), params);
    }

    /**
     * 一条用初始邮件模板发的通知
     */
    public static OutboxPayload email(String requestId, String... receivers) {
        return fromTemplate(EMAIL_TEMPLATE, requestId, "it:" + requestId, List.of(receivers), PARAMS);
    }

    /**
     * 一条用初始邮件模板发的通知，业务键和模板变量自己指定
     */
    public static OutboxPayload email(String requestId, String bizKey, List<String> receivers, Map<String, Object> params) {
        return fromTemplate(EMAIL_TEMPLATE, requestId, bizKey, receivers, params);
    }

    /**
     * 照接入服务提交时的做法造一条消息：渠道、模板编码来自模板行，模板的标题、正文、是否紧急、频次规则作为快照放进去
     */
    public static OutboxPayload fromTemplate(String templateCode, String requestId, String bizKey,
                                             List<String> receivers, Map<String, Object> params) {
        Map<String, Object> template = root().queryForMap("SELECT code, channel, title, content, urgent, dedup_rule "
                + "FROM notify_template WHERE code = ?", templateCode);
        return new OutboxPayload(requestId, bizKey, null,
                (String) template.get("channel"), (String) template.get("code"), receivers,
                params, new OutboxPayload.Template((String) template.get("title"), (String) template.get("content"),
                ((Number) template.get("urgent")).intValue() == 1, (String) template.get("dedup_rule")));
    }

    /**
     * 接入服务提供给发送服务的「一份模板的完整内容」，取的是初始化脚本里真实的模板行。
     * 发送服务的同步对照接口要通过它渲染
     */
    public static TemplateDetail templateDetail(String templateCode) {
        Map<String, Object> template = root().queryForMap("SELECT code, channel, title, content, urgent, dedup_rule "
                + "FROM notify_template WHERE code = ?", templateCode);
        return new TemplateDetail((String) template.get("code"), (String) template.get("channel"), (String) template.get("title"),
                (String) template.get("content"), ((Number) template.get("urgent")).intValue() == 1,
                (String) template.get("dedup_rule"));
    }

    /**
     * 一条内容自己指定的消息，用来测试「模板里用到了某个变量、但请求里没带」这类和初始模板无关的情况
     */
    public static OutboxPayload message(String requestId, String channel, String templateCode, String title, String content,
                                        String dedupRule, List<String> receivers, Map<String, Object> params) {
        return message(requestId, channel, templateCode, title, content, dedupRule, false, receivers, params);
    }

    /**
     * 同上，并指定模板是不是紧急的（紧急的通知不受夜间屏蔽影响）
     */
    public static OutboxPayload message(String requestId, String channel, String templateCode, String title, String content,
                                        String dedupRule, boolean urgent, List<String> receivers, Map<String, Object> params) {
        return new OutboxPayload(requestId, "it:" + requestId, null, channel, templateCode, receivers, params,
                new OutboxPayload.Template(title, content, urgent, dedupRule));
    }

    /**
     * 把一条消息变成「只针对某一条发送记录」的，相当于它被推迟、人工补偿之后重新投递时的样子
     */
    public static OutboxPayload forRecord(OutboxPayload payload, Long recordId) {
        return payload.forRecord(recordId);
    }

    /**
     * 把一条消息变成拆分之前的旧格式：只有 requestId 和 bizKey。发送服务收到后要到接入服务去补全
     */
    public static OutboxPayload oldFormat(OutboxPayload payload) {
        return new OutboxPayload(payload.requestId(), payload.bizKey(), payload.recordId());
    }

    private static JdbcTemplate root() {
        JdbcTemplate jdbcTemplate = root;
        if (jdbcTemplate == null) {
            jdbcTemplate = MySqlServer.get().rootJdbcTemplate();
            root = jdbcTemplate;
        }
        return jdbcTemplate;
    }

    /**
     * 给变量表追加一项（Map.of 是不可变的，所以复制一份）
     */
    public static Map<String, Object> with(Map<String, Object> params, String key, Object value) {
        Map<String, Object> copy = new HashMap<>(params);
        copy.put(key, value);
        return copy;
    }

    /**
     * 去掉一个变量，用来造「模板里用到了、请求里没带」的情况
     */
    public static Map<String, Object> without(Map<String, Object> params, String key) {
        Map<String, Object> copy = new HashMap<>(params);
        copy.remove(key);
        return copy;
    }

    /**
     * 读出 send_outbox 里存的消息体
     */
    public static OutboxPayload stored(SendOutboxMessageDO outbox) {
        return parse(outbox.getPayload());
    }

    /**
     * 把 JSON 形式的消息体读回来
     */
    public static OutboxPayload parse(String json) {
        try {
            return new ObjectMapper().readValue(json, OutboxPayload.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("解析消息体失败：" + json, ex);
        }
    }
}
