package com.reliable.notify.common.mq;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 消息体的序列化。它是写进 outbox 表、发到 RocketMQ 的那串 JSON，格式必须稳定：
 * 多一个字段，读到它的那一方（可能是另一个版本的服务）就可能因为认不出而报错
 */
class OutboxPayloadTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final OutboxPayload PAYLOAD = new OutboxPayload("req-1", "biz-1", 7L, "SMS", "T",
            List.of("13800000000"), Map.of("name", "张三"),
            new OutboxPayload.Template("标题", "正文 ${name}", true, "{\"windowMinutes\":10,\"maxCount\":3}"));

    @Test
    void testSerializesExactlyTheMessageFields() {
        JsonNode json = MAPPER.valueToTree(PAYLOAD);

        // 只有这 8 个字段。判断方法（isComplete、isTargeted）不是消息的一部分，不能被当成属性写进去
        assertEquals(8, json.size());
        assertEquals("req-1", json.get("requestId").asText());
        assertEquals("biz-1", json.get("bizKey").asText());
        assertEquals(7, json.get("recordId").asInt());
        assertEquals("SMS", json.get("channel").asText());
        assertEquals("T", json.get("templateCode").asText());
        assertEquals("13800000000", json.get("receivers").get(0).asText());
        assertEquals("张三", json.get("params").get("name").asText());
        assertEquals("标题", json.get("template").get("title").asText());
        assertEquals("正文 ${name}", json.get("template").get("content").asText());
        assertTrue(json.get("template").get("urgent").asBoolean());
        assertEquals("{\"windowMinutes\":10,\"maxCount\":3}", json.get("template").get("dedupRule").asText());
    }

    @Test
    void testRoundTripsThroughAStrictObjectMapper() throws Exception {
        // 不关「遇到未知字段就报错」：消息体里要是混进了多余的字段，这里会第一个失败
        OutboxPayload parsed = MAPPER.readValue(MAPPER.writeValueAsString(PAYLOAD), OutboxPayload.class);

        assertEquals(PAYLOAD, parsed);
        assertTrue(parsed.isComplete());
        assertTrue(parsed.isTargeted());
    }

    @Test
    void testOldFormatMessageOmitsTheFieldsItDoesNotHave() throws Exception {
        // 拆分之前提交的消息体只有 requestId 和 bizKey：空的字段不写进 JSON
        OutboxPayload old = new OutboxPayload("req-2", "biz-2");

        JsonNode json = MAPPER.valueToTree(old);

        assertEquals(2, json.size());
        OutboxPayload parsed = MAPPER.readValue(MAPPER.writeValueAsString(old), OutboxPayload.class);
        assertEquals(old, parsed);
        assertFalse(parsed.isComplete(), "没有内容，发送服务要到接入服务去补全");
        assertFalse(parsed.isTargeted());
    }

    @Test
    void testForRecordKeepsEverythingElse() {
        OutboxPayload targeted = PAYLOAD.forRecord(9L);

        assertEquals(9L, targeted.recordId());
        assertEquals(PAYLOAD.template(), targeted.template());
        assertEquals(PAYLOAD.receivers(), targeted.receivers());
        assertEquals(PAYLOAD.params(), targeted.params());
        assertEquals("SMS", targeted.channel());
    }
}
