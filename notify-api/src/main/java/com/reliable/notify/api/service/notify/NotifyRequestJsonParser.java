package com.reliable.notify.api.service.notify;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.api.dal.dataobject.NotifyRequestDO;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * notify_request 表里的 receivers、params 两列存的是 JSON，这里负责把它们解析回来
 */
@Component
public class NotifyRequestJsonParser {

    private static final TypeReference<List<String>> RECEIVERS_TYPE = new TypeReference<>() {
    };
    private static final TypeReference<Map<String, Object>> PARAMS_TYPE = new TypeReference<>() {
    };

    @Resource
    private ObjectMapper objectMapper;

    /**
     * @return 接收人列表，不会为 null
     */
    public List<String> receivers(NotifyRequestDO request) {
        List<String> receivers = parse(request.getReceivers(), RECEIVERS_TYPE);
        return receivers != null ? receivers : Collections.emptyList();
    }

    /**
     * @return 模板变量，不会为 null
     */
    public Map<String, Object> params(NotifyRequestDO request) {
        Map<String, Object> params = parse(request.getParams(), PARAMS_TYPE);
        return params != null ? params : Collections.emptyMap();
    }

    private <T> T parse(String json, TypeReference<T> type) {
        try {
            return objectMapper.readValue(json, type);
        } catch (JsonProcessingException ex) {
            // JSON 是我们自己写进去的，解析失败说明数据被改坏了
            throw new IllegalStateException("解析 JSON 失败：" + json, ex);
        }
    }
}
