package com.reliable.notify.common.rpc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.common.ServiceException;
import feign.Response;
import feign.codec.ErrorDecoder;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

/**
 * 服务之间调用时，把被调方返回的错误响应翻译成调用方能直接处理的异常。
 *
 * 被调方的接口出错时返回的是统一的 CommonResult（HTTP 状态码和 body 里的 code 是同一个数），
 * 例如业务键重复是 409、资源不存在是 404。这里把它还原成 ServiceException，
 * 调用方就可以像单体时那样按 code 分情况处理（「重复」是正常情况，不算失败），不用去解析 HTTP 响应
 *
 * 不是 CommonResult 格式的响应（网关返回的 HTML 错误页之类）按 Feign 默认的方式处理
 */
public class CommonResultErrorDecoder implements ErrorDecoder {

    private final ObjectMapper objectMapper;

    public CommonResultErrorDecoder(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public Exception decode(String methodKey, Response response) {
        ServiceException serviceException = tryDecode(response);
        if (serviceException != null) {
            return serviceException;
        }
        return new ErrorDecoder.Default().decode(methodKey, response);
    }

    private ServiceException tryDecode(Response response) {
        if (response.body() == null) {
            return null;
        }
        String body;
        try (InputStream in = response.body().asInputStream()) {
            body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException ex) {
            return null;
        }
        try {
            JsonNode node = objectMapper.readTree(body);
            if (node.isObject() && node.hasNonNull("code") && node.hasNonNull("msg")) {
                return new ServiceException(node.get("code").asInt(), node.get("msg").asText());
            }
        } catch (IOException ex) {
            // 不是 JSON，按普通错误处理
        }
        return null;
    }
}
