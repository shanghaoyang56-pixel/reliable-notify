package com.reliable.notify.e2e.gateway;

import com.reliable.notify.common.Channel;
import com.reliable.notify.security.NotifyAccess.Role;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.vo.NotifyTraceRespVO;
import com.reliable.notify.common.vo.RateLimitConfigVO;
import com.reliable.notify.common.vo.RemindScanResult;
import com.reliable.notify.e2e.ComposeTestBase;
import com.reliable.notify.test.cluster.ServiceProcess;
import com.reliable.notify.test.cluster.ServiceType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * 网关：对外只有它一个入口，按路径把请求转给各个服务。
 *
 * 网关不知道各个服务在哪个端口上，它是按服务名到 Nacos 里查当前的实例，再挑一个转过去（路由目标写的是 lb://服务名）。
 * 所以这个用例从头到尾只连网关的端口，另外四个服务都是测试另外起的、端口是临时分配的
 */
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class GatewayRoutingComposeTest extends ComposeTestBase {
    private int get(ServiceProcess service, String path, String token) {
        var request = org.springframework.web.client.RestClient.create(service.baseUri()).get().uri(path);
        if (token != null) request.header("Authorization", token);
        return request.exchange((req, response) -> response.getStatusCode().value());
    }

    private static final ParameterizedTypeReference<CommonResult<NotifyTraceRespVO>> TRACE_RESPONSE =
            new ParameterizedTypeReference<>() {
            };
    private static final ParameterizedTypeReference<CommonResult<RateLimitConfigVO>> RATE_LIMIT_RESPONSE =
            new ParameterizedTypeReference<>() {
            };
    private static final ParameterizedTypeReference<CommonResult<RemindScanResult>> SCAN_RESPONSE =
            new ParameterizedTypeReference<>() {
            };

    @Test
    void testGatewayRoutesToEachServiceByServiceName() throws Exception {
        // 1. 起网关和定时服务（接入、发送两个是常驻的）。四个服务都注册在 Nacos 上
        ServiceProcess gateway = cluster.ensure(ServiceType.GATEWAY);
        ServiceProcess scheduler = cluster.ensure(ServiceType.SCHEDULER);
        nacos.awaitHealthyInstances("notify-gateway", 1, Duration.ofSeconds(30));
        nacos.awaitHealthyInstances("notify-scheduler", 1, Duration.ofSeconds(30));
        nacos.awaitHealthyInstances("notify-api", 1, Duration.ofSeconds(30));
        nacos.awaitHealthyInstances("notify-sender", 1, Duration.ofSeconds(30));
        for (var service : List.of(gateway, cluster.require(ServiceType.SENDER))) {
            String path = "/admin/rate-limit/config";
            assertEquals(401, get(service, path, null));
            assertEquals(401, get(service, path, "Bearer invalid"));
            assertEquals(403, get(service, path, ServiceProcess.bearer(Role.CLIENT)));
            assertEquals(200, get(service, path, ServiceProcess.bearer(Role.OPERATOR)));
        }
        assertEquals(401, get(api(), "/notify/example/trace", null));
        assertEquals(403, get(api(), "/internal/notify/templates", ServiceProcess.bearer(Role.ADMIN)));
        assertEquals(403, get(scheduler, "/admin/remind/scan", ServiceProcess.bearer(Role.CLIENT)));
        assertEquals(404, get(gateway, "/internal/backlog/ready", ServiceProcess.bearer(Role.SERVICE)));
        assertEquals("127.0.0.1:" + gateway.port(), String.join(",", nacos.healthyInstances("notify-gateway")),
                "网关注册到 Nacos 上的地址");

        // 2. /notify/** 转给接入服务：提交通知、查链路（查链路时接入服务还要向发送服务要数据）
        String receiver = uniqueReceiver("compose-gateway");
        String requestId = postSend(gateway, "compose-gateway", EMAIL_TEMPLATE, List.of(receiver), PARAMS);
        await(() -> record(requestId, receiver) != null && "SUCCESS".equals(record(requestId, receiver).getStatus()),
                Duration.ofSeconds(60), () -> "通过网关提交的通知 60 秒内没有发送成功：" + record(requestId, receiver));
        ResponseEntity<CommonResult<NotifyTraceRespVO>> trace = exchange(
                gateway, HttpMethod.GET, "/notify/" + requestId + "/trace", null, TRACE_RESPONSE);
        assertEquals(200, trace.getStatusCode().value(), "通过网关查链路：" + trace.getBody());
        assertNotNull(trace.getBody().getData(), "链路数据：" + trace.getBody());
        assertEquals(1, trace.getBody().getData().getRecords().size());
        assertEquals(1, trace.getBody().getData().getOutbox().size(), "接入服务写的那条 outbox 消息");
        assertReconciled();

        // 3. /admin/rate-limit/** 转给发送服务
        ResponseEntity<CommonResult<RateLimitConfigVO>> rateLimit = exchange(
                gateway, HttpMethod.GET, "/admin/rate-limit/config", null, RATE_LIMIT_RESPONSE);
        assertEquals(200, rateLimit.getStatusCode().value(), "通过网关查限流配置：" + rateLimit.getBody());
        assertEquals(0, rateLimit.getBody().getCode());
        assertEquals(20L, rateLimit.getBody().getData().getRules().get(Channel.SMS).getRate(),
                "转到了发送服务，拿到的是它当前生效的配置");

        // 4. /admin/remind/** 转给定时服务
        ResponseEntity<CommonResult<RemindScanResult>> scan = exchange(
                gateway, HttpMethod.POST, "/admin/remind/scan", null, SCAN_RESPONSE);
        assertEquals(200, scan.getStatusCode().value(), "通过网关触发提醒扫描：" + scan.getBody());
        assertEquals(0, scan.getBody().getCode());
        assertFalse(scan.getBody().getData().skipped(), "只有一个定时服务在跑，这一轮应该真的扫了：" + scan.getBody());

        // 5. 只在服务之间调用的 /internal/** 没有对外：从网关走不到
        ResponseEntity<CommonResult<String>> internal = exchange(
                gateway, HttpMethod.GET, "/internal/notify/templates?codes=PATENT_FEE_DUE_EMAIL", null,
                new ParameterizedTypeReference<CommonResult<String>>() {
                });
        assertEquals(404, internal.getStatusCode().value(), "/internal/** 不应该能从网关访问到");
    }
}
