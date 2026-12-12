package com.reliable.notify.test.cluster;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.test.EnvFile;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * 测试用的 Nacos 客户端：直接调 Nacos 的 HTTP 接口，发布配置、查某个服务现在有哪些实例。
 *
 * 用 JDK 自带的 HttpClient，不引 Nacos 的 Java 客户端：这个模块不给任何服务带进依赖，测试里要的也只是几个 HTTP 调用。
 * 读走 v3 的客户端接口。发布只能走 v1 的 POST /nacos/v1/cs/configs：Nacos 3.x 已经把它标成废弃，但在 3.0.3 里仍然可用，
 * 新的 v3 管理接口要管理员令牌（理由详见 docker/nacos/push-configs.sh）
 *
 * Nacos 的配置是「写入之后过一小会儿才读得到」的（实测几十到两百多毫秒），所以发布之后要回读确认，这里替调用方等掉
 */
public final class NacosServer {

    private static final String GROUP = "DEFAULT_GROUP";

    /**
     * 整个测试 JVM 共用一份
     */
    private static final NacosServer SHARED = new NacosServer(EnvFile.get("NACOS_ADDR", "127.0.0.1:8848"));

    private final String baseUrl;

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();

    private final ObjectMapper json = new ObjectMapper();

    private NacosServer(String address) {
        this.baseUrl = "http://" + address + "/nacos";
    }

    public static NacosServer get() {
        return SHARED;
    }

    /**
     * Nacos 现在能不能连上
     */
    public boolean isReachable() {
        try {
            HttpResponse<String> response = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v3/client/ns/instance/list?serviceName=probe"
                            + "&namespaceId=public&groupName=" + GROUP)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            return response.statusCode() == 200;
        } catch (IOException | InterruptedException ex) {
            if (ex instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return false;
        }
    }

    /**
     * 读一份配置
     *
     * @return 配置内容；这个 dataId 还没有发布过时返回 null
     */
    public String getConfig(String dataId) {
        JsonNode body = getJson("/v3/client/cs/config?dataId=" + encode(dataId) + "&groupName=" + encode(GROUP));
        return body.path("code").asInt(-1) == 0 && body.path("data").hasNonNull("content")
                ? body.path("data").path("content").asText() : null;
    }

    /**
     * 发布一份配置（YAML），等 Nacos 能读回同样的内容了才返回。发布的动作是同步的，但各个服务什么时候收到变更、刷新完，
     * 由 Nacos 客户端推送决定，要确认服务生效得去看服务自己（例如查它的配置接口）
     */
    public void publishConfig(String dataId, String content) throws InterruptedException {
        String form = "dataId=" + encode(dataId) + "&group=" + encode(GROUP) + "&type=yaml&content=" + encode(content);
        HttpResponse<String> response = postForm("/v1/cs/configs", form);
        if (response.statusCode() != 200 || !"true".equals(response.body().trim())) {
            fail("发布配置失败：" + dataId + "，Nacos 返回 " + response.statusCode() + " " + response.body());
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!content.stripTrailing().equals(String.valueOf(getConfig(dataId)).stripTrailing())) {
            if (System.nanoTime() > deadline) {
                fail("发布了配置 " + dataId + "，30 秒后回读到的内容还是和发布的不一样。现在读到的是：\n" + getConfig(dataId));
            }
            Thread.sleep(100);
        }
    }

    /**
     * 某个服务现在健康的实例，每个写成「ip:port」
     */
    public Set<String> healthyInstances(String serviceName) {
        Set<String> instances = new TreeSet<>();
        for (JsonNode instance : instances(serviceName, true)) {
            instances.add(instance.path("ip").asText() + ":" + instance.path("port").asInt());
        }
        return instances;
    }

    /**
     * 把监听 port 的实例从 Nacos 上摘掉，等 Nacos 上确认它不在了才返回。
     *
     * 一个服务进程被停掉之后，Nacos 要等 15 秒左右收不到它的心跳才把它标成不健康，在那之前别的服务还会往这个地址发请求，
     * 下一个用例一上来就会撞上「查链路返回 500」。真实部署里进程正常关闭时会自己注销；但 Windows 上停进程没有机会做这件事，
     * 所以由测试在停掉进程之后来摘。
     *
     * 失败时抛的是 IllegalStateException 而不是断言失败：它是在清理现场的过程中调用的，不该用断言的形式报错
     */
    public void deregister(String serviceName, int port) throws InterruptedException {
        for (JsonNode instance : instances(serviceName, false)) {
            if (instance.path("port").asInt() != port) {
                continue;
            }
            String query = "/v1/ns/instance?serviceName=" + encode(serviceName)
                    + "&ip=" + encode(instance.path("ip").asText()) + "&port=" + port
                    + "&ephemeral=true&groupName=" + encode(GROUP);
            HttpResponse<String> response = delete(query);
            if (response.statusCode() != 200) {
                throw new IllegalStateException("从 Nacos 上摘除实例失败：" + serviceName + " " + query + "，Nacos 返回 "
                        + response.statusCode() + " " + response.body());
            }
        }
        // 和发布配置一样，摘除也是过一小会儿才在列表里看不到的
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (hasInstanceOnPort(serviceName, port)) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("摘除了 " + serviceName + " 端口 " + port + " 的实例，30 秒后 Nacos 上还能看到它："
                        + instances(serviceName, false));
            }
            Thread.sleep(100);
        }
    }
    private JsonNode instanceList(String serviceName) {
        return getJson("/v3/client/ns/instance/list?serviceName=" + encode(serviceName)
                + "&namespaceId=public&groupName=" + encode(GROUP));
    }

    private boolean hasInstanceOnPort(String serviceName, int port) {
        for (JsonNode instance : instanceList(serviceName).path("data")) {
            if (instance.path("port").asInt() == port) {
                return true;
            }
        }
        return false;
    }

    /**
     * 某个服务登记在 Nacos 上的实例
     *
     * @param healthyOnly true 时只算健康的
     */
    private List<JsonNode> instances(String serviceName, boolean healthyOnly) {
        List<JsonNode> instances = new ArrayList<>();
        for (JsonNode instance : instanceList(serviceName).path("data")) {
            if (!healthyOnly || instance.path("healthy").asBoolean(false)) {
                instances.add(instance);
            }
        }
        return instances;
    }

    /**
     * 等到某个服务在 Nacos 上正好有 count 个健康实例。进程启动完成后注册是同步完成的，但这里是到 Nacos 上确认，不靠猜
     */
    public void awaitHealthyInstances(String serviceName, int count, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (healthyInstances(serviceName).size() != count) {
            if (System.nanoTime() > deadline) {
                fail("等了 " + timeout.toSeconds() + " 秒，Nacos 上 " + serviceName + " 的健康实例还是 "
                        + healthyInstances(serviceName) + "，预期 " + count + " 个");
            }
            Thread.sleep(200);
        }
    }

    private JsonNode getJson(String pathAndQuery) {
        try {
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(baseUrl + pathAndQuery)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                fail("调 Nacos 失败：" + pathAndQuery + "，返回 " + response.statusCode() + " " + response.body());
            }
            return json.readTree(response.body());
        } catch (IOException ex) {
            throw new IllegalStateException("读不懂 Nacos 的返回：" + pathAndQuery, ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("等 Nacos 时被中断：" + pathAndQuery, ex);
        }
    }

    private HttpResponse<String> postForm(String pathAndQuery, String form) throws InterruptedException {
        try {
            return http.send(HttpRequest.newBuilder(URI.create(baseUrl + pathAndQuery))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString(form, StandardCharsets.UTF_8))
                    .build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException ex) {
            throw new IllegalStateException("调 Nacos 失败：" + pathAndQuery, ex);
        }
    }

    private HttpResponse<String> delete(String pathAndQuery) throws InterruptedException {
        try {
            return http.send(HttpRequest.newBuilder(URI.create(baseUrl + pathAndQuery)).DELETE().build(),
                    HttpResponse.BodyHandlers.ofString());
        } catch (IOException ex) {
            throw new IllegalStateException("调 Nacos 失败：" + pathAndQuery, ex);
        }
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
}
