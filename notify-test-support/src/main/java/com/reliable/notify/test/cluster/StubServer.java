package com.reliable.notify.test.cluster;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 测试用的一个假 HTTP 服务：JDK 自带的 HttpServer，按「方法 + 路径」给出事先放好的响应，并数一数每个路径被调了几次。
 * 用来当 Feign 客户端的对端，见 {@link FeignTestClients}
 */
public final class StubServer implements AutoCloseable {

    private record Key(String method, String path) {
    }

    private record Stub(int status, String body) {
    }

    private final HttpServer server;
    private final Map<Key, Stub> stubs = new ConcurrentHashMap<>();
    private final Map<Key, AtomicInteger> calls = new ConcurrentHashMap<>();

    /**
     * 每个「方法 + 路径」最近一次收到的请求体
     */
    private final Map<Key, String> lastBodies = new ConcurrentHashMap<>();

    private StubServer(HttpServer server) {
        this.server = server;
    }

    /**
     * 起在操作系统分配的端口上，用完必须 {@link #close()}
     */
    public static StubServer start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        StubServer stub = new StubServer(server);
        server.createContext("/", exchange -> {
            Key key = new Key(exchange.getRequestMethod(), exchange.getRequestURI().getPath());
            // 请求体读掉，不然对端可能收不到完整的响应
            stub.lastBodies.put(key, new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            stub.calls.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
            Stub response = stub.stubs.get(key);
            int status = response != null ? response.status() : 404;
            byte[] body = (response != null ? response.body() : "no stub for " + key).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json;charset=UTF-8");
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
        return stub;
    }

    /**
     * 给「方法 + 路径」放一个响应
     */
    public StubServer on(String method, String path, int status, String body) {
        stubs.put(new Key(method, path), new Stub(status, body));
        return this;
    }

    /**
     * @return 这个「方法 + 路径」被调用了几次
     */
    public int calls(String method, String path) {
        AtomicInteger count = calls.get(new Key(method, path));
        return count != null ? count.get() : 0;
    }

    /**
     * @return 这个「方法 + 路径」最近一次收到的请求体（JSON），没被调用过时返回 null
     */
    public String lastBody(String method, String path) {
        return lastBodies.get(new Key(method, path));
    }

    public String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
