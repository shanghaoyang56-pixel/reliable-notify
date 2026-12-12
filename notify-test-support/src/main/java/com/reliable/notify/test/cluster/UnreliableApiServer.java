package com.reliable.notify.test.cluster;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 测试用的一个「会出问题的假接入服务」：接口的路径和接入服务一样，行为可以在运行时切换，用来模拟下游的几种状态。
 *
 * 正常时按接入服务的格式回答 POST /notify/send 和 GET /internal/notify/templates。
 * 切成「卡死」：接下连接但一直不响应，相当于下游的进程还在、线程却全都堵住了，调用方只能等到自己超时。
 * 切成「业务错误」：提交通知一律回答 409（业务键重复）。
 *
 * 和 {@link StubServer} 的区别：那个是「按路径放好响应」的假服务，用来测接口约定；这个的重点是能在运行时切换行为，
 * 测的是调用方在下游出各种问题时的反应（超时、熔断）
 */
public final class UnreliableApiServer implements AutoCloseable {

    public enum Behaviour {

        /** 正常回答 */
        NORMAL,

        /** 接下连接，但一直不响应 */
        HANG,

        /** 提交通知一律回答 409（业务键重复），其余照常 */
        BUSINESS_ERROR
    }

    /**
     * 卡死状态最长维持这么久。之后即使没人把行为切回去，也会把挂着的请求放掉，不把线程永远占着
     */
    private static final Duration MAX_HANG = Duration.ofSeconds(30);

    private final HttpServer server;

    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "unreliable-api");
        thread.setDaemon(true);
        return thread;
    });

    private volatile Behaviour behaviour = Behaviour.NORMAL;

    /**
     * 收到的请求数，卡死状态下的也算。熔断器打开之后调用方不该再发请求，用这个数来验证
     */
    private final AtomicInteger requests = new AtomicInteger();

    private UnreliableApiServer(HttpServer server) {
        this.server = server;
    }

    public static UnreliableApiServer start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        UnreliableApiServer api = new UnreliableApiServer(server);
        server.createContext("/", api::handle);
        // 每个请求一个线程：卡死的请求各挂各的，互不耽误
        server.setExecutor(api.executor);
        server.start();
        return api;
    }

    public void behave(Behaviour behaviour) {
        this.behaviour = behaviour;
    }

    public int requests() {
        return requests.get();
    }

    public String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private void handle(HttpExchange exchange) throws IOException {
        requests.incrementAndGet();
        try {
            if (behaviour == Behaviour.HANG) {
                hang();
                // 等到这里时调用方早就超时走了。什么都不用回，把连接关掉就行
                return;
            }
            String path = exchange.getRequestURI().getPath();
            int status = 200;
            String body;
            if (path.equals("/notify/send")) {
                if (behaviour == Behaviour.BUSINESS_ERROR) {
                    status = 409;
                    body = "{\"code\":409,\"msg\":\"重复的通知请求\",\"data\":null}";
                } else {
                    body = "{\"code\":0,\"msg\":\"\",\"data\":{\"requestId\":\"req-from-unreliable-api\"}}";
                }
            } else if (path.startsWith("/internal/notify/templates")) {
                body = "{\"code\":0,\"msg\":\"\",\"data\":[{\"code\":\"T_SMS\",\"channel\":\"SMS\"}]}";
            } else {
                status = 404;
                body = "{\"code\":404,\"msg\":\"no stub for " + path + "\",\"data\":null}";
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json;charset=UTF-8");
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        } finally {
            exchange.close();
        }
    }

    private void hang() {
        long deadline = System.nanoTime() + MAX_HANG.toNanos();
        while (behaviour == Behaviour.HANG && System.nanoTime() < deadline) {
            try {
                Thread.sleep(20);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
