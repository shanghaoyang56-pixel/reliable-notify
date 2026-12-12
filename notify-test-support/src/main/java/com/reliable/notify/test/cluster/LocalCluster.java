package com.reliable.notify.test.cluster;

import com.reliable.notify.test.RepoRoot;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 测试用的「一套微服务」：在本机上把各个服务各起一个进程，连的是同一套 docker compose 中间件。
 *
 * 整个测试 JVM 共用一份（见 {@link #shared()}）：接入服务和发送服务启动一次之后一直开着，所有链路测试共用，
 * 不用每个测试类都重新等它们启动。定时服务和网关按需启动，用例结束时关掉。
 * 需要特殊配置的进程（打开故障注入开关的、第二个实例）用 {@link #startExtra} 另起，
 * 用例结束时会一起关掉，默认的那两个进程会被恢复成运行状态（见 {@link #restoreDefault()}）
 */
public final class LocalCluster {

    private static final LocalCluster SHARED = new LocalCluster();

    /**
     * 默认一直开着的两个服务：有了它们整条链路（提交 → outbox → RocketMQ → 消费 → 渠道）就能跑通
     */
    private static final List<ServiceType> DEFAULT_SERVICES = List.of(ServiceType.API, ServiceType.SENDER);

    /**
     * 每种服务默认的那一个进程
     */
    private final Map<ServiceType, ServiceProcess> defaults = new EnumMap<>(ServiceType.class);

    /**
     * 每种服务默认进程的端口，第一次用到这种服务时挑好，之后不变。
     *
     * 服务之间要互相调用（接入服务向发送服务取链路、发送服务向接入服务取消息体、定时服务调接入服务的发送接口），
     * 对方的地址是写在每个进程的配置里的，所以对方还没启动就得先知道它会用哪个端口
     */
    private final Map<ServiceType, Integer> ports = new EnumMap<>(ServiceType.class);

    /**
     * 用例临时另起的进程
     */
    private final List<ServiceProcess> extras = new ArrayList<>();

    /**
     * 给日志文件编号：同一种服务起过几次
     */
    private final Map<ServiceType, AtomicInteger> sequences = new EnumMap<>(ServiceType.class);

    private final Path logDirectory;

    private LocalCluster() {
        this.logDirectory = RepoRoot.directory("notify-e2e/target/service-logs");
        // 测试 JVM 退出时（正常跑完、被中断）把所有子进程带走，不给机器留下还在占着端口的孤儿进程
        Runtime.getRuntime().addShutdownHook(new Thread(LocalCluster::shutdownShared, "local-cluster-shutdown"));
    }

    /**
     * 整个测试 JVM 共用的那一套
     */
    public static LocalCluster shared() {
        return SHARED;
    }

    private static void shutdownShared() {
        SHARED.shutdown();
    }

    /**
     * 确保某个服务有一个默认进程在跑，没有就启动一个
     */
    public synchronized ServiceProcess ensure(ServiceType type) throws IOException, InterruptedException {
        ServiceProcess process = defaults.get(type);
        if (process == null || process.hasExited()) {
            process = startWithRetry(type, portOf(type), Map.of(), true);
            defaults.put(type, process);
        }
        return process;
    }

    /**
     * 确保默认的那两个服务都在跑
     */
    public synchronized void ensureDefault() throws IOException, InterruptedException {
        for (ServiceType type : DEFAULT_SERVICES) {
            ensure(type);
        }
    }

    /**
     * 拿到某个服务默认的那个进程
     *
     * @throws IllegalStateException 这个服务现在没有在跑
     */
    public synchronized ServiceProcess require(ServiceType type) {
        ServiceProcess process = defaults.get(type);
        if (process == null || process.hasExited()) {
            throw new IllegalStateException(type.moduleDirectory() + " 现在没有在运行");
        }
        return process;
    }

    /**
     * 某个服务现在有没有默认进程在跑
     */
    public synchronized boolean isRunning(ServiceType type) {
        ServiceProcess process = defaults.get(type);
        return process != null && !process.hasExited();
    }

    /**
     * 停掉某个服务默认的那个进程（正常关闭）。用来模拟「这个服务下线了」
     */
    public synchronized void stop(ServiceType type) {
        ServiceProcess process = defaults.remove(type);
        if (process != null) {
            process.close();
        }
    }

    /**
     * 另起一个进程。同一种服务可以起多个（例如第二个发送服务实例），每个和默认进程连同一套中间件
     *
     * @param overrides 要覆盖的配置，key 不带前面的「--」
     */
    public synchronized ServiceProcess startExtra(ServiceType type, Map<String, String> overrides)
            throws IOException, InterruptedException {
        ServiceProcess process = startWithRetry(type, TestPorts.allocate(), overrides, false);
        extras.add(process);
        return process;
    }

    /**
     * 把拓扑恢复成默认的样子：关掉所有临时另起的进程和定时服务、网关，默认的那两个服务不在跑的话重新启动。
     * 每个链路用例结束时都会调用，前一个用例把哪个服务停了、起了什么特殊的进程，都不会漏给下一个用例
     *
     * 定时服务和网关用完就关，是因为它们只有少数几个用例需要：每个进程都是一整个 Spring Boot 应用，
     * 开发机上内存有限，没必要让所有用例都背着它们。需要它们的用例自己调用 {@link #ensure(ServiceType)} 拉起来
     */
    public synchronized void restoreDefault() throws IOException, InterruptedException {
        List<ServiceProcess> toClose = new ArrayList<>(extras);
        extras.clear();
        for (ServiceType type : ServiceType.values()) {
            ServiceProcess process = defaults.get(type);
            // 中途被用例杀掉的默认进程也从记录里拿掉，下面 ensure 会重新启动一个；定时服务和网关不留着
            if (process != null && (process.hasExited() || !DEFAULT_SERVICES.contains(type))) {
                defaults.remove(type);
                toClose.add(process);
            }
        }
        for (ServiceProcess process : toClose) {
            process.close();
        }
        ensureDefault();
    }

    /**
     * 某一种服务现在在跑的所有进程：默认的那个，加上临时另起的。都没有时是空列表
     */
    public synchronized List<ServiceProcess> running(ServiceType type) {
        List<ServiceProcess> result = new ArrayList<>();
        ServiceProcess process = defaults.get(type);
        if (process != null && !process.hasExited()) {
            result.add(process);
        }
        for (ServiceProcess extra : extras) {
            if (extra.type() == type && !extra.hasExited()) {
                result.add(extra);
            }
        }
        return result;
    }

    /**
     * 关掉所有子进程
     */
    public synchronized void shutdown() {
        List<ServiceProcess> all = new ArrayList<>(extras);
        all.addAll(defaults.values());
        extras.clear();
        defaults.clear();
        for (ServiceProcess process : all) {
            process.close();
        }
    }

    private int portOf(ServiceType type) {
        Integer port = ports.get(type);
        if (port == null) {
            port = TestPorts.allocate();
            ports.put(type, port);
        }
        return port;
    }

    /**
     * 启动一个进程，并把别的服务的默认地址告诉它。
     * 端口在它监听之前被占走的情况很少见，碰到了就换一个端口重来（最多三次）
     *
     * @param defaultProcess 这是不是这种服务的默认进程。是的话，它最后用的端口要记下来，别的进程按这个地址找它
     */
    private ServiceProcess startWithRetry(ServiceType type, int port, Map<String, String> overrides, boolean defaultProcess)
            throws IOException, InterruptedException {
        Map<String, String> properties = new HashMap<>(peerAddresses(type));
        // 调用方传了同名的配置时，以调用方的为准
        properties.putAll(overrides);
        int sequence = sequences.computeIfAbsent(type, key -> new AtomicInteger()).incrementAndGet();
        for (int attempt = 1; ; attempt++) {
            try {
                return ServiceProcess.start(type, port, logDirectory, properties, sequence);
            } catch (ServiceProcess.PortTakenException ex) {
                if (attempt >= 3) {
                    throw ex;
                }
                port = TestPorts.allocate();
                if (defaultProcess) {
                    ports.put(type, port);
                }
            }
        }
    }

    /**
     * 别的服务的默认地址，作为配置项传给要启动的进程。
     * 接入服务要知道发送服务在哪（链路查询），发送服务和定时服务要知道接入服务在哪（取消息体、提交通知），定时服务还要知道发送服务在哪（触发清理）
     */
    private Map<String, String> peerAddresses(ServiceType type) {
        Map<String, String> properties = new HashMap<>();
        if (type != ServiceType.API) {
            properties.put("notify.clients.api-url", "http://127.0.0.1:" + portOf(ServiceType.API));
        }
        if (type != ServiceType.SENDER) {
            properties.put("notify.clients.sender-url", "http://127.0.0.1:" + portOf(ServiceType.SENDER));
        }
        return properties;
    }
}
