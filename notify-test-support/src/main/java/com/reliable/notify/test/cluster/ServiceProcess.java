package com.reliable.notify.test.cluster;

import com.reliable.notify.test.RepoRoot;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * 测试另起的一个服务进程。
 *
 * 和平时用 java -jar 启动一个服务是一回事：自己的 JVM、自己的端口、自己的数据库连接，所以测出来的是多个进程一起跑的行为
 * （一个进程被杀掉不影响别的、同一个消费组多个实例怎么分消息，等等）。
 *
 * 类路径就是这个服务自己的：模块的 target/classes，加上 Maven 给它解析出来的运行时依赖（和打成的 jar 里是同一套），
 * 所以它不会看见别的服务才有的依赖，和真实部署是一回事。
 * 不把测试 JVM 的类路径整个交给它：那个类路径上什么都有，别的服务的依赖（比如接入服务根本不用的 Redisson）、
 * 别的服务里的 application.yml 都会被带进来
 */
public final class ServiceProcess implements AutoCloseable {
    private static final String TEST_KEY = java.util.Base64.getEncoder().encodeToString(
            new java.security.SecureRandom().generateSeed(32));

    public static String bearer(com.reliable.notify.security.NotifyAccess.Role role) {
        return "Bearer " + new com.reliable.notify.security.NotifyAccess(TEST_KEY).issue("compose", role);
    }

    /**
     * Spring Boot 启动完成后打印的那一行。Tomcat 是接入、发送、定时三个服务（Servlet），Netty 是网关（Reactive）
     */
    private static final Pattern STARTED = Pattern.compile("(?:Tomcat|Netty) started on port (\\d+)");

    /**
     * 进程启动后最多等这么久。机器内存紧的时候一个 Spring Boot 进程要十几秒才起来
     */
    private static final Duration START_TIMEOUT = Duration.ofSeconds(180);

    private final ServiceType type;
    private final Process process;
    private final Path logFile;
    private final int port;

    private ServiceProcess(ServiceType type, Process process, Path logFile, int port) {
        this.type = type;
        this.process = process;
        this.logFile = logFile;
        this.port = port;
    }

    /**
     * 另起一个服务进程，等它启动完成（端口已经在监听）之后才返回
     *
     * @param port      让它监听的端口，由调用方事先挑好（见 {@link TestPorts}）：别的进程要在它启动之前就知道它的地址
     * @param logDir    日志写到哪个目录
     * @param overrides 要覆盖的配置，key 不带前面的「--」
     * @param sequence  同一种服务这次是第几个进程，只用来给日志文件起名
     * @throws PortTakenException 端口在它监听之前被别的程序占走了。调用方换一个端口重试就行
     */
    static ServiceProcess start(ServiceType type, int port, Path logDir, Map<String, String> overrides, int sequence)
            throws IOException, InterruptedException {
        String maxHeap = System.getProperty("notify.test.childHeap", "288m");
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        // 堆上限压得比较小：一台开发机上要同时开好几个服务进程，还有测试 JVM 自己。真跑不动的话用 notify.test.childHeap 调大
        List<String> command = new ArrayList<>(List.of(javaBin,
                "-Xms64m", "-Xmx" + maxHeap, "-XX:MaxDirectMemorySize=64m", "-XX:ReservedCodeCacheSize=96m", "-Xss1m",
                "-Dfile.encoding=UTF-8", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8",
                "-cp", classpathOf(type), type.mainClass(),
                "--server.port=" + port));
        Map<String, String> properties = new HashMap<>(testFriendlyProperties());
        // 调用方传了同名的配置时，以调用方的为准
        properties.putAll(overrides);
        properties.forEach((key, value) -> command.add("--" + key + "=" + value));

        Files.createDirectories(logDir);
        Path logFile = logDir.resolve(type.moduleDirectory() + "-" + sequence + ".log");
        ProcessBuilder builder = new ProcessBuilder(command);
        builder.environment().put("NOTIFY_JWT_KEY", TEST_KEY);
        // 工作目录是仓库根目录：服务启动时读的 .env 在那里
        builder.directory(RepoRoot.path().toFile());
        builder.redirectErrorStream(true);
        // 子进程的日志写到文件：出问题时能回头看，又不会和测试自己的日志混在一起
        builder.redirectOutput(logFile.toFile());

        ServiceProcess app = new ServiceProcess(type, builder.start(), logFile, port);
        try {
            app.awaitStarted();
            return app;
        } catch (IOException | InterruptedException | RuntimeException | Error ex) {
            // 没起来就别把进程留在后台占着端口
            app.close();
            throw ex;
        }
    }

    /**
     * 子进程读不到测试类用 @DynamicPropertySource 设的配置，所以这里统一传给它，和测试里的约定保持一致
     */
    static Map<String, String> testFriendlyProperties() {
        return Map.of(
                // 夜间屏蔽关掉：否则晚上跑测试，子进程会把通知推迟到第二天早上
                "notify.quiet-hours.enabled", "false",
                // 定时提醒和过期数据清理关掉：测试里触发的扫描不该被定时的那次搅进来
                "notify.remind.cron", "-",
                "notify.cleanup.cron", "-");
    }

    /**
     * 这个服务的类路径，见类上的说明
     */
    static String classpathOf(ServiceType type) {
        Path classes = RepoRoot.path(type.moduleDirectory() + "/target/classes");
        Path classpathFile = RepoRoot.path(type.moduleDirectory() + "/target/runtime-classpath.txt");
        if (!Files.isDirectory(classes) || !Files.isRegularFile(classpathFile)) {
            throw new IllegalStateException("找不到 " + classes + " 或 " + classpathFile + "。"
                    + "链路测试要在仓库根目录运行（mvn test -Dcompose=true），让各个服务模块先编译、生成类路径；"
                    + "只跑一个模块的话要带上 -am");
        }
        try {
            return classes + File.pathSeparator + Files.readString(classpathFile, StandardCharsets.UTF_8).trim();
        } catch (IOException ex) {
            throw new IllegalStateException("读不到 " + classpathFile, ex);
        }
    }

    private void awaitStarted() throws IOException, InterruptedException {
        long deadline = System.nanoTime() + START_TIMEOUT.toNanos();
        while (true) {
            if (!process.isAlive()) {
                String tail = logTail();
                if (tail.contains("was already in use")) {
                    throw new PortTakenException(port, tail);
                }
                throw new IllegalStateException(name() + " 进程启动过程中就退出了，退出码 " + process.exitValue()
                        + "。日志：" + logFile + "，末尾：\n" + tail);
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException(name() + " 进程 " + START_TIMEOUT.toSeconds() + " 秒内没有启动完成。日志："
                        + logFile + "，末尾：\n" + logTail());
            }
            java.util.regex.Matcher matcher = STARTED.matcher(readLog());
            if (matcher.find()) {
                int actual = Integer.parseInt(matcher.group(1));
                if (actual != port) {
                    throw new IllegalStateException(name() + " 进程监听的端口是 " + actual + "，不是指定的 " + port);
                }
                return;
            }
            Thread.sleep(200);
        }
    }

    public ServiceType type() {
        return type;
    }

    /**
     * 它监听的端口
     */
    public int port() {
        return port;
    }

    public String baseUri() {
        return "http://127.0.0.1:" + port;
    }

    /**
     * 直接调这个进程自己的接口（不经过网关）
     */
    public RestClient restClient() {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(5000);
        factory.setReadTimeout(60_000);
        return RestClient.builder().baseUrl(baseUri()).requestFactory(factory)
                .defaultHeader("Authorization", bearer(com.reliable.notify.security.NotifyAccess.Role.ADMIN)).build();
    }

    public Path logFile() {
        return logFile;
    }

    private String name() {
        return type.moduleDirectory();
    }

    /**
     * @return 进程是否已经退出
     */
    public boolean hasExited() {
        return !process.isAlive();
    }

    /**
     * 等进程退出
     *
     * @return 退出码；超时了返回空
     */
    public Optional<Integer> awaitExit(Duration timeout) throws InterruptedException {
        return process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)
                ? Optional.of(process.exitValue()) : Optional.empty();
    }

    /**
     * 日志里能匹配 pattern 的行数。用来从外面数「这个进程里发生了几次什么事」
     */
    public long countLogLines(Pattern pattern) throws IOException {
        List<String> lines = Files.readAllLines(logFile, StandardCharsets.UTF_8);
        return lines.stream().filter(line -> pattern.matcher(line).find()).count();
    }

    /**
     * 把现在日志里的内容整个读出来
     */
    public String readLog() throws IOException {
        return Files.isRegularFile(logFile) ? Files.readString(logFile, StandardCharsets.UTF_8) : "";
    }

    /**
     * 日志末尾的若干行，出问题时放进断言信息里
     */
    public String logTail() throws IOException {
        return logTail(40);
    }

    /**
     * 日志末尾的若干行
     */
    public String logTail(int count) throws IOException {
        if (!Files.isRegularFile(logFile)) {
            return "（读不到日志文件 " + logFile + "）";
        }
        List<String> all = Files.readAllLines(logFile, StandardCharsets.UTF_8);
        return String.join("\n", all.subList(Math.max(0, all.size() - count), all.size()));
    }

    /**
     * 立刻杀掉这个进程（相当于 kill -9），不等它做任何清理
     */
    public void kill() {
        process.destroyForcibly();
        try {
            process.waitFor(15, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
        deregister();
    }

    /**
     * 关掉这个进程。先正常关闭，等不到再强杀
     */
    @Override
    public void close() {
        process.destroy();
        try {
            if (!process.waitFor(20, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                process.waitFor(15, TimeUnit.SECONDS);
            }
        } catch (InterruptedException ex) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
        }
        deregister();
    }

    /**
     * 进程停掉之后，把它在 Nacos 上的注册摘掉（原因见 {@link NacosServer#deregister}）。
     * Windows 上停进程不会触发 Spring 的正常关闭流程，服务自己没机会注销
     *
     * 摘除失败不往上抛：这里多半是在清理现场，抛出去会把真正的失败原因盖住。但要说出来，
     * Nacos 上留着一个已经不存在的实例，后面的用例会受影响
     */
    private void deregister() {
        try {
            NacosServer.get().deregister(type.serviceName(), port);
        } catch (IllegalStateException ex) {
            System.err.println("[local-cluster] 停掉 " + name() + "（端口 " + port + "）之后没能把它从 Nacos 上摘掉，"
                    + "最长 15 秒内别的服务还会往这个地址发请求。原因：" + ex.getMessage());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 端口在进程监听之前被别的程序占走了。调用方换一个端口重试就行
     */
    static final class PortTakenException extends IllegalStateException {

        PortTakenException(int port, String logTail) {
            super("端口 " + port + " 在进程监听之前被别的程序占走了，换一个端口重试即可。进程日志末尾：\n" + logTail);
        }
    }
}
