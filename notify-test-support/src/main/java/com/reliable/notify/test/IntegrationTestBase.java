package com.reliable.notify.test;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.io.IOException;

/**
 * 集成测试的公共基类：应用连的是 Testcontainers 起的一个真实的 MySQL 和一个真实的 Redis。
 *
 * 两个容器在模块的测试 JVM 里只起一次，所有子类共用；JVM 退出后由 Testcontainers 的 Ryuk 容器负责清理。
 * MySQL 的建表脚本和 docker-compose.yml 用的是同一份 sql/ 下的文件，所以测试里的数据库结构和本地 compose 环境是一致的
 *
 * 应用连库用的是哪个账号由各个服务自己的 application.yml 决定（和平时启动时一样），这里只把地址指到容器上。
 * 那是各个服务自己的账号，只能读写它名下的表，别的表一执行就会被数据库拒绝，和 compose 环境里完全一样。
 * 测试自己要对账、要读写别的服务的表时，用 {@link MySqlServer#rootJdbcTemplate()}：那是 root 账号，只给测试用
 */
public abstract class IntegrationTestBase {

    /**
     * 测试用的 MySQL。第一次访问这个字段时容器启动
     */
    protected static final MySQLContainer<?> MYSQL = MySqlServer.get().container();

    /**
     * 和 compose 里用的是同一个镜像。这里用通用容器就够了，不需要再引入 Testcontainers 的 Redis 模块
     */
    protected static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    static {
        REDIS.start();
    }

    /**
     * 应用默认自己的时区和数据库的时区是同一个（原因见 {@link MySqlServer} 类上的说明）。
     * 测试库是按这个 JVM 的时区起的，跑用例之前确认一下：环境不对时给一句看得懂的原因，
     * 而不是等到某个「时间还没到的消息被投递了」的断言莫名其妙地失败
     */
    @BeforeAll
    static void databaseAndJvmUseTheSameTimeZone() {
        MySqlServer.get().assertSameTimeZoneAsJvm();
    }

    /**
     * Redis 是这个模块的所有测试类共用的，上一个用例留下的频次计数、限流配置会影响下一个用例的判断，所以每个用例开始前清空一次。
     * 这里连的一定是 Testcontainers 起的 Redis（下面的 redisPort 把应用指到了容器的端口上），不会碰到 compose 里的那个
     */
    @BeforeEach
    void flushRedis() throws IOException {
        flushRedis(REDIS.getHost(), REDIS.getMappedPort(6379));
    }

    @DynamicPropertySource
    static void middlewareProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MySqlServer.get()::jdbcUrl);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379).toString());
        // 测试进程里同时缓存着好几个应用上下文（配置不同的测试类各一份），每个上下文都有自己的连接池，
        // 空闲时也会把连接占满不放。应用默认的 30 个连接是给单个实例用的，放到这里 5 个上下文就把 MySQL 的
        // 151 个连接占完了，后面的测试类全部报 Too many connections。测试用例本身最多同时用 8 个连接
        registry.add("spring.datasource.hikari.maximum-pool-size", () -> "8");
        // 提醒任务不在测试里定时触发（cron 配成 "-" 就是关闭）：用例里直接调用扫描方法，
        // 免得测试恰好跑在 9 点，被一次意外的扫描干扰了对表里数据的断言
        registry.add("notify.remind.cron", () -> "-");
        // 过期数据清理也不在测试里定时触发，理由同上：用例里直接调用清理方法
        registry.add("notify.cleanup.cron", () -> "-");
        // 发送服务自己的转发器（send_outbox）和接入服务的转发器一样，不在测试里定时投递：
        // 各个服务模块里的用例直接调用消费方法，不经过 MQ。真的走 MQ 的在 notify-e2e 的链路测试里
        registry.add("notify.send-outbox.scan-interval-ms", () -> "3600000");
        registry.add("notify.outbox.scan-interval-ms", () -> "3600000");
        registry.add("notify.guard.sample", () -> "false");
        registry.add("notify.auth.enabled", () -> "false");
        // 夜间屏蔽在测试里默认关掉，否则晚上跑测试时所有通知都会被推迟到第二天早上。
        // 需要验证夜间屏蔽的用例在自己的 @SpringBootTest 里把它打开。
        // 不依赖这几项配置的服务读不到它们也没有影响
        registry.add("notify.quiet-hours.enabled", () -> "false");
        // 测试进程里不连 Nacos：这些用例每个服务自己单独跑，服务之间调用用的 Feign 接口在用例里是 Mock 掉的，
        // 不需要注册，也不需要从配置中心读配置（各配置项用 @TestPropertySource 直接给）。连本机 8848 的话，
        // 没有 docker compose 的机器上每次启动上下文都要先等它超时。真的走 Nacos 的在 notify-e2e 的链路测试里
        registry.add("spring.cloud.nacos.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.config.enabled", () -> "false");
        // 上面关掉了配置中心，Spring Cloud Alibaba 启动时会检查 spring.config.import 里有没有 nacos，这里把检查也关掉
        registry.add("spring.cloud.nacos.config.import-check.enabled", () -> "false");
    }

    /**
     * 用 root 账号查测试库。给需要对账、要跨表读写的测试用；应用本身不用它
     */
    protected static DataSource rootDataSource() {
        return MySqlServer.get().rootDataSource();
    }

    /**
     * 用 root 账号清空几张表。测试清理自己造的数据时用它。
     *
     * 不能让应用自己的 Mapper 来删：每个服务的账号对它名下的表也不是什么操作都有（通知请求、发送记录、年费记录都没有 DELETE，
     * 见 sql/03_accounts.sql），用应用的数据源去删会被数据库拒绝，和线上一样
     */
    protected static void clearTables(String... tables) {
        JdbcTemplate root = MySqlServer.get().rootJdbcTemplate();
        for (String table : tables) {
            root.update("DELETE FROM " + table);
        }
    }

    /**
     * 清空一个 Redis 的全部数据。
     *
     * 不用 Redisson 或 Lettuce：那些是服务自己的依赖，接入服务不用 Redis，测试的公共模块也不该为了清库把客户端带进来。
     * FLUSHALL 是一条不带参数的命令，直接按 Redis 的协议（RESP）写过去就够了
     */
    public static void flushRedis(String host, int port) throws IOException {
        RedisCommands.flushAll(host, port);
    }
}
