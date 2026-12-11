package com.reliable.notify;

import jakarta.annotation.Resource;
import org.junit.jupiter.api.BeforeEach;
import org.redisson.api.RedissonClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * 集成测试的公共基类：用 Testcontainers 起一个真实的 MySQL 和一个真实的 Redis。
 *
 * 两个容器定义成静态的，整个 JVM 只起一次，所有子类共用；JVM 退出后由 Testcontainers 的 Ryuk 容器负责清理。
 * MySQL 的建表脚本和 docker-compose.yml 用的是同一份 sql/ 下的文件：容器第一次启动时自动执行，
 * 所以测试里的数据库结构和本地 compose 环境是一致的
 */
public abstract class IntegrationTestBase {

    protected static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.0")
            .withDatabaseName("notify")
            // 和 compose 里一样，让容器里的时间是北京时间（compose 里是用 --default-time-zone=+08:00 设的）
            .withEnv("TZ", "Asia/Shanghai")
            .withCopyFileToContainer(
                    MountableFile.forHostPath("sql/01_schema.sql"), "/docker-entrypoint-initdb.d/01_schema.sql")
            .withCopyFileToContainer(
                    MountableFile.forHostPath("sql/02_init_data.sql"), "/docker-entrypoint-initdb.d/02_init_data.sql");

    /**
     * 和 compose 里用的是同一个镜像。这里用通用容器就够了，不需要再引入 Testcontainers 的 Redis 模块
     */
    protected static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    static {
        MYSQL.start();
        REDIS.start();
    }

    @Resource
    private RedissonClient redissonClient;

    /**
     * Redis 是所有测试类共用的，上一个用例留下的频次计数、限流配置会影响下一个用例的判断，所以每个用例开始前清空一次。
     * 这里连的一定是 Testcontainers 起的 Redis（下面的 redisPort 把应用指到了容器的端口上），不会碰到 compose 里的那个
     */
    @BeforeEach
    void flushRedis() {
        redissonClient.getKeys().flushdb();
    }

    @DynamicPropertySource
    static void middlewareProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379).toString());
        // 测试进程里同时缓存着十来个应用上下文（配置不同的测试类各一份），每个上下文都有自己的连接池，
        // 空闲时也会把连接占满不放。应用默认的 30 个连接是给单个实例用的，放到这里 5 个上下文就把 MySQL 的
        // 151 个连接占完了，后面的测试类全部报 Too many connections。测试用例本身最多同时用 8 个连接
        registry.add("spring.datasource.hikari.maximum-pool-size", () -> "8");
        // 提醒任务不在测试里定时触发（cron 配成 "-" 就是关闭）：用例里直接调用扫描方法，
        // 免得测试恰好跑在 9 点，被一次意外的扫描干扰了对表里数据的断言
        registry.add("notify.remind.cron", () -> "-");
        // 过期数据清理也不在测试里定时触发，理由同上：用例里直接调用清理方法
        registry.add("notify.cleanup.cron", () -> "-");
        // 夜间屏蔽在测试里默认关掉，否则晚上跑测试时所有通知都会被推迟到第二天早上。
        // 需要验证夜间屏蔽的用例在自己的 @SpringBootTest 里把它打开
        registry.add("notify.quiet-hours.enabled", () -> "false");
    }
}
