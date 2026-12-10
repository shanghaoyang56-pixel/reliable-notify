package com.reliable.notify;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.MountableFile;

/**
 * 集成测试的公共基类：用 Testcontainers 起一个真实的 MySQL。
 *
 * 容器定义成静态的，整个 JVM 只起一次，所有子类共用；JVM 退出后由 Testcontainers 的 Ryuk 容器负责清理。
 * 建表脚本和 docker-compose.yml 用的是同一份 sql/ 下的文件：容器第一次启动时自动执行，
 * 所以测试里的数据库结构和本地 compose 环境是一致的
 */
public abstract class MysqlIntegrationTestBase {

    protected static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.0")
            .withDatabaseName("notify")
            // 和 compose 里一样，让容器里的时间是北京时间（compose 里是用 --default-time-zone=+08:00 设的）
            .withEnv("TZ", "Asia/Shanghai")
            .withCopyFileToContainer(
                    MountableFile.forHostPath("sql/01_schema.sql"), "/docker-entrypoint-initdb.d/01_schema.sql")
            .withCopyFileToContainer(
                    MountableFile.forHostPath("sql/02_init_data.sql"), "/docker-entrypoint-initdb.d/02_init_data.sql");

    static {
        MYSQL.start();
    }

    @DynamicPropertySource
    static void mysqlProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }
}
