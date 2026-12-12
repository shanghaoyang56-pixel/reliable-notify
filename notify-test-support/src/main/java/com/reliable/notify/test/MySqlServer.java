package com.reliable.notify.test;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.MountableFile;

import javax.sql.DataSource;

/**
 * 测试用的 MySQL：用 Testcontainers 起一个真实的 MySQL 8，按 sql/ 下的初始化脚本建表。
 *
 * 每个模块的测试 JVM 里只起一次，第一次用到的时候启动；JVM 退出后由 Testcontainers 的 Ryuk 容器负责清理。
 * 不依赖 Spring，所以不启动应用的测试（只验证初始化脚本的）也能用
 */
public final class MySqlServer {

    private static final MySqlServer INSTANCE = new MySqlServer();

    private final MySQLContainer<?> container;

    private MySqlServer() {
        container = new MySQLContainer<>("mysql:8.0")
                .withDatabaseName("notify")
                // 让容器里的时间是北京时间（compose 里是用 --default-time-zone=+08:00 设的）
                .withEnv("TZ", "Asia/Shanghai")
                // 数据卷是空的时候（第一次启动），MySQL 会按文件名顺序自动执行这三个脚本：建表、灌初始模板、建各个服务的账号。
                // 应用连库用的是各个服务自己的账号（和 compose 环境一样），所以账号必须由脚本建出来
                .withCopyFileToContainer(
                        MountableFile.forHostPath(RepoRoot.path("sql/01_schema.sql")), "/docker-entrypoint-initdb.d/01_schema.sql")
                .withCopyFileToContainer(
                        MountableFile.forHostPath(RepoRoot.path("sql/02_init_data.sql")), "/docker-entrypoint-initdb.d/02_init_data.sql")
                .withCopyFileToContainer(
                        MountableFile.forHostPath(RepoRoot.path("sql/03_accounts.sql")), "/docker-entrypoint-initdb.d/03_accounts.sql");
        container.start();
    }

    /**
     * 拿到这个 JVM 里的那一个（第一次调用时启动容器）
     */
    public static MySqlServer get() {
        return INSTANCE;
    }

    public MySQLContainer<?> container() {
        return container;
    }

    /**
     * 应用连库用的 JDBC 地址，指到容器映射出来的端口上
     */
    public String jdbcUrl() {
        return container.getJdbcUrl();
    }

    /**
     * 用 root 账号连测试库。给需要对账、要跨表读写的测试用；应用本身不用它。
     * Testcontainers 的 MySQL 容器里 root 的密码和普通账号的密码相同
     */
    public DataSource rootDataSource() {
        return new DriverManagerDataSource(
                container.getJdbcUrl(), "root", container.getPassword());
    }

    public JdbcTemplate rootJdbcTemplate() {
        return new JdbcTemplate(rootDataSource());
    }
}
