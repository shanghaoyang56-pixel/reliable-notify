package com.reliable.notify.test;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.MountableFile;

import javax.sql.DataSource;
import java.time.Instant;
import java.time.ZoneId;

/**
 * 测试用的 MySQL：用 Testcontainers 起一个真实的 MySQL 8，按 sql/ 下的初始化脚本建表。
 *
 * 每个模块的测试 JVM 里只起一次，第一次用到的时候启动；JVM 退出后由 Testcontainers 的 Ryuk 容器负责清理。
 * 不依赖 Spring，所以不启动应用的测试（只验证初始化脚本的）也能用
 *
 * 容器的时区设成测试 JVM 的默认时区，而不是像 compose 那样固定成北京时间。应用默认「自己的时区和数据库的时区是同一个」：
 * 一条消息什么时候重试，是按 JVM 的时钟算好写进库的；它到没到时间，却是用 MySQL 的 NOW() 判断的。
 * 测试库固定成北京时间的话，在别的时区的机器上（GitHub Actions 的 runner 是 UTC）两边差 8 个小时，
 * 「1 小时后重试」的消息在数据库看来是 7 小时前，用例就会以看不出原因的方式失败。
 * 跟着 JVM 走，不管在哪个时区的机器上跑，两边都是一致的；IntegrationTestBase 在跑用例之前会确认这一点
 */
public final class MySqlServer {

    private static final MySqlServer INSTANCE = new MySqlServer();

    private final MySQLContainer<?> container;

    private MySqlServer() {
        container = new MySQLContainer<>("mysql:8.0")
                .withDatabaseName("notify")
                // 容器里的时区跟着测试 JVM 的默认时区走，原因见类上面的说明
                .withEnv("TZ", ZoneId.systemDefault().getId())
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

    /**
     * 确认测试库的时钟和测试 JVM 的时钟对得上，也就是两边的时区相同；对不上就抛异常说明原因。
     *
     * 比的是「现在这个时刻的 UTC 偏移」，不比时区的名字：数据库那边可能是 +08:00 这样的固定偏移，
     * JVM 这边是 Asia/Shanghai，名字不一样但时钟是一样的
     */
    public void assertSameTimeZoneAsJvm() {
        Integer dbOffsetMinutes = rootJdbcTemplate().queryForObject(
                "SELECT TIMESTAMPDIFF(MINUTE, UTC_TIMESTAMP(), NOW())", Integer.class);
        int jvmOffsetMinutes = ZoneId.systemDefault().getRules().getOffset(Instant.now()).getTotalSeconds() / 60;
        if (dbOffsetMinutes == null || dbOffsetMinutes != jvmOffsetMinutes) {
            throw new IllegalStateException("测试库和测试 JVM 不在同一个时区：数据库是 UTC" + describeOffset(dbOffsetMinutes)
                    + "，JVM 是 UTC" + describeOffset(jvmOffsetMinutes) + "（" + ZoneId.systemDefault() + "）。"
                    + "应用默认两边的时钟一致，见 MySqlServer 类上的说明。"
                    + "容器的时区是按 JVM 的默认时区设的（TZ 环境变量），检查一下是不是这个时区的名字 MySQL 认不出来，"
                    + "或者有人只改了其中一边");
        }
    }

    private static String describeOffset(Integer offsetMinutes) {
        if (offsetMinutes == null) {
            return "（查不到）";
        }
        return String.format("%+03d:%02d", offsetMinutes / 60, Math.abs(offsetMinutes % 60));
    }
}
