package com.reliable.notify.test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * 仓库根目录的定位。
 *
 * 多模块之后，每个模块的测试默认在自己的模块目录下运行（Maven 的 basedir），而初始化脚本 sql/、docker-compose.yml、
 * .env 都在仓库根目录。这里从当前目录往上找，找到含有 sql/01_schema.sql 的那一层就认为是根目录
 */
public final class RepoRoot {

    private static volatile Path cached;

    private RepoRoot() {
    }

    /**
     * @return 仓库根目录
     */
    public static Path path() {
        Path root = cached;
        if (root == null) {
            synchronized (RepoRoot.class) {
                root = cached;
                if (root == null) {
                    root = find();
                    cached = root;
                }
            }
        }
        return root;
    }

    /**
     * 仓库根目录下的一个文件或目录
     */
    public static Path path(String relative) {
        return path().resolve(relative);
    }

    private static Path find() {
        // Surefire 会把模块目录放在 basedir 里；别的方式启动时退回当前工作目录
        String basedir = System.getProperty("basedir");
        Path current = basedir != null ? Path.of(basedir) : Path.of("").toAbsolutePath();
        current = current.toAbsolutePath().normalize();
        for (Path directory = current; directory != null; directory = directory.getParent()) {
            if (Files.isRegularFile(directory.resolve("sql/01_schema.sql"))) {
                return directory;
            }
        }
        throw new IllegalStateException("从 " + current + " 往上找不到仓库根目录（里面应该有 sql/01_schema.sql）");
    }

    /**
     * 仓库根目录下的一个目录，不存在就创建
     */
    public static Path directory(String relative) {
        Path directory = path(relative);
        try {
            Files.createDirectories(directory);
        } catch (IOException ex) {
            throw new IllegalStateException("创建目录失败：" + directory, ex);
        }
        return directory;
    }
}
