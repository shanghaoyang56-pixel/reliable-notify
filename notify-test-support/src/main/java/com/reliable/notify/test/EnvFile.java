package com.reliable.notify.test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

/**
 * 读仓库根目录下的 .env（docker compose 和各个服务启动时读的也是它）。
 *
 * 用来在测试里查端口这类配置：先看环境变量，再看 .env，都没有就用调用方给的默认值，
 * 和 docker-compose.yml 里「${XXX_PORT:-默认值}」的取值顺序一致
 */
public final class EnvFile {

    private static volatile Map<String, String> values;

    private EnvFile() {
    }

    /**
     * @return 环境变量里有就用它；没有的话用 .env 里的；都没有用 defaultValue
     */
    public static String get(String key, String defaultValue) {
        String fromEnvironment = System.getenv(key);
        if (fromEnvironment != null && !fromEnvironment.isBlank()) {
            return fromEnvironment.trim();
        }
        return fileValues().getOrDefault(key, defaultValue);
    }

    public static int getInt(String key, int defaultValue) {
        return Integer.parseInt(get(key, String.valueOf(defaultValue)));
    }

    private static Map<String, String> fileValues() {
        Map<String, String> result = values;
        if (result == null) {
            synchronized (EnvFile.class) {
                result = values;
                if (result == null) {
                    result = read();
                    values = result;
                }
            }
        }
        return result;
    }

    private static Map<String, String> read() {
        Map<String, String> result = new HashMap<>();
        Path file = RepoRoot.path(".env");
        if (!Files.isRegularFile(file)) {
            return result;
        }
        try {
            for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                String trimmed = line.trim();
                if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                    continue;
                }
                int equals = trimmed.indexOf('=');
                if (equals > 0) {
                    result.put(trimmed.substring(0, equals).trim(), trimmed.substring(equals + 1).trim());
                }
            }
        } catch (IOException ex) {
            throw new IllegalStateException("读 .env 失败：" + file, ex);
        }
        return result;
    }
}
