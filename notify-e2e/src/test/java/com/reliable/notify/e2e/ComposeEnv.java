package com.reliable.notify.e2e;

import com.reliable.notify.test.RepoRoot;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 对 docker compose 环境本身的操作（停掉 Broker、再启动之类），用来制造故障
 */
final class ComposeEnv {

    private ComposeEnv() {
    }

    /**
     * 在仓库根目录执行 docker compose（docker-compose.yml 在那里），等它跑完。失败会让用例失败
     */
    static void runDockerCompose(String... args) throws Exception {
        List<String> command = new ArrayList<>(List.of("docker", "compose"));
        command.addAll(List.of(args));
        System.out.println("[compose] $ " + String.join(" ", command));

        Process process;
        try {
            process = new ProcessBuilder(command)
                    .directory(RepoRoot.path().toFile())
                    .inheritIO()
                    .start();
        } catch (IOException ex) {
            // 把「系统找不到指定的文件」翻译成能照着做的一句话
            fail("找不到 docker 命令，无法执行：" + String.join(" ", command)
                    + "。请确认 docker 在当前终端的 PATH 上（Docker Desktop 装在用户目录下时，之前开着的终端要重开一个）");
            return;
        }
        assertTrue(process.waitFor(120, TimeUnit.SECONDS),
                "docker compose 超时：" + String.join(" ", command));
        assertEquals(0, process.exitValue(), "docker compose 失败：" + String.join(" ", command));
    }
}
