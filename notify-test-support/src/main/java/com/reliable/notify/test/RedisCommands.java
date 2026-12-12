package com.reliable.notify.test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * 不依赖任何 Redis 客户端，直接按 Redis 的协议（RESP）发几条命令。
 * 测试的公共模块不想为了清库、查个值把 Redisson 或 Lettuce 带进来：那些是服务自己的依赖
 */
public final class RedisCommands {

    private RedisCommands() {
    }

    /**
     * 清空这个 Redis 的全部数据
     */
    public static void flushAll(String host, int port) throws IOException {
        String reply = send(host, port, "FLUSHALL");
        if (!reply.startsWith("+OK")) {
            throw new IllegalStateException("清空 Redis 失败，Redis 的响应：" + reply);
        }
    }

    /**
     * 发一条不带参数的命令，返回响应的第一行
     */
    private static String send(String host, int port, String command) throws IOException {
        try (Socket socket = new Socket(host, port)) {
            socket.setSoTimeout(5000);
            OutputStream out = socket.getOutputStream();
            // RESP 数组：1 个参数，然后是参数的长度和内容
            byte[] name = command.getBytes(StandardCharsets.US_ASCII);
            out.write(("*1\r\n$" + name.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
            out.write(name);
            out.write("\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();
            InputStream in = socket.getInputStream();
            StringBuilder reply = new StringBuilder();
            int next;
            while ((next = in.read()) != -1) {
                reply.append((char) next);
                if (reply.toString().endsWith("\r\n")) {
                    break;
                }
            }
            return reply.toString();
        }
    }
}
