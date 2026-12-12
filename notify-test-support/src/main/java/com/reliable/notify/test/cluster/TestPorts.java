package com.reliable.notify.test.cluster;

import java.io.IOException;
import java.net.ServerSocket;
import java.security.SecureRandom;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 给测试另起的服务进程挑端口。
 *
 * 不用「--server.port=0 让操作系统分配」：服务之间要互相调用（接入服务向发送服务取链路，发送服务向接入服务取消息体），
 * 地址是写在每个进程的配置里的，所以别的进程的端口要在它启动之前就知道，只能提前挑好一个再传进去。
 *
 * 挑的端口都在 24000 到 24999 之间，不落在 Windows 的动态端口范围里（默认 49152 起）。
 * 之前在动态范围里挑空闲端口时撞过一次：刚探出来是空的，交给另一个进程去监听，中间被别的程序的对外连接占走了
 */
public final class TestPorts {

    /**
     * 挑端口的范围：[FROM, TO]。挑一台开发机上 unlikely 被常驻程序监听的区段，也不在系统动态分配的范围里
     */
    public static final int FROM = 24000;
    public static final int TO = 24999;

    private static final SecureRandom RANDOM = new SecureRandom();

    /**
     * 这个测试 JVM 已经发出去的端口，不再发给别的进程
     */
    private static final Set<Integer> HANDED_OUT = ConcurrentHashMap.newKeySet();

    private TestPorts() {
    }

    /**
     * 挑一个现在没人监听的端口。从这个区段里随机挑一个起点往后找，找到第一个能绑定、也没发出去过的
     *
     * @throws IllegalStateException 整个区段都找不到空闲端口
     */
    public static synchronized int allocate() {
        int width = TO - FROM + 1;
        int start = FROM + RANDOM.nextInt(width);
        for (int offset = 0; offset < width; offset++) {
            int port = FROM + (start - FROM + offset) % width;
            if (HANDED_OUT.contains(port) || !isFree(port)) {
                continue;
            }
            HANDED_OUT.add(port);
            return port;
        }
        throw new IllegalStateException("在 " + FROM + " 到 " + TO + " 之间找不到空闲端口");
    }

    /**
     * 这个端口现在能不能绑定上（能，说明没人监听它）
     */
    private static boolean isFree(int port) {
        try (ServerSocket socket = new ServerSocket(port)) {
            return true;
        } catch (IOException ex) {
            return false;
        }
    }
}
