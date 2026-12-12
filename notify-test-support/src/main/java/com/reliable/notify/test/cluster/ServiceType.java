package com.reliable.notify.test.cluster;

/**
 * 可以另起一个进程来跑的服务，以及它的主类在哪个模块
 */
public enum ServiceType {

    API("notify-api", "com.reliable.notify.api.ApiApplication"),
    SENDER("notify-sender", "com.reliable.notify.sender.SenderApplication"),
    SCHEDULER("notify-scheduler", "com.reliable.notify.scheduler.SchedulerApplication"),
    GATEWAY("notify-gateway", "com.reliable.notify.gateway.GatewayApplication");

    /**
     * 仓库根目录下这个服务的模块目录，编译产物在它的 target/classes 下
     */
    private final String moduleDirectory;

    /**
     * Spring Boot 的启动类
     */
    private final String mainClass;

    ServiceType(String moduleDirectory, String mainClass) {
        this.moduleDirectory = moduleDirectory;
        this.mainClass = mainClass;
    }

    public String moduleDirectory() {
        return moduleDirectory;
    }

    public String mainClass() {
        return mainClass;
    }

    /**
     * 服务名，和 Nacos 上注册的名字、spring.application.name 一致
     */
    public String serviceName() {
        return moduleDirectory;
    }
}
