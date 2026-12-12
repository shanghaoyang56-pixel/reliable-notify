package com.reliable.notify.sender.framework.config;

import org.redisson.config.SingleServerConfig;
import org.redisson.spring.starter.RedissonAutoConfigurationCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import com.reliable.notify.sender.framework.config.RedissonConfig;

/**
 * Redisson 的超时和重试。
 *
 * Redisson 默认超时 3 秒、重试 3 次：Redis 卡死不响应时，一次调用要等十几秒才报错。
 * 而这个项目里消费每一条消息都要先访问 Redis（渠道限流、频次去重），消费线程会被它堵住，吞吐几乎为零。
 * 这里改成超时 500 毫秒、只重试 1 次：最坏 1 秒多就放弃，然后走「Redis 不可用时放行」，见 README 里的取舍说明。
 * 连接超时也一起调短：Redis 所在的机器整个不响应时，建立连接这一步默认会卡 10 秒
 */
@Configuration
public class RedissonConfig {

    @Bean
    public RedissonAutoConfigurationCustomizer redissonTimeoutCustomizer() {
        return config -> {
            SingleServerConfig server = config.useSingleServer();
            server.setTimeout(500)
                    .setRetryAttempts(1)
                    .setRetryInterval(200)
                    .setConnectTimeout(2000);
        };
    }
}
