package com.reliable.notify.sender.controller;

import com.reliable.notify.sender.service.sync.SyncSendService;
import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.web.servlet.MockMvc;

import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * 同步对照接口的开关。
 *
 * 这个接口原来在接入服务里，拆分后跟着渠道处理器一起搬到了发送服务（它要在请求线程里直接调渠道，而渠道都在这里），
 * 所以原来放在接入服务接口测试里的那条「默认不加载」的断言也跟着搬了过来
 */
@Tag("mysql")
// NameServer 指向一个没人监听的端口：这里不经过 MQ
@SpringBootTest(properties = "rocketmq.name-server=127.0.0.1:19876")
@AutoConfigureMockMvc
class SyncEndpointSwitchTest extends IntegrationTestBase {

    @Resource
    private ApplicationContext applicationContext;
    @Resource
    private MockMvc mockMvc;

    @Test
    void testSyncCompareEndpointIsOffByDefault() {
        // 同步对照接口默认不加载：没有 notify.compare.sync-endpoint-enabled=true 时，这个控制器根本不是 Bean
        assertNull(applicationContext.getBeanProvider(NotifySyncSendController.class).getIfAvailable());
        assertNull(applicationContext.getBeanProvider(SyncSendService.class).getIfAvailable());
    }
}
