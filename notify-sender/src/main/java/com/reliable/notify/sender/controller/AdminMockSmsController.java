package com.reliable.notify.sender.controller;

import com.reliable.notify.sender.channel.MockSmsChannelHandler;
import com.reliable.notify.sender.channel.MockSmsProperties;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.vo.MockSmsConfigVO;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

import static com.reliable.notify.common.CommonResult.success;

/**
 * mock 短信渠道的运行时配置。不用重启应用就能调整失败率，方便演示「失败 → 重试 → 死信 → 补偿」
 */
@Tag(name = "管理：mock 短信渠道")
@RestController
@RequestMapping("/admin/mock-sms")
@Slf4j
public class AdminMockSmsController {

    @Resource
    private MockSmsProperties properties;
    @Resource
    private MockSmsChannelHandler handler;

    @GetMapping("/config")
    @Operation(summary = "查看 mock 短信渠道的配置")
    public CommonResult<MockSmsConfigVO> getConfig() {
        return success(currentConfig());
    }

    @PutMapping("/config")
    @Operation(summary = "修改 mock 短信渠道的配置", description = "立即生效，不用重启应用")
    public CommonResult<MockSmsConfigVO> updateConfig(@Valid @RequestBody MockSmsConfigVO reqVO) {
        properties.setDelayMs(reqVO.getDelayMs());
        properties.setFailRate(reqVO.getFailRate());
        properties.setFailKind(reqVO.getFailKind());
        log.info("[updateConfig][mock 短信配置已修改：{}]", reqVO);
        return success(currentConfig());
    }

    @GetMapping("/sent-counts")
    @Operation(summary = "查看每个接收人实际收到了几条短信",
            description = "发送成功的次数，只记在内存里，重启清零。测试和压测用它来对账「没有一条记录被发送超过一次」")
    public CommonResult<Map<String, Integer>> sentCounts() {
        return success(handler.sentCounts());
    }

    @DeleteMapping("/sent-counts")
    @Operation(summary = "清空发送计数", description = "每组测试或压测开始之前调用")
    public CommonResult<Boolean> resetSentCounts() {
        handler.resetSentCounts();
        return success(true);
    }

    private MockSmsConfigVO currentConfig() {
        MockSmsConfigVO config = new MockSmsConfigVO();
        config.setDelayMs(properties.getDelayMs());
        config.setFailRate(properties.getFailRate());
        config.setFailKind(properties.getFailKind());
        return config;
    }
}
