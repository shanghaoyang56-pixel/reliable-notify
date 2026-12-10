package com.reliable.notify.controller;

import com.reliable.notify.channel.MockSmsProperties;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.controller.vo.MockSmsConfigVO;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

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

    private MockSmsConfigVO currentConfig() {
        MockSmsConfigVO config = new MockSmsConfigVO();
        config.setDelayMs(properties.getDelayMs());
        config.setFailRate(properties.getFailRate());
        config.setFailKind(properties.getFailKind());
        return config;
    }
}
