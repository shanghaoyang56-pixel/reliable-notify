package com.reliable.notify.sender.controller;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.vo.QuietHoursConfigVO;
import com.reliable.notify.sender.service.quiet.QuietHoursProperties;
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
 * 夜间屏蔽的运行时配置。想马上看到消息发出去时，不用重启应用就能把夜间屏蔽关掉
 */
@Tag(name = "管理：夜间屏蔽")
@RestController
@RequestMapping("/admin/quiet-hours")
@Slf4j
public class AdminQuietHoursController {

    @Resource
    private QuietHoursProperties properties;

    @GetMapping("/config")
    @Operation(summary = "查看夜间屏蔽的配置")
    public CommonResult<QuietHoursConfigVO> getConfig() {
        return success(currentConfig());
    }

    @PutMapping("/config")
    @Operation(summary = "修改夜间屏蔽的配置",
            description = "立即生效，不用重启应用。只影响修改之后处理到的消息：已经被推迟的消息仍然等到原来的时间再发")
    public CommonResult<QuietHoursConfigVO> updateConfig(@Valid @RequestBody QuietHoursConfigVO reqVO) {
        // 开始和结束相同等于一个空时段，多半是配置写错了
        if (reqVO.getStart().equals(reqVO.getEnd())) {
            throw new ServiceException(ErrorCode.BAD_REQUEST, "屏蔽时段的开始时间和结束时间不能相同");
        }
        properties.setEnabled(reqVO.getEnabled());
        properties.setStart(reqVO.getStart());
        properties.setEnd(reqVO.getEnd());
        log.info("[updateConfig][夜间屏蔽配置已修改：{}]", reqVO);
        return success(currentConfig());
    }

    private QuietHoursConfigVO currentConfig() {
        QuietHoursConfigVO config = new QuietHoursConfigVO();
        config.setEnabled(properties.isEnabled());
        config.setStart(properties.getStart());
        config.setEnd(properties.getEnd());
        return config;
    }
}
