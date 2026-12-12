package com.reliable.notify.sender.controller;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.vo.QuietHoursConfigVO;
import com.reliable.notify.sender.service.quiet.QuietHoursProperties;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import static com.reliable.notify.common.CommonResult.success;

/**
 * 夜间屏蔽的配置查询。
 *
 * 配置本身由 Nacos 配置中心下发（notify-sender.yaml 的 notify.quiet-hours 一节），在控制台里改了不用重启，
 * 所有实例自动生效，所以这里只有查询，没有修改接口。
 * 只影响修改之后处理到的消息：已经被推迟的消息仍然等到原来的时间再发
 */
@Tag(name = "管理：夜间屏蔽")
@RestController
@RequestMapping("/admin/quiet-hours")
public class AdminQuietHoursController {

    @Resource
    private QuietHoursProperties properties;

    @GetMapping("/config")
    @Operation(summary = "查看夜间屏蔽当前生效的配置",
            description = "配置在 Nacos 里改（notify-sender.yaml 的 notify.quiet-hours），这个接口返回的是这个实例当前生效的值")
    public CommonResult<QuietHoursConfigVO> getConfig() {
        QuietHoursConfigVO config = new QuietHoursConfigVO();
        config.setEnabled(properties.isEnabled());
        config.setStart(properties.getStart());
        config.setEnd(properties.getEnd());
        return success(config);
    }
}
