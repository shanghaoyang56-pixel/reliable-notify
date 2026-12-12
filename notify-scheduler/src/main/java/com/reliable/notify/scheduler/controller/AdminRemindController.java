package com.reliable.notify.scheduler.controller;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.vo.PatentFeeCreateReqVO;
import com.reliable.notify.common.vo.RemindScanResult;
import com.reliable.notify.scheduler.service.remind.RemindService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import static com.reliable.notify.common.CommonResult.success;
import com.reliable.notify.scheduler.controller.AdminRemindController;

/**
 * 定时提醒的手动入口。平时任务每天自动跑一次，这里的接口是为了不用等到点就能演示和验证
 */
@Tag(name = "管理：定时提醒")
@RestController
@RequestMapping("/admin/remind")
public class AdminRemindController {

    @Resource
    private RemindService remindService;

    @PostMapping("/items")
    @Operation(summary = "新增一条专利年费记录",
            description = "这是演示用的业务数据。真实项目里它属于业务系统（专利平台），不属于通知服务")
    public CommonResult<Long> addItem(@Valid @RequestBody PatentFeeCreateReqVO reqVO) {
        return success(remindService.addPatentFee(reqVO));
    }

    @PostMapping("/scan")
    @Operation(summary = "立即扫描一次到期提醒",
            description = "给每条到了提醒节点的年费记录生成通知请求，之后的投递、发送和手工提交通知完全一样。"
                    + "启动两个实例后同时调用这个接口：同一时刻只会有一个实例在扫描（skipped = true 的是另一个）；"
                    + "就算两个实例都在扫，同一天同一条提醒也只会生成一次（多出来的那次算在 duplicated 里）")
    public CommonResult<RemindScanResult> scan() {
        return success(remindService.scan());
    }
}
