package com.reliable.notify.sender.controller;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.sender.service.record.SendRecordTransitionService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;

@RestController
@ConditionalOnProperty(name = "notify.review.enabled", havingValue = "true")
@RequestMapping("/admin/records")
public class DeliveryReviewController {
    private final SendRecordTransitionService transitions;

    public DeliveryReviewController(SendRecordTransitionService transitions) {
        this.transitions = transitions;
    }

    @PostMapping("/{id}/resolve")
    public CommonResult<Boolean> resolve(@PathVariable long id, @RequestParam int attempt,
                                         @RequestParam boolean accepted, @RequestBody String evidence) {
        transitions.resolveUnknown(id, attempt, accepted, evidence);
        return CommonResult.success(true);
    }
}
