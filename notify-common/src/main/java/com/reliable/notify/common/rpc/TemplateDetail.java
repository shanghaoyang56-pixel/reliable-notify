package com.reliable.notify.common.rpc;

import com.reliable.notify.common.mq.OutboxPayload;

/**
 * 一份模板的完整内容，是接入服务提供给别的服务的。
 * 发送服务的同步对照接口要用它渲染出要发的内容（它自己读不到模板表）
 *
 * @param urgent     是否紧急：紧急的通知不受夜间屏蔽影响
 * @param dedupRule  频次去重配置（JSON），为空表示不去重
 */
public record TemplateDetail(String code, String channel, String title, String content, Boolean urgent, String dedupRule) {

    /**
     * 转成放进消息体里的模板快照
     */
    public OutboxPayload.Template toSnapshot() {
        return new OutboxPayload.Template(title, content, urgent, dedupRule);
    }
}
