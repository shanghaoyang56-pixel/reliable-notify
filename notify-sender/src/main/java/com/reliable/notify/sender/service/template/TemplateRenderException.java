package com.reliable.notify.sender.service.template;

import com.reliable.notify.sender.channel.ChannelSendException;

/**
 * 模板渲染失败，例如变量缺失。改好模板或参数之前重试多少次都一样，所以是不可重试错误
 */
public class TemplateRenderException extends ChannelSendException {

    public TemplateRenderException(String message) {
        super(false, message);
    }
}
