package com.reliable.notify.sender.channel;

/**
 * 交给渠道处理器的一条待发消息。内容已经渲染好，处理器只管把它发出去
 *
 * @param recordId 对应的 send_record.id
 */
public record SendMessage(Long recordId, String requestId, String receiver, String title, String content) {
}
