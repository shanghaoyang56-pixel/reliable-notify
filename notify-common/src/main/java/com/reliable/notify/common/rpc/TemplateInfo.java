package com.reliable.notify.common.rpc;

/**
 * 一份模板的标识和它走的渠道，不含内容。
 *
 * 定时服务生成提醒时要知道「这个模板发邮件还是发短信」，才能决定收件人取负责人的邮箱还是手机号。
 * 模板表归接入服务，所以这是接入服务提供给它的，见接入服务的内部接口
 *
 * @param channel 渠道：EMAIL / SMS / IN_APP
 */
public record TemplateInfo(String code, String channel) {
}
