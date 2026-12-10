-- 可靠异步通知服务 · 初始模板数据
--
-- 场景借自专利平台的年费到期提醒：专利即将到期时，提前通知负责人缴费。
-- 可以重复执行：已存在的模板会被更新成最新的内容

USE notify;

INSERT INTO notify_template (code, channel, title, content, dedup_rule) VALUES
    ('PATENT_FEE_DUE_EMAIL', 'EMAIL', '【年费到期提醒】您的专利 ${patentName} 将于 ${dueDate} 到期',
     '您好 ${name}：\n\n您名下的专利「${patentName}」年费将于 ${dueDate} 到期，请及时缴费，以免影响专利权有效。\n\n—— 专利平台（这是一封测试邮件）',
     NULL),
    ('PATENT_FEE_DUE_SMS', 'SMS', '',
     '【专利平台】您好，您名下的专利${patentName}年费将于${dueDate}到期，请及时缴费。',
     -- 短信有成本：同一个人、同一个模板，24 小时内最多发 3 条
     '{"windowMinutes": 1440, "maxCount": 3}')
    AS new
    ON DUPLICATE KEY UPDATE
        channel = new.channel,
        title = new.title,
        content = new.content,
        dedup_rule = new.dedup_rule;
