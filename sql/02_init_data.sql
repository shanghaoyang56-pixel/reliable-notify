-- 可靠异步通知服务 · 初始模板数据
--
-- 场景借自专利平台的年费到期提醒：专利即将到期时，提前通知负责人缴费。
-- 可以重复执行：已存在的模板会被更新成最新的内容

USE notify;

-- 这个文件是 UTF-8 编码的，模板的标题和正文都是中文。镜像自带的 mysql 客户端默认按 latin1 读脚本，
-- 不声明字符集的话，中文会被错误转码后存进库：邮件的标题和正文发出去全是乱码
SET NAMES utf8mb4;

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

-- 演示用的专利年费记录。到期日按「初始化当天」算，所以什么时候初始化都能直接演示：
-- 调一次 POST /admin/remind/scan，下面四条里到了提醒节点的会各生成一条通知请求
-- （提前 1 天、7 天、30 天的各一条；还有一条只剩 3 天，走的是「最近一个已过的节点」，也就是提前 7 天那一次）
-- 可以重复执行：已经存在的专利号不会再插一遍
INSERT INTO patent_fee (patent_no, patent_name, owner_name, owner_email, owner_phone, due_date)
SELECT seed.patent_no, seed.patent_name, seed.owner_name, seed.owner_email, seed.owner_phone, seed.due_date
FROM (
    SELECT 'ZL2024-A-001' AS patent_no, '某种电池及其制备方法' AS patent_name, '张三' AS owner_name,
           'zhangsan@example.com' AS owner_email, '13800000001' AS owner_phone,
           DATE_ADD(CURDATE(), INTERVAL 1 DAY) AS due_date
    UNION ALL
    SELECT 'ZL2024-B-002', '一种基于深度学习的图像识别装置', '李四',
           'lisi@example.com', '13800000002', DATE_ADD(CURDATE(), INTERVAL 7 DAY)
    UNION ALL
    SELECT 'ZL2024-C-003', '一种物联网网关及通信系统', '王五',
           'wangwu@example.com', '', DATE_ADD(CURDATE(), INTERVAL 30 DAY)
    UNION ALL
    SELECT 'ZL2024-D-004', '一种自清洁涂层材料', '赵六',
           '', '13800000004', DATE_ADD(CURDATE(), INTERVAL 3 DAY)
) AS seed
WHERE NOT EXISTS (SELECT 1 FROM patent_fee WHERE patent_no = seed.patent_no);
