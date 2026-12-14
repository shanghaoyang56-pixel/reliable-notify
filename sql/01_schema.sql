-- 可靠异步通知服务 · 建表脚本
--
-- 每张表的唯一索引对应一个「不重复」的保证：
--   notify_template.uk_code          同一个模板编码只有一份
--   notify_request.uk_biz_key        业务方 / 定时任务重复提交，会被数据库直接拒绝
--   send_record.uk_request_receiver  同一条 MQ 消息重复投递，只会有一条发送记录（消费幂等）
--   patent_fee.uk_patent_no          同一个专利号只有一条年费记录
--
-- 每张表归哪个服务、哪个账号能读写，见 03_accounts.sql

-- 这个文件是 UTF-8 编码的，里面有中文（列注释）。镜像自带的 mysql 客户端默认按 latin1 读脚本，
-- 不声明字符集的话，中文会被错误转码后存进库，SHOW CREATE TABLE 里看到的全是乱码
SET NAMES utf8mb4;

CREATE DATABASE IF NOT EXISTS notify DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;

USE notify;

-- 消息模板
CREATE TABLE IF NOT EXISTS notify_template (
    id          BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键',
    code        VARCHAR(64)  NOT NULL COMMENT '模板编码，业务方用它来指定模板',
    channel     VARCHAR(16)  NOT NULL COMMENT '渠道：EMAIL / SMS / IN_APP',
    title       VARCHAR(128) NOT NULL DEFAULT '' COMMENT '标题，支持 ${var} 占位',
    content     TEXT         NOT NULL COMMENT '正文，支持 ${var} 占位',
    dedup_rule  JSON         NULL COMMENT '频次去重配置，例如 {"windowMinutes":60,"maxCount":3}；为空表示不去重',
    status      TINYINT      NOT NULL DEFAULT 0 COMMENT '状态：0 开启，1 停用',
    urgent      TINYINT      NOT NULL DEFAULT 0 COMMENT '是否紧急：0 否，1 是。紧急的通知不受夜间屏蔽影响',
    created_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (id),
    UNIQUE KEY uk_code (code)
) ENGINE = InnoDB COMMENT = '消息模板';

-- 一次业务发送请求
CREATE TABLE IF NOT EXISTS notify_request (
    id            BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键',
    request_id    VARCHAR(32)  NOT NULL COMMENT '请求号，接口返回给业务方，也是全链路追踪的钥匙',
    biz_key       VARCHAR(128) NOT NULL COMMENT '业务键（业务ID + 提醒类型 + 日期 等），由业务方保证唯一',
    template_code VARCHAR(64)  NOT NULL COMMENT '模板编码',
    channel     VARCHAR(16)  NOT NULL COMMENT '渠道，提交时从模板带过来：EMAIL / SMS。消费时即使模板被删，也知道该走哪个渠道',
    receivers     JSON         NOT NULL COMMENT '接收人列表，例如 ["zhangsan@example.com"]',
    params        JSON         NOT NULL COMMENT '模板变量，例如 {"name":"张三","days":30}',
    -- 精确到毫秒：压测时「端到端延迟」= 发送成功日志的时间 − 这条请求落库的时间，精确到秒量不出来
    created_at    DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    updated_at    DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (id),
    UNIQUE KEY uk_request_id (request_id),
    UNIQUE KEY uk_biz_key (biz_key)
) ENGINE = InnoDB COMMENT = '一次业务发送请求';

-- 本地消息表：待投递到 MQ 的消息。和 notify_request 在同一个本地事务里写入
CREATE TABLE IF NOT EXISTS outbox_message (
    id            BIGINT      NOT NULL AUTO_INCREMENT COMMENT '主键',
    request_id    VARCHAR(32) NOT NULL COMMENT '对应的请求号',
    topic         VARCHAR(64) NOT NULL COMMENT '要投递到的 RocketMQ Topic',
    payload       TEXT        NOT NULL COMMENT '消息体（JSON）',
    status        VARCHAR(8)  NOT NULL DEFAULT 'NEW' COMMENT 'NEW 待投递，SENT 已投递',
    retry_count   INT         NOT NULL DEFAULT 0 COMMENT '投递失败次数',
    next_retry_at DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '最早可以投递的时间；失败后退避到更晚的时间',
    created_at    DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at    DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (id),
    -- 转发器按「状态 + 可投递时间」扫描，走这个索引
    KEY idx_status_next_retry (status, next_retry_at)
) ENGINE = InnoDB COMMENT = '本地消息表：待投递 MQ 的消息';

-- 发送服务的本地消息表：过一会儿要重新投递的消息。
-- 渠道限流、夜间屏蔽、人工补偿、SENDING 超时重发都是「改发送记录的状态 + 写一条延迟投递的消息」，两步必须在同一个本地事务里。
-- 这张表归发送服务（它的账号只能读写自己的表，见 03_accounts.sql），所以不能像单体那样往 outbox_message 里写
CREATE TABLE IF NOT EXISTS send_outbox (
    id            BIGINT      NOT NULL AUTO_INCREMENT COMMENT '主键',
    request_id    VARCHAR(32) NOT NULL COMMENT '对应的请求号',
    topic         VARCHAR(64) NOT NULL COMMENT '要投递到的 RocketMQ Topic',
    payload       TEXT        NOT NULL COMMENT '消息体（JSON）。和接入服务最初投递过来的那条内容相同，只是多了只针对某一条发送记录的 recordId',
    status        VARCHAR(8)  NOT NULL DEFAULT 'NEW' COMMENT 'NEW 待投递，SENT 已投递',
    retry_count   INT         NOT NULL DEFAULT 0 COMMENT '投递失败次数',
    next_retry_at DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '最早可以投递的时间；被推迟的消息这个时间在未来',
    created_at    DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at    DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (id),
    -- 发送服务自己的转发器按「状态 + 可投递时间」扫描，走这个索引
    KEY idx_status_next_retry (status, next_retry_at),
    -- 查链路时按请求号找这些消息
    KEY idx_request_id (request_id)
) ENGINE = InnoDB COMMENT = '发送服务的本地消息表：被推迟的、人工补偿的、超时重发的消息';

-- 发送记录：每个接收人、每个渠道一条，记录完整生命周期
CREATE TABLE IF NOT EXISTS send_record (
    id          BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键',
    request_id  VARCHAR(32)  NOT NULL COMMENT '请求号',
    channel     VARCHAR(16)  NOT NULL COMMENT '渠道：EMAIL / SMS / IN_APP',
    receiver    VARCHAR(255) NOT NULL COMMENT '接收人：邮箱 / 手机号 / 用户ID',
    content     TEXT         NULL COMMENT '最终发出的内容',
    status      VARCHAR(16)  NOT NULL DEFAULT 'PENDING' COMMENT 'PENDING / SENDING / SUCCESS / FAILED / DEAD / FILTERED / UNKNOWN',
    fail_reason VARCHAR(512) NOT NULL DEFAULT '' COMMENT '失败原因',
    attempts    INT          NOT NULL DEFAULT 0 COMMENT '实际调用渠道的次数',
    defer_count  INT          NOT NULL DEFAULT 0 COMMENT '被推迟重投的次数：渠道限流、夜间屏蔽。下一次要等多久按它递增',
    created_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (id),
    -- 消费幂等的关键：同一条消息重复投递时，第二次插入会因唯一索引冲突而失败
    UNIQUE KEY uk_request_receiver (request_id, receiver, channel),
    -- 追查「卡在 SENDING」这类记录时按状态查
    KEY idx_status_updated (status, updated_at)
) ENGINE = InnoDB COMMENT = '发送记录，每个接收人每个渠道一条';

-- 发送记录的状态变更日志：只追加不修改，用来回答「这条通知什么时候、因为什么失败了」
CREATE TABLE IF NOT EXISTS send_record_log (
    id          BIGINT        NOT NULL AUTO_INCREMENT COMMENT '主键',
    record_id   BIGINT        NOT NULL COMMENT 'send_record.id',
    request_id  VARCHAR(32)   NOT NULL COMMENT '请求号（冗余一份，方便按请求查整条链路）',
    from_status VARCHAR(16)   NOT NULL DEFAULT '' COMMENT '变更前状态；记录第一次插入时为空',
    to_status   VARCHAR(16)   NOT NULL COMMENT '变更后状态',
    detail      VARCHAR(1024) NOT NULL DEFAULT '' COMMENT '说明：失败原因、第几次重试、由谁触发',
    -- 精确到毫秒：每条记录「发送成功」那一行的时间，是计算端到端延迟的终点
    created_at  DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '发生时间',
    PRIMARY KEY (id),
    KEY idx_record_id (record_id),
    KEY idx_request_id (request_id),
    -- 清理任务按「发生时间」找过期的日志，走这个索引。没有它的话，每一批都要从头扫一遍主键才能找到够一批的过期数据
    KEY idx_created_at (created_at)
) ENGINE = InnoDB COMMENT = '发送记录的状态变更日志，只追加不修改';

-- 专利年费记录：演示用的业务数据。
-- 真实项目里这张表属于业务系统（专利平台），不属于通知服务：业务系统自己扫描到期数据，再调 POST /notify/send。
-- 这里放在同一个库里，是为了演示「定时任务 + 分布式锁 + 业务键唯一索引」这一组保证
CREATE TABLE IF NOT EXISTS patent_fee (
    id           BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键',
    patent_no    VARCHAR(64)  NOT NULL COMMENT '专利号',
    patent_name  VARCHAR(255) NOT NULL COMMENT '专利名称',
    owner_name   VARCHAR(64)  NOT NULL COMMENT '负责人姓名',
    owner_email  VARCHAR(128) NOT NULL DEFAULT '' COMMENT '负责人邮箱。为空表示这条记录不发邮件提醒',
    owner_phone  VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '负责人手机号。为空表示这条记录不发短信提醒',
    due_date     DATE         NOT NULL COMMENT '年费到期日',
    paid         TINYINT      NOT NULL DEFAULT 0 COMMENT '是否已缴费：0 未缴，1 已缴。已缴费的不再提醒',
    created_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (id),
    UNIQUE KEY uk_patent_no (patent_no),
    -- 扫描任务按「未缴费 + 到期日在一个范围内」找记录，走这个索引。InnoDB 的二级索引末尾自带主键，所以游标分页也用得上
    KEY idx_paid_due_date (paid, due_date)
) ENGINE = InnoDB COMMENT = '专利年费记录（演示用的业务数据）';

CREATE TABLE IF NOT EXISTS sms_receipt (
    request_id VARCHAR(64) NOT NULL,
    record_id BIGINT NOT NULL,
    accepted_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (request_id, record_id)
) ENGINE=InnoDB COMMENT='模拟短信供应商受理回执，唯一键即幂等键';
