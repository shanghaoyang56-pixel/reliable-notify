-- 可靠异步通知服务 · 各个服务的数据库账号
--
-- 三个业务服务各用一个账号连 MySQL，每个账号只对自己名下的表有权限：
--
--   账号              服务        表                                 权限
--   notify_api        接入服务    notify_request                     查、写
--                                outbox_message                     查、写、改、删（清理任务要删过期的）
--                                notify_template                    只读
--   notify_sender     发送服务    send_record                        查、写、改
--                                send_record_log                    查、写、删（清理任务要删过期的）
--                                send_outbox                        查、写、改、删
--   notify_scheduler  定时服务    patent_fee                         查、写
--
-- 「不准读写别人的表」是数据库强制执行的，不只是约定：哪个服务的代码里残留了跨表的访问，用它自己的账号一执行就会被拒绝
-- （有对应的测试：DataOwnershipTest，以及每个服务模块里的一个 DataSourceOwnershipTest）。
-- 所以服务之间要对方的数据，只能调对方的接口，不能直接查表。
--
-- 密码是本地开发用的默认值（和账号名相同），各服务的 application.yml 里配的是同一个值。
-- 这些账号和密码只给本机 Docker 里的数据库用；对外部署时改掉密码，或者改成从环境变量读。
--
-- 可以重复执行：账号已存在时不重建，权限原样再授一遍。
-- 注意：初始化脚本只在数据卷是空的时候执行一次。在这个文件加进来之前初始化过的库里没有这些账号，
-- 要么重建（docker compose down -v 再 up），要么用 root 手工执行一遍这个文件

USE notify;

-- 这个文件是 UTF-8 编码的，里面有中文注释，理由同 01_schema.sql
SET NAMES utf8mb4;

-- 接入服务：提交通知时写 notify_request 和 outbox_message，转发器改 outbox 的状态，清理任务删过期的 outbox 消息
CREATE USER IF NOT EXISTS 'notify_api'@'%' IDENTIFIED BY 'notify_api';
GRANT SELECT, INSERT ON notify.notify_request TO 'notify_api'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON notify.outbox_message TO 'notify_api'@'%';
GRANT SELECT ON notify.notify_template TO 'notify_api'@'%';

-- 发送服务：消费时写发送记录和状态变更日志，被推迟、人工补偿、超时重发时写 send_outbox，清理任务删过期的日志和 send_outbox 消息。
-- send_record 不删，所以不给 DELETE
CREATE USER IF NOT EXISTS 'notify_sender'@'%' IDENTIFIED BY 'notify_sender';
GRANT SELECT, INSERT, UPDATE ON notify.send_record TO 'notify_sender'@'%';
GRANT SELECT, INSERT, DELETE ON notify.send_record_log TO 'notify_sender'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON notify.send_outbox TO 'notify_sender'@'%';

-- 定时服务：提醒任务查 patent_fee，演示用的「新增年费记录」接口往里写
CREATE USER IF NOT EXISTS 'notify_scheduler'@'%' IDENTIFIED BY 'notify_scheduler';
GRANT SELECT, INSERT ON notify.patent_fee TO 'notify_scheduler'@'%';
GRANT SELECT, INSERT ON notify.sms_receipt TO 'notify_sender'@'%';
