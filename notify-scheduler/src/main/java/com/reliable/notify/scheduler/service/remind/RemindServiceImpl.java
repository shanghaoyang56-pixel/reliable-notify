package com.reliable.notify.scheduler.service.remind;

import com.reliable.notify.common.Channel;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.common.vo.PatentFeeCreateReqVO;
import com.reliable.notify.common.rpc.TemplateInfo;
import com.reliable.notify.scheduler.dal.dataobject.PatentFeeDO;
import com.reliable.notify.scheduler.dal.mysql.PatentFeeMapper;
import com.reliable.notify.scheduler.service.internal.NotifyApiGateway;
import com.reliable.notify.scheduler.service.internal.UpstreamCircuitOpenException;
import com.reliable.notify.scheduler.service.internal.UpstreamUnavailableException;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import com.reliable.notify.common.vo.RemindScanResult;

/**
 * 到期提醒：定时扫描 patent_fee 表，给到了提醒节点的年费记录生成通知请求。
 *
 * 两道防重复，缺一不可：
 * 1. Redisson 分布式锁：同一时刻只有一个实例在扫描，不让多个实例重复劳动。
 *    但锁不是绝对可靠的（实例长时间 GC 停顿、网络分区时它可能过期），所以还有第二道
 * 2. biz_key 唯一索引：请求的 biz_key 是「年费记录ID:提醒节点:到期日」，同一个提醒节点不管任务跑多少次，
 *    notify_request 里都只会有一行。这是数据库层面的保证，也是最后一道防线
 *
 * 定时服务不直接写通知相关的表（它的数据库账号只有 patent_fee 的权限）：每条提醒都是调用接入服务的发送接口，
 * 和业务方手工提交走的是同一个入口，「写 notify_request + 写 outbox」这个本地事务在接入服务里完成。
 * 所以这里没有跨服务的事务：一条提醒提交成功就是两步都成了，没提交成功就是两步都没发生，
 * 留到下一轮扫描再补（见下面找提醒节点的逻辑），不需要分布式事务
 *
 * 调用接入服务有超时，也有熔断（见 NotifyApiGateway）：接入服务卡住或者挂了，最坏情况是等满几次超时，
 * 然后这一轮提前结束（结果里 circuitOpen = true），定时线程不会一直被占着。没提交成功的提醒留到下一轮
 */
@Slf4j
@Service
public class RemindServiceImpl implements RemindService {

    /**
     * 扫描任务的分布式锁。所有实例用的是同一把锁
     */
    private static final String LOCK_KEY = "notify:remind:scan";

    @Resource
    private PatentFeeMapper patentFeeMapper;
    @Resource
    private NotifyApiGateway notifyApi;
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private RemindProperties properties;
    @Resource
    private Clock clock;

    // ====================================
    // 扫描
    // ====================================

    @Override
    public RemindScanResult scan() {
        LocalDate today = LocalDate.now(clock);

        // 1. 抢分布式锁。锁在别的实例手里时这一轮直接跳过：提醒按天算，晚一轮再扫没有影响
        RLock lock = redissonClient.getLock(LOCK_KEY);
        LockOutcome lockOutcome = tryLock(lock);
        if (lockOutcome == LockOutcome.HELD_BY_OTHER) {
            log.info("[scan][别的实例正在扫描，本轮跳过]");
            return new RemindScanResult(today, false, true, 0, 0, 0, 0, false);
        }
        try {
            return doScan(today, lockOutcome == LockOutcome.ACQUIRED);
        } catch (UpstreamUnavailableException | UpstreamCircuitOpenException ex) {
            // 取模板这一步就没过，这一轮什么都没做。回答 503（依赖的服务暂时不可用）而不是 500：问题不在定时服务自己身上
            log.warn("[scan][接入服务不可用，这一轮提醒扫描没有做，留到下一轮。原因: {}]", ex.getMessage());
            throw new ServiceException(ErrorCode.UPSTREAM_UNAVAILABLE, ex.getMessage() + "。这一轮提醒扫描没有做，留到下一轮");
        } finally {
            if (lockOutcome == LockOutcome.ACQUIRED) {
                unlock(lock);
            }
        }
    }

    /**
     * 不经过分布式锁直接扫描，按 today 判断「还有几天到期」。
     * scan() 拿到锁之后调用它；测试里用它模拟「锁失效了，两个实例同时在扫」
     */
    public RemindScanResult scanWithoutLock(LocalDate today) {
        return doScan(today, false);
    }

    private RemindScanResult doScan(LocalDate today, boolean lockAcquired) {
        int scanned = 0;
        int created = 0;
        int duplicated = 0;
        int failed = 0;
        boolean circuitOpen = false;

        // 2. 扫描范围：今天 到 「今天 + 最远的那个提醒节点」。再往后的还不到提醒的时候
        List<Integer> aheadDays = properties.sortedAheadDays();
        List<TemplateInfo> templates = loadTemplates();
        LocalDate windowEnd = today.plusDays(aheadDays.get(aheadDays.size() - 1));

        // 3. 按主键游标分批扫描
        long lastId = 0;
        scan:
        while (true) {
            List<PatentFeeDO> batch = patentFeeMapper.selectUnpaidDueBetween(
                    today, windowEnd, lastId, properties.getBatchSize());
            if (batch.isEmpty()) {
                break;
            }
            for (PatentFeeDO fee : batch) {
                lastId = fee.getId();
                scanned++;

                // 4. 找提醒节点：离今天最近的、已经到点的那个。
                //    平时一天只会匹配到一个节点；如果前几天任务没跑成，这里匹配到的还是那个错过的节点，等于把它补发出来
                long daysLeft = ChronoUnit.DAYS.between(today, fee.getDueDate());
                int ahead = nearestAhead(daysLeft, aheadDays);

                // 5. 每个模板生成一条请求。邮件模板发给负责人邮箱，短信模板发给负责人手机号
                for (TemplateInfo template : templates) {
                    String receiver = receiverOf(template, fee);
                    if (receiver == null) {
                        continue;
                    }
                    NotifySendReqVO reqVO = new NotifySendReqVO();
                    reqVO.setBizKey(bizKey(fee.getId(), ahead, template.code(), fee.getDueDate()));
                    reqVO.setTemplateCode(template.code());
                    reqVO.setReceivers(List.of(receiver));
                    reqVO.setParams(params(fee));
                    try {
                        // 6. 走的是和 POST /notify/send 完全相同的接口：接入服务在同一个本地事务里写 notify_request 和 outbox
                        notifyApi.send(reqVO);
                        created++;
                    } catch (UpstreamCircuitOpenException ex) {
                        // 熔断器打开了：刚才连续几次调用接入服务都失败，后面的发出去也只是干等超时。这一轮到这里为止，
                        // 定时线程赶紧腾出来。没提交成功的留到下一轮（见类上的说明），所以不算发送失败
                        circuitOpen = true;
                        break scan;
                    } catch (ServiceException ex) {
                        if (ex.getCode() == ErrorCode.BIZ_KEY_DUPLICATE.getCode()) {
                            // 这个节点已经提醒过了：任务跑过一次，或者另一个实例抢先生成。接入服务那边的唯一索引兜住了，属于正常情况
                            duplicated++;
                        } else {
                            failed++;
                            log.error("[doScan][生成提醒失败。patentFeeId: {}，模板: {}。原因: {}]",
                                    fee.getId(), template.code(), ex.getMessage());
                        }
                    } catch (RuntimeException ex) {
                        // 接入服务连不上、超时，或者没有给出正常的回答。这一条这一轮没有提交成功：
                        // 库里不会有它的 notify_request，下一轮扫描到这条年费记录时还会再生成，不会漏。
                        // 连续失败到一定次数，下一次调用会在上面那个 catch 里被熔断器挡住，这一轮就此结束
                        failed++;
                        log.error("[doScan][调用接入服务失败，这条提醒留到下一轮再生成。patentFeeId: {}，模板: {}。原因: {}]",
                                fee.getId(), template.code(), ex.toString());
                    }
                }
            }
        }
        if (circuitOpen) {
            log.warn("[doScan][接入服务的熔断器打开了，这一轮提前结束。日期: {}，已扫描 {} 条，新生成 {} 条，已提醒过 {} 条，失败 {} 条。"
                            + "后面的年费记录这一轮没有处理，留到下一轮]",
                    today, scanned, created, duplicated, failed);
        } else {
            log.info("[doScan][提醒扫描完成。日期: {}，扫描 {} 条，新生成 {} 条，已提醒过 {} 条，失败 {} 条]",
                    today, scanned, created, duplicated, failed);
        }
        return new RemindScanResult(today, lockAcquired, false, scanned, created, duplicated, failed, circuitOpen);
    }

    /**
     * 提醒节点从小到大排，取第一个「不早于剩余天数」的。
     * 例如节点是 1、7、30：还剩 30 天时取 30，还剩 12 天时取 30（到 30 天那个节点时已经提醒过，会被唯一索引挡住），
     * 还剩 7 天时取 7，还剩 0 天时取 1
     */
    private static int nearestAhead(long daysLeft, List<Integer> aheadDays) {
        for (int ahead : aheadDays) {
            if (daysLeft <= ahead) {
                return ahead;
            }
        }
        // 理论上走不到：扫描范围已经限定在「今天」到「最远的节点」之间
        throw new IllegalStateException("剩余天数超出了提醒节点的范围：" + daysLeft);
    }

    /**
     * 业务键 = 业务ID + 提醒类型 + 日期：年费记录的 ID、提前几天的那个节点、用哪个模板、到期日。
     *
     * 模板编码必须放进来：同一条年费的同一个节点，邮件和短信是两个独立的请求，其余部分完全一样，
     * 不带模板编码的话第二个请求会被唯一索引当成「重复」挡掉，负责人就只能收到其中一种通知
     */
    private static String bizKey(Long patentFeeId, int ahead, String templateCode, LocalDate dueDate) {
        return "patent-fee:" + patentFeeId + ":ahead-" + ahead + ":" + templateCode + ":" + dueDate;
    }

    private static Map<String, Object> params(PatentFeeDO fee) {
        return Map.of(
                "name", fee.getOwnerName(),
                "patentName", fee.getPatentName(),
                "dueDate", fee.getDueDate().toString());
    }

    /**
     * @return 这个模板对应的接收人；年费记录上没有留这一项时返回 null，也就是这个模板不提醒
     */
    private static String receiverOf(TemplateInfo template, PatentFeeDO fee) {
        Channel channel;
        try {
            channel = Channel.valueOf(template.channel());
        } catch (IllegalArgumentException ex) {
            // 配了本项目没有实现的渠道（例如站内信）
            log.warn("[receiverOf][提醒模板 {} 对应的渠道 {} 没有实现，跳过]", template.code(), template.channel());
            return null;
        }
        String receiver = switch (channel) {
            case EMAIL -> fee.getOwnerEmail();
            case SMS -> fee.getOwnerPhone();
        };
        return receiver != null && !receiver.isBlank() ? receiver : null;
    }

    /**
     * 按配置里的顺序取出提醒模板的编码和渠道。配置了但不存在的模板记一条告警后跳过。
     * 模板表归接入服务，所以是向它要的；取不到（接入服务不可用）时异常往上抛，这一轮扫描就不做了，
     * 留到下一轮
     */
    private List<TemplateInfo> loadTemplates() {
        List<TemplateInfo> templates = new ArrayList<>();
        for (TemplateInfo template : notifyApi.templates(properties.getTemplates())) {
            if (!properties.getTemplates().contains(template.code())) {
                continue;
            }
            templates.add(template);
        }
        for (String code : properties.getTemplates()) {
            if (templates.stream().noneMatch(template -> template.code().equals(code))) {
                log.warn("[loadTemplates][配置的提醒模板不存在，跳过：{}]", code);
            }
        }
        return templates;
    }

    // ====================================
    // 分布式锁
    // ====================================

    /**
     * 抢锁的三种结果
     */
    private enum LockOutcome {

        /**
         * 抢到了，扫描结束后要释放
         */
        ACQUIRED,

        /**
         * 锁在别的实例手里，这一轮不扫
         */
        HELD_BY_OTHER,

        /**
         * Redis 不可用，没法加锁。照常扫，重复的请求由 biz_key 唯一索引挡住。
         * 不这么做的后果更糟：Redis 一直不恢复，提醒就一直发不出去，过了到期日就永远漏掉了
         */
        REDIS_UNAVAILABLE
    }

    private LockOutcome tryLock(RLock lock) {
        try {
            // 等待时间传 0：抢不到立刻返回，不排队。不传持有时间：由 Redisson 的看门狗自动续期，扫得再久锁也不会中途过期；
            // 进程挂掉之后看门狗也跟着没了，锁会在超时后自动释放，不会把别的实例永远挡在外面
            return lock.tryLock(0, TimeUnit.SECONDS) ? LockOutcome.ACQUIRED : LockOutcome.HELD_BY_OTHER;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("抢锁时被中断", ex);
        } catch (RedisException ex) {
            log.warn("[tryLock][Redis 不可用，这一轮不加锁扫描。原因: {}]", ex.toString());
            return LockOutcome.REDIS_UNAVAILABLE;
        }
    }

    private void unlock(RLock lock) {
        try {
            // 只有还持有这把锁时才释放。Redis 中途重启过的话锁已经不在了，它会自己过期
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        } catch (RedisException ex) {
            log.warn("[unlock][释放锁失败，它会在超时后自动过期。原因: {}]", ex.toString());
        }
    }

    // ====================================
    // 演示数据
    // ====================================

    @Override
    public Long addPatentFee(PatentFeeCreateReqVO reqVO) {
        // 1. 邮箱和手机号至少要有一个，否则这条记录永远收不到提醒
        if (isBlank(reqVO.getOwnerEmail()) && isBlank(reqVO.getOwnerPhone())) {
            throw new ServiceException(ErrorCode.BAD_REQUEST, "ownerEmail 和 ownerPhone 至少填一个，否则这条记录收不到提醒");
        }

        // 2. 落库。新记录默认未缴费
        PatentFeeDO fee = new PatentFeeDO();
        fee.setPatentNo(reqVO.getPatentNo().trim());
        fee.setPatentName(reqVO.getPatentName().trim());
        fee.setOwnerName(reqVO.getOwnerName().trim());
        fee.setOwnerEmail(blankToEmpty(reqVO.getOwnerEmail()));
        fee.setOwnerPhone(blankToEmpty(reqVO.getOwnerPhone()));
        fee.setDueDate(reqVO.getDueDate());
        fee.setPaid(0);
        try {
            patentFeeMapper.insert(fee);
        } catch (DuplicateKeyException ex) {
            // patent_no 上有唯一索引
            throw new ServiceException(ErrorCode.PATENT_NO_DUPLICATE);
        }
        log.info("[addPatentFee][新增年费记录。id: {}，专利号: {}，到期日: {}]", fee.getId(), fee.getPatentNo(), fee.getDueDate());
        return fee.getId();
    }

    private static boolean isBlank(String text) {
        return text == null || text.isBlank();
    }

    private static String blankToEmpty(String text) {
        return isBlank(text) ? "" : text.trim();
    }
}
