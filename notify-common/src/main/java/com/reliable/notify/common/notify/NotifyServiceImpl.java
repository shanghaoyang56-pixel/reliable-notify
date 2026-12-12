package com.reliable.notify.common.notify;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.common.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.common.dal.dataobject.NotifyTemplateDO;
import com.reliable.notify.common.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.common.dal.mysql.NotifyTemplateMapper;
import com.reliable.notify.common.fault.FaultInjector;
import com.reliable.notify.common.fault.FaultPoint;
import com.reliable.notify.common.outbox.OutboxWriter;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Collections;
import java.util.UUID;

@Service
@Slf4j
public class NotifyServiceImpl implements NotifyService {

    @Resource
    private NotifyTemplateMapper notifyTemplateMapper;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;
    @Resource
    private OutboxWriter outboxWriter;
    @Resource
    private ObjectMapper objectMapper;
    @Resource
    private FaultInjector faultInjector;

    @Override
    @Transactional(rollbackFor = Exception.class)
    public String send(NotifySendReqVO reqVO) {
        // 1. 校验模板存在。模板决定走哪个渠道，所以要把渠道带回请求里
        NotifyTemplateDO template = validateTemplateExists(reqVO.getTemplateCode());

        // 2. 写 notify_request
        String requestId = UUID.randomUUID().toString().replace("-", "");
        NotifyRequestDO request = new NotifyRequestDO();
        request.setRequestId(requestId);
        request.setBizKey(reqVO.getBizKey());
        request.setTemplateCode(reqVO.getTemplateCode());
        request.setChannel(template.getChannel());
        request.setReceivers(toJson(reqVO.getReceivers()));
        request.setParams(toJson(reqVO.getParams() != null ? reqVO.getParams() : Collections.emptyMap()));
        try {
            notifyRequestMapper.insert(request);
        } catch (DuplicateKeyException ex) {
            // biz_key 上有唯一索引：业务方或定时任务重复提交了同一个 bizKey
            throw new ServiceException(ErrorCode.BIZ_KEY_DUPLICATE);
        }

        // 3. 写 outbox_message。和上一步在同一个本地事务里：任何一步失败，两张表一起回滚
        outboxWriter.insert(requestId, reqVO.getBizKey(), null);

        // 4. 故障注入点：事务提交之后让进程退出。现在只是登记，等事务真正提交了才会被调用。
        //    用来验证「写完库、转发器还没来得及投递，进程就被杀了」时消息不丢。
        //    不在事务里时（例如单元测试直接调用这个方法）没有可以登记的地方，跳过
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    faultInjector.check(FaultPoint.AFTER_TX_COMMIT);
                }
            });
        }

        // 5. 故障注入点：测试时在这里抛异常，验证两张表一起回滚
        faultInjector.check(FaultPoint.BEFORE_TX_COMMIT);

        log.info("[send][通知已落库，requestId: {}，bizKey: {}]", requestId, reqVO.getBizKey());
        return requestId;
    }

    private NotifyTemplateDO validateTemplateExists(String templateCode) {
        NotifyTemplateDO template = notifyTemplateMapper.selectOne(
                Wrappers.lambdaQuery(NotifyTemplateDO.class).eq(NotifyTemplateDO::getCode, templateCode));
        if (template == null) {
            throw new ServiceException(ErrorCode.NOT_FOUND, "模板不存在：" + templateCode);
        }
        return template;
    }

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("序列化 JSON 失败", ex);
        }
    }
}
