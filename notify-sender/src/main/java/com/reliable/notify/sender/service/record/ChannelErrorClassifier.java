package com.reliable.notify.sender.service.record;

import com.reliable.notify.sender.channel.ChannelSendException;
import com.reliable.notify.common.TextUtils;
import jakarta.mail.MessagingException;
import jakarta.mail.internet.AddressException;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.angus.mail.smtp.SMTPSendFailedException;
import org.springframework.mail.MailAuthenticationException;
import org.springframework.mail.MailPreparationException;
import org.springframework.mail.MailSendException;
import org.springframework.stereotype.Component;

import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

/**
 * 渠道错误分类器：判断一个发送错误重试有没有意义。
 *
 * 原则是「宁可多重试，也不要悄悄丢掉」：
 * 明确知道重试没用的才归为不可重试，认不出的一律按可重试处理，重试耗尽后会进死信队列，仍然可以人工补偿
 */
@Component
@Slf4j
public class ChannelErrorClassifier {

    private static final int REASON_MAX_LENGTH = 400;

    /**
     * @return true 表示重试可能成功，false 表示重试没有意义
     */
    public boolean isRetryable(Throwable error) {
        Boolean known = lookUp(error, Collections.newSetFromMap(new IdentityHashMap<>()));
        if (known != null) {
            return known;
        }
        log.warn("[isRetryable][认不出的异常，按可重试处理。重试耗尽后会进死信队列，不会被悄悄丢掉] {}", describe(error));
        return true;
    }

    /**
     * 沿着异常链逐层找结论，找到第一个就返回；都认不出返回 null
     */
    private Boolean lookUp(Throwable error, Set<Throwable> seen) {
        if (error == null || !seen.add(error)) {
            return null;
        }

        // 1. 异常自己带了结论，例如 InvalidReceiverException、MockSmsProviderException、模板变量缺失
        if (error instanceof ChannelSendException channelSendException) {
            return channelSendException.isRetryable();
        }
        // 2. SMTP 返回码。和 HTTP 相反，这里是 5xx 永久拒绝（邮箱不存在、地址不合法），4xx 才是暂时失败（限流、灰名单）
        if (error instanceof SMTPSendFailedException smtpSendFailedException) {
            return smtpSendFailedException.getReturnCode() < 500;
        }
        // 3. 网络错误：连接被拒、超时、域名解析失败，下一秒可能就好了
        if (error instanceof SocketException || error instanceof SocketTimeoutException
                || error instanceof UnknownHostException) {
            return true;
        }
        // 4. 邮件的配置和地址问题，重试多少次都一样
        if (error instanceof MailAuthenticationException || error instanceof MailPreparationException
                || error instanceof AddressException) {
            return false;
        }

        // 5. 这个异常自己没有结论，继续往里找
        if (error instanceof MailSendException mailSendException) {
            // Spring Mail 会把每个收件人的失败包在 MailSendException 里
            for (Exception failed : mailSendException.getFailedMessages().values()) {
                Boolean result = lookUp(failed, seen);
                if (result != null) {
                    return result;
                }
            }
        }
        if (error instanceof MessagingException messagingException) {
            // JavaMail 的异常是用 getNextException() 串起来的，而不是 getCause()
            Boolean result = lookUp(messagingException.getNextException(), seen);
            if (result != null) {
                return result;
            }
        }
        return lookUp(error.getCause(), seen);
    }

    /**
     * 写进 fail_reason 的简短描述：优先用我们自己的说法（ChannelSendException 的 message），
     * 否则取异常链最里层、最具体的那个异常
     */
    public String describe(Throwable error) {
        List<Throwable> chain = flatten(error, 0, Collections.newSetFromMap(new IdentityHashMap<>()), new ArrayList<>());
        Throwable chosen = chain.stream()
                .filter(ChannelSendException.class::isInstance)
                .findFirst()
                .orElseGet(() -> chain.get(chain.size() - 1));
        String description = chosen.getClass().getSimpleName();
        if (chosen.getMessage() != null) {
            description += "：" + chosen.getMessage();
        }
        return TextUtils.truncate(description, REASON_MAX_LENGTH);
    }

    /**
     * 按深度优先把整条异常链摊平，越靠后越具体
     */
    private List<Throwable> flatten(Throwable error, int depth, Set<Throwable> seen, List<Node> nodes) {
        collect(error, depth, seen, nodes);
        List<Throwable> result = new ArrayList<>(nodes.size());
        nodes.sort((a, b) -> Integer.compare(a.depth, b.depth));
        for (Node node : nodes) {
            result.add(node.error);
        }
        return result;
    }

    private void collect(Throwable error, int depth, Set<Throwable> seen, List<Node> nodes) {
        if (error == null || !seen.add(error)) {
            return;
        }
        nodes.add(new Node(error, depth));
        collect(error.getCause(), depth + 1, seen, nodes);
        if (error instanceof MessagingException messagingException) {
            collect(messagingException.getNextException(), depth + 1, seen, nodes);
        }
        if (error instanceof MailSendException mailSendException) {
            for (Exception failed : mailSendException.getFailedMessages().values()) {
                collect(failed, depth + 1, seen, nodes);
            }
        }
    }

    private record Node(Throwable error, int depth) {
    }
}
