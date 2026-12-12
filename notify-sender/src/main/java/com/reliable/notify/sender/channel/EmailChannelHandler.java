package com.reliable.notify.sender.channel;

import jakarta.annotation.Resource;
import jakarta.mail.MessagingException;
import jakarta.mail.internet.AddressException;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeMessage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.MailPreparationException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import com.reliable.notify.common.Channel;

/**
 * 邮件渠道：通过 SMTP 发出去，本地环境里收件方是 Mailpit
 */
@Component
public class EmailChannelHandler implements ChannelHandler {

    @Resource
    private JavaMailSender mailSender;

    @Value("${notify.channel.email.from}")
    private String from;

    @Override
    public Channel channel() {
        return Channel.EMAIL;
    }

    @Override
    public void send(SendMessage message) {
        // 1. 校验收件人地址。不符合 RFC 822 的地址直接报错，不用等邮件服务器拒绝
        InternetAddress to;
        try {
            to = new InternetAddress(message.receiver(), true);
        } catch (AddressException ex) {
            throw new InvalidReceiverException("邮箱地址不合法：" + message.receiver(), ex);
        }

        // 2. 组装并发送。发送失败不在这里判断能不能重试：异常原样抛出，由 ChannelErrorClassifier 统一分类
        try {
            MimeMessage mimeMessage = mailSender.createMimeMessage();
            MimeMessageHelper helper = new MimeMessageHelper(mimeMessage, false, StandardCharsets.UTF_8.name());
            helper.setFrom(from);
            helper.setTo(to);
            helper.setSubject(message.title());
            helper.setText(message.content(), false);
            mailSender.send(mimeMessage);
        } catch (MessagingException ex) {
            // 只可能出在组装阶段（比如发件人地址配错了），和邮件服务器无关
            throw new MailPreparationException(ex);
        }
    }
}
