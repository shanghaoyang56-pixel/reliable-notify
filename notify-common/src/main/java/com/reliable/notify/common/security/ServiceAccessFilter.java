package com.reliable.notify.common.security;

import com.reliable.notify.security.NotifyAccess;
import jakarta.servlet.*;
import jakarta.servlet.http.*;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import java.io.IOException;
import java.util.Collections;

@Component
@Order(-100)
@ConditionalOnProperty(name="notify.auth.enabled", matchIfMissing=true)
public class ServiceAccessFilter extends OncePerRequestFilter {
    private final NotifyAccess access;

    public ServiceAccessFilter(@Value("${NOTIFY_JWT_KEY}") String key) {
        access = new NotifyAccess(key);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        String path = req.getRequestURI();
        if ("GET".equals(req.getMethod()) && "127.0.0.1".equals(req.getLocalAddr())
                && (path.equals("/actuator/health") || path.equals("/actuator/prometheus"))) {
            chain.doFilter(req, res);
            return;
        }
        var decision = access.check(Collections.list(req.getHeaders("Authorization")), req.getMethod(), path, false);
        try {
            if (decision.status() == 200) {
                chain.doFilter(req, res);
                return;
            }
            if (decision.status() == 401) res.setHeader("WWW-Authenticate", "Bearer");
            res.setStatus(decision.status());
            res.setContentType("application/json");
            res.getWriter().write(NotifyAccess.error(decision.status()));
        } finally {
            if (path.startsWith("/admin/")) LoggerFactory.getLogger("notify.audit")
                    .info("actor={} method={} path={} status={}", decision.subject(), req.getMethod(), path, res.getStatus());
        }
    }
}
