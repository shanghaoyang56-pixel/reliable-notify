package com.reliable.notify.gateway;

import com.reliable.notify.security.NotifyAccess;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.annotation.Order;
import org.springframework.http.*;
import org.springframework.stereotype.Component;
import org.springframework.web.server.*;
import reactor.core.publisher.Mono;
import java.nio.charset.StandardCharsets;

@Component
@Order(-100)
public class GatewayAccessFilter implements WebFilter {
    private final NotifyAccess access;

    public GatewayAccessFilter(@Value("${NOTIFY_JWT_KEY}") String key) {
        access = new NotifyAccess(key);
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        var req = exchange.getRequest();
        String path = req.getURI().getRawPath();
        var decision = access.check(req.getHeaders().get(HttpHeaders.AUTHORIZATION), req.getMethod().name(), path, true);
        if (decision.status() == 200) return chain.filter(exchange);
        if (path.startsWith("/admin/")) org.slf4j.LoggerFactory.getLogger("notify.audit")
                .info("actor={} method={} path={} status={}", decision.subject(), req.getMethod(), path, decision.status());
        var res = exchange.getResponse();
        res.setStatusCode(HttpStatusCode.valueOf(decision.status()));
        res.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        if (decision.status() == 401) res.getHeaders().set(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        byte[] data = NotifyAccess.error(decision.status()).getBytes(StandardCharsets.UTF_8);
        return res.writeWith(Mono.just(res.bufferFactory().wrap(data)));
    }
}
