package com.reliable.notify.security;

import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jose.crypto.MACVerifier;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.text.ParseException;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.List;

/** 网关与业务服务共用同一套校验和权限规则。 */
public final class NotifyAccess {
    public enum Role { CLIENT, OPERATOR, ADMIN, SERVICE }
    public record Decision(int status, String subject) {}
    private final byte[] key;
    private static final Decision UNAUTHORIZED = new Decision(401, "-");

    public NotifyAccess(String base64) {
        key = Base64.getDecoder().decode(base64);
        if (key.length < 32) throw new IllegalArgumentException("NOTIFY_JWT_KEY 需要至少 32 字节随机密钥（Base64）");
    }

    public String issue(String subject, Role role) {
        Instant now = Instant.now();
        var claims = new JWTClaimsSet.Builder().issuer("notify").audience("notify")
                .subject(subject).claim("role", role.name()).issueTime(Date.from(now))
                .expirationTime(Date.from(now.plusSeconds(role == Role.SERVICE ? 60 : 900))).build();
        try {
            var jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.HS256).type(JOSEObjectType.JWT).build(), claims);
            jwt.sign(new MACSigner(key));
            return jwt.serialize();
        } catch (JOSEException ex) {
            throw new IllegalStateException(ex);
        }
    }

    public Decision check(List<String> headers, String method, String path, boolean gateway) {
        if (gateway && path.startsWith("/internal/")) return new Decision(404, "-");
        if (headers == null || headers.size() != 1) return UNAUTHORIZED;
        String auth = headers.get(0);
        if (auth.length() > 4096 || !auth.regionMatches(true, 0, "Bearer ", 0, 7)) return UNAUTHORIZED;
        try {
            SignedJWT jwt = SignedJWT.parse(auth.substring(7));
            if (!JWSAlgorithm.HS256.equals(jwt.getHeader().getAlgorithm()) || !jwt.verify(new MACVerifier(key)))
                return UNAUTHORIZED;
            var c = jwt.getJWTClaimsSet();
            Instant now = Instant.now();
            Role role = Role.valueOf(c.getStringClaim("role"));
            String sub = c.getSubject();
            if (!"notify".equals(c.getIssuer()) || !List.of("notify").equals(c.getAudience())
                    || sub == null || !sub.matches("[a-zA-Z0-9_.@-]{1,80}")
                    || c.getIssueTime() == null || c.getExpirationTime() == null
                    || c.getIssueTime().toInstant().isAfter(now.plusSeconds(5))
                    || !c.getExpirationTime().toInstant().isAfter(now)
                    || c.getExpirationTime().toInstant().isAfter(c.getIssueTime().toInstant()
                        .plusSeconds(role == Role.SERVICE ? 60 : 900))
                    || c.getNotBeforeTime() != null && c.getNotBeforeTime().toInstant().isAfter(now))
                return UNAUTHORIZED;
            return new Decision(allowed(role, method, path, gateway) ? 200 : 403, sub);
        } catch (ParseException | JOSEException | RuntimeException invalid) {
            return UNAUTHORIZED;
        }
    }

    private boolean allowed(Role role, String method, String path, boolean gateway) {
        if (!path.matches("/[a-zA-Z0-9_/-]+") || path.contains("//")) return false;
        boolean send = method.equals("POST") && path.equals("/notify/send");
        if (role == Role.SERVICE) return !gateway && (path.startsWith("/internal/") || send);
        if (path.startsWith("/internal/")) return false;
        if (send) return true;
        if (role == Role.CLIENT) return false;
        if (method.equals("GET") && (path.matches("/notify/[a-zA-Z0-9_-]+/trace")
                || path.matches("/admin/(mock-sms|quiet-hours|rate-limit)/config"))) return true;
        if (method.equals("POST") && path.matches("/admin/records/[0-9]+/retry")) return true;
        return role == Role.ADMIN && (path.startsWith("/admin/") || path.equals("/notify/send-sync"));
    }

    public static String error(int status) {
        String msg = status == 401 ? "Unauthorized" : status == 403 ? "Forbidden" : "Not Found";
        return "{\"code\":" + status + ",\"msg\":\"" + msg + "\"}";
    }
}
