package com.reliable.notify.security;

import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static com.reliable.notify.security.NotifyAccess.Role.*;

class NotifyAccessTest {
    private final NotifyAccess access = new NotifyAccess(Base64.getEncoder().encodeToString(new byte[32]));

    private int check(NotifyAccess.Role role, String method, String path, boolean gateway) {
        return access.check(List.of("Bearer " + access.issue("tester", role)), method, path, gateway).status();
    }

    @Test
    void permissions() {
        assertEquals(200, check(CLIENT, "POST", "/notify/send", true));
        assertEquals(403, check(CLIENT, "GET", "/notify/123/trace", false));
        assertEquals(200, check(OPERATOR, "GET", "/notify/123/trace", true));
        assertEquals(200, check(OPERATOR, "POST", "/admin/records/1/retry", false));
        assertEquals(403, check(OPERATOR, "POST", "/admin/records/1/resolve", false));
        assertEquals(200, check(ADMIN, "POST", "/admin/records/1/resolve", true));
        assertEquals(403, check(ADMIN, "GET", "/internal/backlog/ready", false));
        assertEquals(200, check(SERVICE, "GET", "/internal/backlog/ready", false));
        assertEquals(403, check(SERVICE, "POST", "/notify/send", true));
    }

    @Test
    void rejectsExpiredFutureAndWrongAudience() throws Exception {
        var now = java.time.Instant.now();
        for (String reason : List.of("expired", "future", "audience", "issuer", "missingExp", "long")) {
            var claims = new com.nimbusds.jwt.JWTClaimsSet.Builder()
                    .subject("ops").claim("role", "OPERATOR")
                    .issuer(reason.equals("issuer") ? "other" : "notify")
                    .audience(reason.equals("audience") ? "other" : "notify")
                    .issueTime(Date.from(now.minusSeconds(10)));
            if (!reason.equals("missingExp")) claims.expirationTime(Date.from(now.plusSeconds(
                    reason.equals("expired") ? -1 : reason.equals("long") ? 1000 : 60)));
            if (reason.equals("future")) claims.notBeforeTime(Date.from(now.plusSeconds(30)));
            var jwt = new com.nimbusds.jwt.SignedJWT(
                    new com.nimbusds.jose.JWSHeader(com.nimbusds.jose.JWSAlgorithm.HS256), claims.build());
            jwt.sign(new com.nimbusds.jose.crypto.MACSigner(new byte[32]));
            assertEquals(401, access.check(List.of("Bearer " + jwt.serialize()), "GET",
                    "/admin/rate-limit/config", true).status(), reason);
        }
    }

    @Test
    void invalidCredentials() {
        String valid = "Bearer " + access.issue("tester", ADMIN);
        String other = "Bearer " + new NotifyAccess(Base64.getEncoder().encodeToString(new byte[32])
                .replaceFirst("A", "B")).issue("tester", ADMIN);
        for (var headers : List.of(List.<String>of(), List.of(valid, valid), List.of("Bearer junk"), List.of(other))) {
            assertEquals(401, access.check(headers, "POST", "/notify/send", false).status());
        }
        assertThrows(IllegalArgumentException.class, () -> new NotifyAccess("AAAA"));
    }
}
