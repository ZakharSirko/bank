package ua.edu.transfer.gateway;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.security.oauth2.jwt.BadJwtException;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Instead of Keycloak: the token "user.sub.ROLE1~ROLE2" decodes to a JWT with that sub and realm_access.roles (only
 * characters allowed in a Bearer token by RFC 6750). The token string itself is real, so the test can check that the
 * gateway passes the Authorization header to the service unchanged.
 */
@TestConfiguration
public class TestTokens {

    public static String bearer(String sub, String... roles) {
        return "Bearer user." + sub + "." + String.join("~", roles);
    }

    @Bean
    ReactiveJwtDecoder testJwtDecoder() {
        return token -> {
            String[] parts = token.split("[.]", -1);
            if (parts.length != 3 || !parts[0].equals("user")) {
                return Mono.error(new BadJwtException("Malformed test token"));
            }
            List<String> roles = parts[2].isEmpty() ? List.of() : List.of(parts[2].split("~"));
            Instant now = Instant.now();
            Jwt jwt = Jwt.withTokenValue(token)
                    .header("alg", "RS256")
                    .subject(parts[1])
                    .audience(List.of("bank-api"))
                    .claim("realm_access", Map.of("roles", roles))
                    .issuedAt(now)
                    .expiresAt(now.plusSeconds(300))
                    .build();
            return Mono.just(jwt);
        };
    }
}
