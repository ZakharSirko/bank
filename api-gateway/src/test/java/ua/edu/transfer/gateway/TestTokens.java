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
 * Замість Keycloak: токен "user.sub.ROLE1~ROLE2" розбирається на JWT з такими sub і realm_access.roles
 * (лише символи, дозволені в Bearer-токені за RFC 6750). Сам рядок токена справжній, тож можна перевірити,
 * що gateway передає заголовок Authorization сервісу без змін.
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
