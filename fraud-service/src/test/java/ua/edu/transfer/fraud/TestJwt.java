package ua.edu.transfer.fraud;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import java.util.UUID;

import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;

/** JWTs as Keycloak issues them: sub = user id, realm roles -> ROLE_*. Signatures are not checked in tests. */
public final class TestJwt {

    public static final UUID CLIENT1 = UUID.fromString("11111111-1111-1111-1111-111111111111");
    public static final UUID CLIENT2 = UUID.fromString("22222222-2222-2222-2222-222222222222");
    public static final UUID OPERATOR = UUID.fromString("33333333-3333-3333-3333-333333333333");
    public static final UUID ADMIN = UUID.fromString("44444444-4444-4444-4444-444444444444");

    private TestJwt() {
    }

    public static RequestPostProcessor client(UUID id) {
        return user(id, "ROLE_CLIENT");
    }

    public static RequestPostProcessor operator() {
        return user(OPERATOR, "ROLE_OPERATOR");
    }

    public static RequestPostProcessor admin() {
        return jwt().jwt(token -> token.subject(ADMIN.toString()))
                .authorities(new SimpleGrantedAuthority("ROLE_ADMIN"), new SimpleGrantedAuthority("ROLE_OPERATOR"));
    }

    private static RequestPostProcessor user(UUID id, String role) {
        return jwt().jwt(token -> token.subject(id.toString())).authorities(new SimpleGrantedAuthority(role));
    }
}
