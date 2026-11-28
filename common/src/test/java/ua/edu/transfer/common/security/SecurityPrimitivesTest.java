package ua.edu.transfer.common.security;

import org.junit.jupiter.api.Test;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.authentication.TestingAuthenticationToken;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SecurityPrimitivesTest {

    private static Jwt jwt(Map<String, Object> claims) {
        Jwt.Builder builder = Jwt.withTokenValue("t").header("alg", "none").issuedAt(Instant.now())
                .expiresAt(Instant.now().plusSeconds(60)).subject("s");
        claims.forEach(builder::claim);
        return builder.build();
    }

    @Test
    void realmRolesBecomeRoleAuthorities() {
        var authorities = new KeycloakRealmRoleConverter()
                .convert(jwt(Map.of("realm_access", Map.of("roles", List.of("CLIENT", "OPERATOR")))));
        assertThat(authorities).extracting(GrantedAuthority::getAuthority).containsExactly("ROLE_CLIENT", "ROLE_OPERATOR");
    }

    @Test
    void missingOrMalformedRealmAccessGrantsNothing() {
        var converter = new KeycloakRealmRoleConverter();
        assertThat(converter.convert(jwt(Map.of("scope", "x")))).isEmpty();
        assertThat(converter.convert(jwt(Map.of("realm_access", "not-a-map")))).isEmpty();
        assertThat(converter.convert(jwt(Map.of("realm_access", Map.of("roles", "CLIENT"))))).isEmpty();
    }

    @Test
    void currentUser_rolesAndId() {
        UUID id = UUID.randomUUID();
        var client = new TestingAuthenticationToken(id.toString(), null, "ROLE_CLIENT");
        var operator = new TestingAuthenticationToken("x", null, "ROLE_OPERATOR");
        var noRole = new TestingAuthenticationToken(id.toString(), null);

        assertThat(CurrentUser.id(client)).isEqualTo(id);
        assertThat(CurrentUser.isClient(client)).isTrue();
        assertThat(CurrentUser.isStaff(client)).isFalse();
        assertThat(CurrentUser.isStaff(operator)).isTrue();
        assertThat(CurrentUser.isClient(noRole)).isFalse();
        assertThat(CurrentUser.isStaff(noRole)).isFalse();
        assertThat(CurrentUser.isClient(null)).isFalse();
        assertThatThrownBy(() -> CurrentUser.id(operator)).isInstanceOf(AccessDeniedException.class);
    }
}
