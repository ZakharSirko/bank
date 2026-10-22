package ua.edu.transfer.account.security;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;

import java.util.Set;
import java.util.UUID;

/** Хто робить запит: id користувача (sub з JWT) і чи це працівник банку. */
public final class CurrentUser {

    private static final Set<String> STAFF = Set.of("ROLE_OPERATOR", "ROLE_ADMIN");

    private CurrentUser() {
    }

    public static UUID id(Authentication auth) {
        try {
            return UUID.fromString(auth.getName());
        } catch (IllegalArgumentException e) {
            throw new AccessDeniedException("Token subject is not a user id");
        }
    }

    /** Клієнт банку: працює лише зі своїми ресурсами. Токен без жодної відомої ролі не дає доступу. */
    public static boolean isClient(Authentication auth) {
        return auth != null && auth.getAuthorities().stream()
                .anyMatch(a -> "ROLE_CLIENT".equals(a.getAuthority()));
    }

    /** OPERATOR або ADMIN: бачать і обслуговують рахунки всіх клієнтів. */
    public static boolean isStaff(Authentication auth) {
        return auth != null && auth.getAuthorities().stream()
                .map(GrantedAuthority::getAuthority)
                .anyMatch(STAFF::contains);
    }
}
