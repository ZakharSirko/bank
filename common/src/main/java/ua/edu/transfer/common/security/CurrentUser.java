package ua.edu.transfer.common.security;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;

import java.util.Set;
import java.util.UUID;

/** The caller: user id (JWT "sub") and whether it is bank staff. */
public final class CurrentUser {

    private static final Set<String> STAFF = Set.of("ROLE_OPERATOR", "ROLE_ADMIN");

    private CurrentUser() {
    }

    public static UUID id(Authentication auth) {
        try {
            return UUID.fromString(auth.getName());
        } catch (IllegalArgumentException exception) {
            throw new AccessDeniedException("Token subject is not a user id");
        }
    }

    /** A bank client works only with its own resources; a token without any known role grants nothing. */
    public static boolean isClient(Authentication auth) {
        return auth != null && auth.getAuthorities().stream()
                .anyMatch(authority -> "ROLE_CLIENT".equals(authority.getAuthority()));
    }

    /** OPERATOR or ADMIN: may see and serve the resources of all clients. */
    public static boolean isStaff(Authentication auth) {
        return auth != null && auth.getAuthorities().stream()
                .map(GrantedAuthority::getAuthority)
                .anyMatch(STAFF::contains);
    }
}
