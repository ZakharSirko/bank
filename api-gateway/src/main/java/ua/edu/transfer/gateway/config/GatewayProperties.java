package ua.edu.transfer.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.net.URI;
import java.util.List;

/** Налаштування gateway (префікс "gateway" в application.properties; значення - через змінні оточення). */
@ConfigurationProperties(prefix = "gateway")
public record GatewayProperties(
        Services services,
        Cors cors,
        RateLimits rateLimits,
        Keycloak keycloak
) {
    /** Адреси сервісів, куди маршрутизуються запити. */
    public record Services(URI account, URI transfer, URI transaction, URI fraud) {
    }

    /** Звідки браузеру дозволено звертатися до API (фронт на іншому origin). */
    public record Cors(List<String> allowedOrigins) {
    }

    /** Token bucket на користувача: replenishRate токенів/с, не більше burstCapacity за раз. */
    public record RateLimits(Limit api, Limit transferCreate) {
    }

    public record Limit(int replenishRate, int burstCapacity) {
    }

    /**
     * publicUrl - адреса Keycloak, яку бачить браузер і яка стоїть в iss токенів;
     * internalUrl - адреса для викликів з gateway (у docker-мережі вона інша, напр. http://keycloak:8080).
     */
    public record Keycloak(String publicUrl, String internalUrl, String realm, String clientId, String clientSecret) {

        public String publicRealmUrl() {
            return publicUrl + "/realms/" + realm;
        }

        public String internalRealmUrl() {
            return internalUrl + "/realms/" + realm;
        }
    }
}
