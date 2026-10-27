package ua.edu.transfer.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.net.URI;
import java.util.List;

/** Gateway settings (prefix "gateway" in application.properties; values come from environment variables). */
@ConfigurationProperties(prefix = "gateway")
public record GatewayProperties(
        Services services,
        Cors cors,
        RateLimits rateLimits,
        Keycloak keycloak
) {
    /** Addresses of the services requests are routed to. */
    public record Services(URI account, URI transfer, URI transaction, URI fraud) {
    }

    /** Origins a browser may call the API from (a front end on another origin). */
    public record Cors(List<String> allowedOrigins) {
    }

    /** Token bucket per user: replenishRate tokens/s, at most burstCapacity at once. */
    public record RateLimits(Limit api, Limit transferCreate) {
    }

    public record Limit(int replenishRate, int burstCapacity) {
    }

    /**
     * publicUrl: the Keycloak address the browser sees and the tokens' iss carries;
     * internalUrl: the address the gateway calls (different inside the docker network, e.g. http://keycloak:8080).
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
