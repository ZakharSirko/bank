package ua.edu.transfer.gateway.security;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.oauth2.client.registration.ClientRegistration;
import org.springframework.security.oauth2.client.registration.InMemoryReactiveClientRegistrationRepository;
import org.springframework.security.oauth2.client.registration.ReactiveClientRegistrationRepository;
import org.springframework.security.oauth2.client.web.server.ServerOAuth2AuthorizedClientRepository;
import org.springframework.security.oauth2.client.web.server.WebSessionServerOAuth2AuthorizedClientRepository;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.core.ClientAuthenticationMethod;
import ua.edu.transfer.gateway.config.GatewayProperties;

import java.util.Map;

/**
 * The gateway as an OAuth2 client (BFF) of the confidential Keycloak client bank-gateway.
 * <p>
 * The registration is explicit rather than via issuer-uri: otherwise Spring would call Keycloak during startup
 * (discovery), and inside the docker network the browser and the gateway see Keycloak at different addresses: the
 * authorization endpoint is public (browser redirect), token/jwks/userinfo are internal.
 */
@Configuration
public class KeycloakClientConfig {

    public static final String REGISTRATION_ID = "keycloak";

    @Bean
    ReactiveClientRegistrationRepository clientRegistrations(GatewayProperties props) {
        GatewayProperties.Keycloak kc = props.keycloak();
        String publicOidc = kc.publicRealmUrl() + "/protocol/openid-connect";
        String internalOidc = kc.internalRealmUrl() + "/protocol/openid-connect";

        ClientRegistration keycloak = ClientRegistration.withRegistrationId(REGISTRATION_ID)
                .clientId(kc.clientId())
                .clientSecret(kc.clientSecret())
                .clientAuthenticationMethod(ClientAuthenticationMethod.CLIENT_SECRET_BASIC)
                .authorizationGrantType(AuthorizationGrantType.AUTHORIZATION_CODE)
                .redirectUri("{baseUrl}/login/oauth2/code/{registrationId}")
                .scope("openid", "profile", "email")
                .authorizationUri(publicOidc + "/auth")
                .tokenUri(internalOidc + "/token")
                .jwkSetUri(internalOidc + "/certs")
                .userInfoUri(internalOidc + "/userinfo")
                // principal name = sub, as for Bearer tokens (shared rate-limit key, consistent logs)
                .userNameAttributeName("sub")
                .issuerUri(kc.publicRealmUrl())
                .providerConfigurationMetadata(Map.of("end_session_endpoint", publicOidc + "/logout"))
                .clientName("Keycloak (realm " + kc.realm() + ")")
                .build();
        return new InMemoryReactiveClientRegistrationRepository(keycloak);
    }

    /**
     * A user's tokens are kept in their WebSession (i.e. in Redis via Spring Session), not in instance memory: any gateway
     * instance can relay the token, and a restart does not log users out.
     */
    @Bean
    ServerOAuth2AuthorizedClientRepository authorizedClientRepository() {
        return new WebSessionServerOAuth2AuthorizedClientRepository();
    }
}
