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
 * Gateway як OAuth2 Client (BFF) конфіденційного клієнта bank-gateway у Keycloak.
 * <p>
 * Реєстрація задана явно, а не через issuer-uri: інакше Spring звертався б до Keycloak уже під час старту
 * (discovery), а в docker-мережі браузер і gateway бачать Keycloak за різними адресами:
 * authorization endpoint - публічна адреса (редирект браузера), token/jwks/userinfo - внутрішня.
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
                // ім'я принципала = sub, як і для Bearer-токенів (спільний ключ rate limit, однакові логи)
                .userNameAttributeName("sub")
                .issuerUri(kc.publicRealmUrl())
                .providerConfigurationMetadata(Map.of("end_session_endpoint", publicOidc + "/logout"))
                .clientName("Keycloak (realm " + kc.realm() + ")")
                .build();
        return new InMemoryReactiveClientRegistrationRepository(keycloak);
    }

    /**
     * Токени користувача зберігаються в його WebSession (тобто в Redis через Spring Session), а не в пам'яті
     * інстансу: будь-який інстанс gateway може передати токен сервісам, а рестарт не розлогінює.
     */
    @Bean
    ServerOAuth2AuthorizedClientRepository authorizedClientRepository() {
        return new WebSessionServerOAuth2AuthorizedClientRepository();
    }
}
