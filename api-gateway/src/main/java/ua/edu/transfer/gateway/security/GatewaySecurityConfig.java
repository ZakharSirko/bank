package ua.edu.transfer.gateway.security;

import ua.edu.transfer.common.security.KeycloakRealmRoleConverter;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.oauth2.client.oidc.web.server.logout.OidcClientInitiatedServerLogoutSuccessHandler;
import org.springframework.security.oauth2.client.registration.ReactiveClientRegistrationRepository;
import org.springframework.security.oauth2.client.web.OAuth2AuthorizationRequestCustomizers;
import org.springframework.security.oauth2.client.web.server.DefaultServerOAuth2AuthorizationRequestResolver;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.authentication.ReactiveJwtAuthenticationConverterAdapter;
import org.springframework.security.web.server.DelegatingServerAuthenticationEntryPoint;
import org.springframework.security.web.server.DelegatingServerAuthenticationEntryPoint.DelegateEntry;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.authentication.RedirectServerAuthenticationEntryPoint;
import org.springframework.security.web.server.csrf.CookieServerCsrfTokenRepository;
import org.springframework.security.web.server.csrf.CsrfToken;
import org.springframework.security.web.server.csrf.ServerCsrfTokenRequestAttributeHandler;
import org.springframework.security.web.server.savedrequest.NoOpServerRequestCache;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatcher.MatchResult;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatchers;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.reactive.CorsConfigurationSource;
import org.springframework.web.cors.reactive.UrlBasedCorsConfigurationSource;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import reactor.core.publisher.Mono;
import ua.edu.transfer.gateway.config.GatewayProperties;

import java.time.Duration;
import java.util.List;
import java.util.Set;

/**
 * Gateway security. One filter chain, two authentication methods that never overlap:
 * <ol>
 *   <li><b>API client (Bearer).</b> A request with Authorization: Bearer is checked by the OAuth2 resource server
 *       (signature against Keycloak's JWKS, issuer, audience bank-api). No session is created and no CSRF is needed (a
 *       browser never adds this header by itself). The token goes to the service as is.</li>
 *   <li><b>Browser / SPA (BFF, session).</b> Login via /oauth2/authorization/keycloak (Authorization Code + PKCE,
 *       confidential client bank-gateway). The tokens live in the session (Redis); the browser only holds an HttpOnly
 *       cookie. TokenRelay adds the access token to the service request and refreshes it with the refresh token.
 *       State-changing requests need the CSRF token: cookie XSRF-TOKEN -> header X-XSRF-TOKEN.</li>
 * </ol>
 * An unauthenticated request to /api/** or /actuator/** gets a JSON 401, to anything else a redirect to the login.
 * Fine-grained rules (whose account, who may review) stay in the services; the gateway only stops requests without valid
 * authentication and protects the management endpoints.
 */
@Configuration
@EnableWebFluxSecurity
public class GatewaySecurityConfig {

    static final String[] PUBLIC = {
            "/actuator/health", "/actuator/health/**", "/fallback/**",
            "/swagger-ui.html", "/swagger-ui/**", "/webjars/**", "/v3/api-docs/**", "/docs/**"};

    @Bean
    SecurityWebFilterChain gatewaySecurity(ServerHttpSecurity http, ObjectMapper mapper,
                                           ReactiveClientRegistrationRepository clients,
                                           @Value("${management.server.port:-1}") int managementPort) {
        ProblemDetailHandlers problems = new ProblemDetailHandlers(mapper);

        DefaultServerOAuth2AuthorizationRequestResolver pkce = new DefaultServerOAuth2AuthorizationRequestResolver(clients);
        pkce.setAuthorizationRequestCustomizer(OAuth2AuthorizationRequestCustomizers.withPkce());

        OidcClientInitiatedServerLogoutSuccessHandler rpLogout = new OidcClientInitiatedServerLogoutSuccessHandler(clients);
        rpLogout.setPostLogoutRedirectUri("{baseUrl}/");

        DelegatingServerAuthenticationEntryPoint entryPoint = new DelegatingServerAuthenticationEntryPoint(
                new DelegateEntry(ServerWebExchangeMatchers.pathMatchers("/api/**", "/actuator/**"), problems));
        entryPoint.setDefaultEntryPoint(new RedirectServerAuthenticationEntryPoint(
                "/oauth2/authorization/" + KeycloakClientConfig.REGISTRATION_ID));

        http
                .cors(Customizer.withDefaults())
                .csrf(csrf -> csrf
                        .csrfTokenRepository(CookieServerCsrfTokenRepository.withHttpOnlyFalse())
                        .csrfTokenRequestHandler(new ServerCsrfTokenRequestAttributeHandler())
                        .requireCsrfProtectionMatcher(GatewaySecurityConfig::unsafeCookieRequest)
                        .accessDeniedHandler(problems))
                .authorizeExchange(ex -> ex
                        .pathMatchers(HttpMethod.OPTIONS).permitAll()
                        .pathMatchers(PUBLIC).permitAll()
                        // management port (docker): reachable only inside the network (Prometheus), not published;
                        // reads only - writes (e.g. POST /actuator/gateway/routes) need ADMIN like on the main port
                        .matchers(exchange -> HttpMethod.GET.equals(exchange.getRequest().getMethod())
                                ? onPort(exchange, managementPort) : MatchResult.notMatch()).permitAll()
                        .pathMatchers("/actuator/**").hasRole("ADMIN")
                        .anyExchange().authenticated())
                .oauth2ResourceServer(rs -> rs
                        .jwt(jwt -> jwt.jwtAuthenticationConverter(jwtAuthenticationConverter()))
                        .authenticationEntryPoint(problems)
                        .accessDeniedHandler(problems))
                .oauth2Login(login -> login.authorizationRequestResolver(pkce))
                .logout(logout -> logout.logoutSuccessHandler(rpLogout))
                // do not store the "original request" in the session: otherwise every API 401 would create a session in Redis
                .requestCache(cache -> cache.requestCache(NoOpServerRequestCache.getInstance()))
                .exceptionHandling(handling -> handling.authenticationEntryPoint(entryPoint).accessDeniedHandler(problems));
        return http.build();
    }

    static ReactiveJwtAuthenticationConverterAdapter jwtAuthenticationConverter() {
        JwtAuthenticationConverter converter = new JwtAuthenticationConverter();
        converter.setJwtGrantedAuthoritiesConverter(new KeycloakRealmRoleConverter());
        return new ReactiveJwtAuthenticationConverterAdapter(converter);
    }

    /**
     * CSRF only for state-changing requests without Bearer: a third-party site can trigger those with the cookie session.
     */
    static Mono<MatchResult> unsafeCookieRequest(ServerWebExchange exchange) {
        boolean safeMethod = Set.of(HttpMethod.GET, HttpMethod.HEAD, HttpMethod.OPTIONS, HttpMethod.TRACE)
                .contains(exchange.getRequest().getMethod());
        return safeMethod || hasBearer(exchange) ? MatchResult.notMatch() : MatchResult.match();
    }

    static Mono<MatchResult> onPort(ServerWebExchange exchange, int port) {
        java.net.InetSocketAddress local = exchange.getRequest().getLocalAddress();
        return port > 0 && local != null && local.getPort() == port ? MatchResult.match() : MatchResult.notMatch();
    }

    static boolean hasBearer(ServerWebExchange exchange) {
        String auth = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        return auth != null && auth.regionMatches(true, 0, "Bearer ", 0, 7);
    }

    /**
     * CookieServerCsrfTokenRepository only writes the XSRF-TOKEN cookie when someone subscribes to the token. Browser (non
     * Bearer) requests subscribe, so the SPA always has a current token.
     */
    @Bean
    WebFilter csrfCookieWebFilter() {
        return (exchange, chain) -> {
            Mono<CsrfToken> token = exchange.getAttribute(CsrfToken.class.getName());
            if (token == null || hasBearer(exchange)) {
                return chain.filter(exchange);
            }
            return token.then(chain.filter(exchange));
        };
    }

    /**
     * CORS only here (the services do not configure it, so headers are not duplicated). Credentials are allowed for the BFF
     * cookie session, hence an explicit origin list instead of "*".
     */
    @Bean
    CorsConfigurationSource corsConfigurationSource(GatewayProperties props) {
        CorsConfiguration cors = new CorsConfiguration();
        cors.setAllowedOrigins(props.cors().allowedOrigins());
        cors.setAllowedMethods(List.of("GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"));
        cors.setAllowedHeaders(List.of("Authorization", "Content-Type", "Idempotency-Key", "X-XSRF-TOKEN",
                "X-Request-Id"));
        cors.setExposedHeaders(List.of("Location", "Idempotent-Replay", "X-Request-Id", "Retry-After",
                "X-RateLimit-Remaining", "X-RateLimit-Burst-Capacity", "X-RateLimit-Replenish-Rate",
                "X-RateLimit-Requested-Tokens"));
        cors.setAllowCredentials(true);
        cors.setMaxAge(Duration.ofHours(1));
        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/**", cors);
        return source;
    }
}
