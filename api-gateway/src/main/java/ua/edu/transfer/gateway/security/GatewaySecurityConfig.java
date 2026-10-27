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
 * Безпека gateway. Один ланцюг фільтрів, два способи автентифікації, які не перетинаються:
 * <ol>
 *   <li><b>API-клієнт (Bearer).</b> Запит із заголовком Authorization: Bearer перевіряє OAuth2 Resource Server
 *       (підпис за JWKS Keycloak, issuer, audience bank-api). Сесія не створюється, CSRF не потрібен
 *       (браузер сам такий заголовок не додає). Токен іде до сервісу як є.</li>
 *   <li><b>Браузер / SPA (BFF, сесія).</b> Логін через /oauth2/authorization/keycloak (Authorization Code + PKCE,
 *       конфіденційний клієнт bank-gateway). Токени лежать у сесії (Redis), браузер має лише HttpOnly cookie.
 *       Фільтр TokenRelay додає access token до запиту в сервіс і оновлює його refresh token-ом.
 *       Для змінних запитів потрібен CSRF-токен: cookie XSRF-TOKEN -> заголовок X-XSRF-TOKEN.</li>
 * </ol>
 * Неавтентифікований запит до /api/** або /actuator/** отримує 401 (JSON), до інших адрес - редирект на логін.
 * Детальні правила доступу (чий рахунок, хто робить review) лишаються в сервісах; gateway лише відсікає
 * запити без валідної автентифікації і захищає службові ендпоінти.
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
                        // службовий порт (docker): доступний лише у внутрішній мережі (Prometheus), не опублікований
                        .matchers(exchange -> onPort(exchange, managementPort)).permitAll()
                        .pathMatchers("/actuator/**").hasRole("ADMIN")
                        .anyExchange().authenticated())
                .oauth2ResourceServer(rs -> rs
                        .jwt(jwt -> jwt.jwtAuthenticationConverter(jwtAuthenticationConverter()))
                        .authenticationEntryPoint(problems)
                        .accessDeniedHandler(problems))
                .oauth2Login(login -> login.authorizationRequestResolver(pkce))
                .logout(logout -> logout.logoutSuccessHandler(rpLogout))
                // не зберігати "початковий запит" у сесії: інакше кожен 401 на API створював би сесію в Redis
                .requestCache(cache -> cache.requestCache(NoOpServerRequestCache.getInstance()))
                .exceptionHandling(e -> e.authenticationEntryPoint(entryPoint).accessDeniedHandler(problems));
        return http.build();
    }

    static ReactiveJwtAuthenticationConverterAdapter jwtAuthenticationConverter() {
        JwtAuthenticationConverter converter = new JwtAuthenticationConverter();
        converter.setJwtGrantedAuthoritiesConverter(new KeycloakRealmRoleConverter());
        return new ReactiveJwtAuthenticationConverterAdapter(converter);
    }

    /** CSRF лише для змінних запитів без Bearer: їх може ініціювати сторонній сайт від імені cookie-сесії. */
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
     * CookieServerCsrfTokenRepository створює cookie XSRF-TOKEN лише тоді, коли хтось підписався на токен.
     * Для браузерних (не Bearer) запитів підписуємось, щоб SPA завжди мала актуальний токен.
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
     * CORS - лише тут (сервіси CORS не налаштовують, тож заголовки не дублюються). Credentials дозволено
     * для cookie-сесії BFF, тому origins - явний список, а не "*".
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
