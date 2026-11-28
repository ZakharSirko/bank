package ua.edu.transfer.gateway;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.oauth2.client.registration.ClientRegistration;
import org.springframework.security.oauth2.client.registration.ReactiveClientRegistrationRepository;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.csrf;
import static org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.mockOAuth2Login;
import static org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.springSecurity;
import static ua.edu.transfer.gateway.TestTokens.bearer;

/**
 * Routing, authentication (Bearer and BFF session with TokenRelay), CSRF, CORS, X-Request-Id, rate limiting. Services
 * are stubs on random ports, Redis runs in Testcontainers (limits and sessions).
 */
@SpringBootTest(properties = {
        "gateway.rate-limits.transfer-create.replenish-rate=1",
        "gateway.rate-limits.transfer-create.burst-capacity=3"})
@Import(TestTokens.class)
@Testcontainers
class GatewayRoutingSecurityTest {

    static final StubService ACCOUNT = StubService.start("account");
    static final StubService TRANSFER = StubService.start("transfer");
    static final StubService TRANSACTION = StubService.start("transaction");
    static final StubService FRAUD = StubService.start("fraud");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("gateway.services.account", () -> ACCOUNT.uri().toString());
        registry.add("gateway.services.transfer", () -> TRANSFER.uri().toString());
        registry.add("gateway.services.transaction", () -> TRANSACTION.uri().toString());
        registry.add("gateway.services.fraud", () -> FRAUD.uri().toString());
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        // The test checks the limit logic, not the timeout: the first Lua script call on a cold JVM through Docker Desktop's
        // port forwarding can take longer than the normal 200 ms, and the limiter then lets the request through (fail-open)
        registry.add("spring.data.redis.timeout", () -> "2s");
    }

    @Autowired ApplicationContext context;
    @Autowired io.micrometer.core.instrument.MeterRegistry meters;
    @Autowired ReactiveClientRegistrationRepository registrations;
    WebTestClient client;

    static final String CLIENT1 = bearer("11111111-1111-1111-1111-111111111111", "CLIENT");

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToApplicationContext(context).apply(springSecurity()).configureClient()
                .baseUrl("http://localhost:8088").build();
        ACCOUNT.reset();
        TRANSFER.reset();
        TRANSACTION.reset();
        FRAUD.reset();
    }

    private void expectRoutedTo(StubService target, String method, String path) {
        assertThat(target.requests()).as("%s %s must reach %s", method, path, target.name()).hasSize(1);
        assertThat(target.last().method()).isEqualTo(method);
        assertThat(target.last().path()).isEqualTo(path);
    }

    // ---------- routing ----------

    @Test
    void routes_keepServicePathsAndVersions() {
        String account = UUID.randomUUID().toString();
        String[][] cases = {
                {"/api/v1/accounts/" + account, "account"},
                {"/api/v2/accounts?status=ACTIVE", "account"},
                {"/api/v1/accounts/" + account + "/transactions?size=5", "transaction"},
                {"/api/v1/accounts/" + account + "/statistics/summary?currency=UAH", "transaction"},
                {"/api/v1/transactions/abc", "transaction"},
                {"/api/v1/transfers/" + UUID.randomUUID(), "transfer"},
                {"/api/v1/transfers?status=COMPLETED", "transfer"},
                {"/api/v1/fraud/checks?decision=REVIEW", "fraud"},
                {"/api/v1/fraud/blocklist", "fraud"}};
        for (String[] routeCase : cases) {
            ACCOUNT.reset();
            TRANSFER.reset();
            TRANSACTION.reset();
            FRAUD.reset();
            client.get().uri(routeCase[0]).header(HttpHeaders.AUTHORIZATION, CLIENT1).exchange()
                    .expectStatus().isOk()
                    .expectBody().jsonPath("$.service").isEqualTo(routeCase[1]);
            StubService target = switch (routeCase[1]) {
                case "account" -> ACCOUNT;
                case "transfer" -> TRANSFER;
                case "fraud" -> FRAUD;
                default -> TRANSACTION;
            };
            expectRoutedTo(target, "GET", routeCase[0]);
        }
    }

    @Test
    void bearerToken_isPassedToService_unchanged_andInternalHeadersAreStripped() {
        client.post().uri("/api/v1/transfers")
                .header(HttpHeaders.AUTHORIZATION, CLIENT1)
                .header(HttpHeaders.COOKIE, "BANK_SESSION=abc")
                .header("Idempotency-Key", "k-1")
                .contentType(MediaType.APPLICATION_JSON).bodyValue("{}")
                .exchange()
                .expectStatus().isOk();

        StubService.Recorded recorded = TRANSFER.last();
        assertThat(recorded.header("Authorization")).isEqualTo(CLIENT1);
        assertThat(recorded.header("Idempotency-Key")).isEqualTo("k-1");
        assertThat(recorded.header("Cookie")).as("session cookie is gateway-internal").isNull();
        assertThat(recorded.header("X-Request-Id")).isNotBlank();
    }

    // ---------- authentication ----------

    @Test
    void api_withoutToken_returns401ProblemDetail_andNeverReachesService() {
        client.get().uri("/api/v1/accounts").exchange()
                .expectStatus().isUnauthorized()
                .expectHeader().valueMatches(HttpHeaders.WWW_AUTHENTICATE, "Bearer.*")
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
                .expectBody().jsonPath("$.status").isEqualTo(401).jsonPath("$.title").isEqualTo("Unauthorized");
        client.get().uri("/api/v1/accounts").header(HttpHeaders.AUTHORIZATION, "Bearer not-a-jwt").exchange()
                .expectStatus().isUnauthorized();
        assertThat(ACCOUNT.requests()).isEmpty();
    }

    @Test
    void browser_withoutSession_isRedirectedToKeycloakLogin_withPkce() {
        client.get().uri("/").exchange()
                .expectStatus().isFound()
                .expectHeader().valueEquals(HttpHeaders.LOCATION, "/oauth2/authorization/keycloak");

        client.get().uri("/oauth2/authorization/keycloak").exchange()
                .expectStatus().isFound()
                .expectHeader().value(HttpHeaders.LOCATION, location -> assertThat(location)
                        .startsWith("http://localhost:8180/realms/bank/protocol/openid-connect/auth?")
                        .contains("client_id=bank-gateway", "response_type=code", "scope=openid",
                                "code_challenge=", "code_challenge_method=S256"));
    }

    @Test
    void session_tokenRelay_sendsAccessTokenFromSession_toService() {
        sessionClient() // a browser request: session only, no Authorization header
                .get().uri("/api/v1/accounts").exchange()
                .expectStatus().isOk();

        // mockOAuth2Login puts an authorised keycloak client with access token "access-token" into the session
        assertThat(ACCOUNT.last().header("Authorization")).isEqualTo("Bearer access-token");
    }

    @Test
    void session_unsafeRequests_requireCsrfToken_bearerRequestsDoNot() {
        sessionClient()
                .post().uri("/api/v1/transfers").contentType(MediaType.APPLICATION_JSON).bodyValue("{}")
                .exchange()
                .expectStatus().isForbidden()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON);
        assertThat(TRANSFER.requests()).isEmpty();

        sessionClient().mutateWith(csrf())
                .post().uri("/api/v1/transfers").contentType(MediaType.APPLICATION_JSON).bodyValue("{}")
                .exchange()
                .expectStatus().isOk();
        client.post().uri("/api/v1/transfers").header(HttpHeaders.AUTHORIZATION, bearer(UUID.randomUUID().toString(), "CLIENT"))
                .contentType(MediaType.APPLICATION_JSON).bodyValue("{}")
                .exchange()
                .expectStatus().isOk();
        assertThat(TRANSFER.requests()).hasSize(2);
    }

    /**
     * A user with a BFF cookie session: OAuth2 login via the keycloak registration, tokens in the authorised client.
     */
    private WebTestClient sessionClient() {
        ClientRegistration keycloak = registrations.findByRegistrationId("keycloak").block();
        return client.mutateWith(mockOAuth2Login().clientRegistration(keycloak)
                .attributes(attributes -> attributes.put("sub", "11111111-1111-1111-1111-111111111111")));
    }

    // ---------- CORS ----------

    @Test
    void cors_preflight_allowsConfiguredOrigin_only() {
        client.options().uri("/api/v1/transfers")
                .header(HttpHeaders.ORIGIN, "http://localhost:5173")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "Authorization,Content-Type,Idempotency-Key")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "http://localhost:5173")
                .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");

        client.options().uri("/api/v1/transfers")
                .header(HttpHeaders.ORIGIN, "https://evil.example")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .exchange()
                .expectStatus().isForbidden()
                .expectHeader().doesNotExist(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN);
        assertThat(TRANSFER.requests()).as("preflight is answered by the gateway").isEmpty();
    }

    @Test
    void cors_actualResponse_hasSingleAllowOriginHeader() {
        client.get().uri("/api/v1/accounts").header(HttpHeaders.ORIGIN, "http://localhost:3000")
                .header(HttpHeaders.AUTHORIZATION, CLIENT1).exchange()
                .expectStatus().isOk()
                .expectHeader().values(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN,
                        values -> assertThat(values).containsExactly("http://localhost:3000"));
    }

    // ---------- X-Request-Id ----------

    @Test
    void requestId_isKeptWhenValid_generatedOtherwise_andSentBoth_ways() {
        client.get().uri("/api/v1/accounts").header(HttpHeaders.AUTHORIZATION, CLIENT1)
                .header("X-Request-Id", "req-12345678").exchange()
                .expectHeader().values("X-Request-Id",
                        values -> assertThat(values).containsExactly("req-12345678")); // no duplicate from the service
        assertThat(ACCOUNT.last().header("X-Request-Id")).isEqualTo("req-12345678");

        client.get().uri("/api/v1/accounts").header(HttpHeaders.AUTHORIZATION, CLIENT1)
                .header("X-Request-Id", "bad id with spaces").exchange()
                .expectHeader().value("X-Request-Id", id -> assertThat(id).matches("[0-9a-f-]{36}"));

        client.get().uri("/api/v1/accounts").exchange() // answered by the gateway without calling the service
                .expectStatus().isUnauthorized()
                .expectHeader().exists("X-Request-Id");
    }

    // ---------- rate limiting ----------

    @Test
    void sagaVersionEndpoints_v2AndV3_reachTransferServiceWithTheSamePath() {
        for (String path : new String[]{"/api/v2/transfers", "/api/v3/transfers"}) {
            TRANSFER.reset();
            client.post().uri(path).header(HttpHeaders.AUTHORIZATION, bearer(UUID.randomUUID().toString(), "CLIENT"))
                    .contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
                    .expectStatus().isOk();
            expectRoutedTo(TRANSFER, "POST", path);
        }
    }

    @Test
    void transferCreation_isRateLimitedPerUser_withSeparateBucketFromReads() {
        double limitedBefore = meters.counter("bank.gateway.rate.limited", "route", "transfer-create").count();
        String user = bearer(UUID.randomUUID().toString(), "CLIENT");
        for (int attempt = 0; attempt < 3; attempt++) {
            client.post().uri("/api/v1/transfers").header(HttpHeaders.AUTHORIZATION, user)
                    .contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
                    .expectStatus().isOk();
        }
        client.post().uri("/api/v1/transfers").header(HttpHeaders.AUTHORIZATION, user)
                .contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
                .expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS)
                .expectHeader().valueEquals("X-RateLimit-Remaining", "0")
                .expectHeader().valueEquals("X-RateLimit-Burst-Capacity", "3")
                .expectHeader().valueEquals(HttpHeaders.RETRY_AFTER, "1")
                .expectHeader().contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .expectHeader().exists("X-Request-Id")
                .expectBody()
                .jsonPath("$.status").isEqualTo(429)
                .jsonPath("$.title").isEqualTo("Too Many Requests")
                .jsonPath("$.instance").isEqualTo("/api/v1/transfers");
        assertThat(TRANSFER.requests()).hasSize(3);
        assertThat(meters.counter("bank.gateway.rate.limited", "route", "transfer-create").count())
                .isEqualTo(limitedBefore + 1);

        client.get().uri("/api/v1/transfers").header(HttpHeaders.AUTHORIZATION, user).exchange()
                .expectStatus().isOk();                                    // reads use a separate bucket
        client.post().uri("/api/v1/transfers").header(HttpHeaders.AUTHORIZATION, bearer(UUID.randomUUID().toString(), "CLIENT"))
                .contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
                .expectStatus().isOk();                                    // another user is unaffected
    }

    // ---------- management endpoints ----------

    @Test
    void actuator_healthIsPublic_restRequiresAdmin() {
        client.get().uri("/actuator/health").exchange().expectStatus().isOk()
                .expectBody().jsonPath("$.status").isEqualTo("UP");
        client.get().uri("/actuator/circuitbreakers").exchange().expectStatus().isUnauthorized();
        client.get().uri("/actuator/circuitbreakers").header(HttpHeaders.AUTHORIZATION, CLIENT1).exchange()
                .expectStatus().isForbidden();
        client.get().uri("/actuator/circuitbreakers")
                .header(HttpHeaders.AUTHORIZATION, bearer("admin", "OPERATOR", "ADMIN")).exchange()
                .expectStatus().isOk();
    }

    @Test
    void serviceApiDocs_areProxiedWithoutAuthentication() {
        client.get().uri("/docs/transfers").exchange().expectStatus().isOk();
        expectRoutedTo(TRANSFER, "GET", "/v3/api-docs");
        client.get().uri("/docs/accounts/v2").exchange().expectStatus().isOk();
        expectRoutedTo(ACCOUNT, "GET", "/v3/api-docs/v2");
    }
}
