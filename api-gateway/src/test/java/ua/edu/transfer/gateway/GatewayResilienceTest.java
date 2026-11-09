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
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.springSecurity;
import static ua.edu.transfer.gateway.TestTokens.bearer;

/**
 * Circuit breaker and retry. Thresholds are lowered so the breaker opens after a few requests; the timeout is 1 s. Each
 * scenario uses its own service: the breakers are independent (one per service).
 */
@SpringBootTest(properties = {
        "resilience4j.timelimiter.configs.default.timeout-duration=1s",
        "resilience4j.circuitbreaker.configs.default.sliding-window-size=4",
        "resilience4j.circuitbreaker.configs.default.minimum-number-of-calls=4",
        "resilience4j.circuitbreaker.configs.default.wait-duration-in-open-state=60s"})
@Import(TestTokens.class)
@Testcontainers
class GatewayResilienceTest {

    static final StubService ACCOUNT = StubService.start("account");
    static final StubService TRANSFER = StubService.start("transfer");
    static final int CLOSED_PORT = freePort();

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("gateway.services.account", () -> ACCOUNT.uri().toString());
        registry.add("gateway.services.transfer", () -> TRANSFER.uri().toString());
        registry.add("gateway.services.transaction", () -> "http://127.0.0.1:" + CLOSED_PORT); // nobody listening
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    static final String USER = bearer("22222222-2222-2222-2222-222222222222", "CLIENT");
    static final String ADMIN = bearer("44444444-4444-4444-4444-444444444444", "OPERATOR", "ADMIN");

    @Autowired ApplicationContext context;
    WebTestClient client;

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToApplicationContext(context).apply(springSecurity()).configureClient().baseUrl("http://localhost:8088")
                .responseTimeout(Duration.ofSeconds(20)).build();
        ACCOUNT.reset();
        TRANSFER.reset();
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException exception) {
            throw new IllegalStateException(exception);
        }
    }

    @Test
    void unavailableService_gives503ProblemDetail_withRetryAfter() {
        client.get().uri("/api/v1/transactions/x").header(HttpHeaders.AUTHORIZATION, USER).exchange()
                .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
                .expectHeader().valueEquals(HttpHeaders.RETRY_AFTER, "15")
                .expectBody()
                .jsonPath("$.status").isEqualTo(503)
                .jsonPath("$.service").isEqualTo("transaction-service");
    }

    @Test
    void slowService_gives504_andPostIsNotRetried() {
        ACCOUNT.respond(request -> new StubService.Reply(200, "{}", 2_500));

        long start = System.nanoTime();
        client.post().uri("/api/v1/accounts").header(HttpHeaders.AUTHORIZATION, USER)
                .contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
                .expectStatus().isEqualTo(HttpStatus.GATEWAY_TIMEOUT)
                .expectBody().jsonPath("$.title").isEqualTo("Gateway Timeout");
        long millis = (System.nanoTime() - start) / 1_000_000;

        assertThat(millis).as("client waits for the TimeLimiter, not for the slow service").isLessThan(2_400);
        assertThat(ACCOUNT.requests()).as("POST must not be retried").hasSize(1);
    }

    @Test
    void get_isRetriedOnTransient503_andSucceeds() {
        AtomicInteger calls = new AtomicInteger();
        ACCOUNT.respond(request -> calls.incrementAndGet() == 1
                ? new StubService.Reply(503, "", 0)
                : StubService.Reply.ok("{\"service\":\"account\"}"));

        client.get().uri("/api/v1/accounts").header(HttpHeaders.AUTHORIZATION, USER).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.service").isEqualTo("account");
        assertThat(ACCOUNT.requests()).hasSize(2);
    }

    @Test
    void failingService_opensCircuit_thenRequestsAreRejectedWithoutReachingIt() {
        TRANSFER.respond(request -> new StubService.Reply(503, "", 0));

        for (int attempt = 0; attempt < 4; attempt++) { // POST: no retry, each request is one call and one error
            client.post().uri("/api/v1/transfers").header(HttpHeaders.AUTHORIZATION, USER)
                    .contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
                    .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        }
        int reached = TRANSFER.requests().size();

        client.get().uri("/api/v1/transfers/x").header(HttpHeaders.AUTHORIZATION, USER).exchange()
                .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                .expectBody().jsonPath("$.detail").value(detail -> assertThat((String) detail).contains("circuit breaker is open"));
        assertThat(TRANSFER.requests()).as("open circuit short-circuits calls").hasSize(reached);

        client.get().uri("/actuator/circuitbreakers").header(HttpHeaders.AUTHORIZATION, ADMIN).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.circuitBreakers.transfer-service.state").isEqualTo("OPEN");
    }

    /** Sharded account-db: a 503 of account-service means one shard is down; the other shards' accounts must stay reachable. */
    @Test
    void account503_shardUnavailable_passesThrough_andDoesNotOpenTheAccountBreaker() {
        ACCOUNT.respond(request -> new StubService.Reply(503,
                "{\"title\":\"Shard unavailable\",\"status\":503,\"shard\":1}", 0));

        for (int attempt = 0; attempt < 6; attempt++) {
            client.post().uri("/api/v1/accounts").header(HttpHeaders.AUTHORIZATION, USER)
                    .contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
                    .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                    .expectBody().jsonPath("$.title").isEqualTo("Shard unavailable");
        }
        assertThat(ACCOUNT.requests()).as("every request reached account-service").hasSize(6);
        client.get().uri("/actuator/circuitbreakers").header(HttpHeaders.AUTHORIZATION, ADMIN).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.circuitBreakers.account-service.state").isEqualTo("CLOSED");
    }

    @Test
    void clientErrors_passThrough_unchanged() {
        ACCOUNT.respond(request -> new StubService.Reply(404, "{\"title\":\"Account not found\"}", 0));

        client.get().uri("/api/v1/accounts/42").header(HttpHeaders.AUTHORIZATION, USER).exchange()
                .expectStatus().isNotFound()
                .expectBody().jsonPath("$.title").isEqualTo("Account not found");
    }
}
