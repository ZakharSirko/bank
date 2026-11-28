package ua.edu.transfer.gateway;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.springSecurity;
import static ua.edu.transfer.gateway.TestTokens.bearer;

/** Redis unavailable: the rate limiter fails open and Bearer requests pass (no sessions needed). */
@SpringBootTest(properties = {
        "spring.data.redis.host=localhost", "spring.data.redis.port=1",
        "spring.data.redis.connect-timeout=300ms", "spring.data.redis.timeout=300ms",
        "gateway.rate-limits.transfer-create.replenish-rate=1",
        "gateway.rate-limits.transfer-create.burst-capacity=1"})
@Import(TestTokens.class)
class GatewayRedisDownTest {

    static final StubService TRANSFER = StubService.start("transfer");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("gateway.services.transfer", () -> TRANSFER.uri().toString());
    }

    @Autowired ApplicationContext context;

    @Test
    void rateLimiterFailsOpen_bearerRequestsStillServed() {
        WebTestClient client = WebTestClient.bindToApplicationContext(context).apply(springSecurity())
                .configureClient().baseUrl("http://localhost:8088").responseTimeout(Duration.ofSeconds(20)).build();
        String user = bearer(UUID.randomUUID().toString(), "CLIENT");

        for (int attempt = 0; attempt < 3; attempt++) { // burst = 1, but without Redis no limit applies
            client.post().uri("/api/v1/transfers").header(HttpHeaders.AUTHORIZATION, user)
                    .contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
                    .expectStatus().isOk();
        }
        assertThat(TRANSFER.requests()).hasSize(3);
    }
}
