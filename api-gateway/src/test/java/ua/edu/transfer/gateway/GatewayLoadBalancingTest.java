package ua.edu.transfer.gateway;

import org.junit.jupiter.api.BeforeEach;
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
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.springSecurity;
import static ua.edu.transfer.gateway.TestTokens.bearer;

/**
 * Two replicas of a service behind an lb:// URI (docker-compose.scale.yml): the gateway spreads requests round-robin over
 * the static instance list, for reads and for transfer creation alike.
 */
@SpringBootTest
@Import(TestTokens.class)
@Testcontainers
class GatewayLoadBalancingTest {

    static final StubService REPLICA_1 = StubService.start("transfer-1");
    static final StubService REPLICA_2 = StubService.start("transfer-2");
    static final StubService ACCOUNT = StubService.start("account");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("gateway.services.transfer", () -> "lb://transfer");
        registry.add("spring.cloud.discovery.client.simple.instances.transfer[0].uri", () -> REPLICA_1.uri().toString());
        registry.add("spring.cloud.discovery.client.simple.instances.transfer[1].uri", () -> REPLICA_2.uri().toString());
        registry.add("gateway.services.account", () -> ACCOUNT.uri().toString());
        // several requests per second from one user: the creation limit must not interfere
        registry.add("gateway.rate-limits.transfer-create.replenish-rate", () -> "1000");
        registry.add("gateway.rate-limits.transfer-create.burst-capacity", () -> "1000");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    static final String USER = bearer("22222222-2222-2222-2222-222222222222", "CLIENT");

    @Autowired ApplicationContext context;
    WebTestClient client;

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToApplicationContext(context).apply(springSecurity()).configureClient().baseUrl("http://localhost:8088")
                .responseTimeout(Duration.ofSeconds(20)).build();
        REPLICA_1.reset();
        REPLICA_2.reset();
    }

    @Test
    void lbUri_spreadsRequestsOverBothReplicas() {
        for (int request = 0; request < 10; request++) {
            client.get().uri("/api/v1/transfers/" + request).header(HttpHeaders.AUTHORIZATION, USER).exchange()
                    .expectStatus().isOk();
            client.post().uri("/api/v1/transfers").header(HttpHeaders.AUTHORIZATION, USER)
                    .contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
                    .expectStatus().isOk();
        }
        int first = REPLICA_1.requests().size();
        int second = REPLICA_2.requests().size();
        assertThat(first + second).as("every request reaches exactly one replica").isEqualTo(20);
        assertThat(first).as("round-robin: both replicas share the load").isBetween(8, 12);
    }

    @Test
    void plainHttpUri_isNotBalanced() {
        client.get().uri("/api/v1/accounts").header(HttpHeaders.AUTHORIZATION, USER).exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.service").isEqualTo("account");
    }
}
