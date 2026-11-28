package ua.edu.transfer.gateway;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;

import static ua.edu.transfer.gateway.TestTokens.bearer;

/**
 * The internal management port (Prometheus scrapes it without a token): reads are open there, writes such as
 * POST /actuator/gateway/refresh need ADMIN as on the main port, and the main port keeps /actuator behind ADMIN.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(TestTokens.class)
@Testcontainers
class GatewayManagementPortTest {

    static final int MANAGEMENT_PORT = freePort();

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("management.server.port", () -> MANAGEMENT_PORT);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @LocalServerPort int mainPort;

    @Test
    void managementPort_allowsAnonymousReads() {
        client(MANAGEMENT_PORT).get().uri("/actuator/metrics").exchange().expectStatus().isOk();
    }

    @Test
    void managementPort_writesNeedAdmin() {
        // anonymous: refused (CSRF answers first for a request without a token)
        client(MANAGEMENT_PORT).post().uri("/actuator/gateway/refresh").exchange().expectStatus()
                .value(status -> org.assertj.core.api.Assertions.assertThat(status).isIn(401, 403));
        client(MANAGEMENT_PORT).post().uri("/actuator/gateway/refresh")
                .header(HttpHeaders.AUTHORIZATION, bearer("33333333-3333-3333-3333-333333333333", "CLIENT"))
                .exchange().expectStatus().isForbidden();
        client(MANAGEMENT_PORT).post().uri("/actuator/gateway/refresh")
                .header(HttpHeaders.AUTHORIZATION, bearer("44444444-4444-4444-4444-444444444444", "ADMIN"))
                .exchange().expectStatus().is2xxSuccessful();
    }

    @Test
    void mainPort_actuatorNeedsAdmin_evenForReads() {
        client(mainPort).get().uri("/actuator/metrics").exchange().expectStatus().isUnauthorized();
    }

    private static WebTestClient client(int port) {
        return WebTestClient.bindToServer().baseUrl("http://localhost:" + port).build();
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
    }
}
