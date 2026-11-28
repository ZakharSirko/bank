package ua.edu.transfer.transfers;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * End-to-end saga tests: HTTP -> outbox -> Kafka -> participant simulator -> Kafka -> orchestrator -> PostgreSQL.
 * The cents of the amount pick the scenario (see ParticipantSimulator). Timeouts are cut to seconds.
 */
@SpringBootTest(properties = {
        "transfer.saga.step-timeout=1s",
        "transfer.saga.max-attempts=2",
        "transfer.saga.max-backoff=3s",
        "transfer.saga.scan-interval-ms=200",
        "outbox.publisher.poll-interval-ms=100"})
@ActiveProfiles("simulator")
@AutoConfigureMockMvc
@Testcontainers
class TransferSagaKafkaIntegrationTest {

    private static final Duration LONG = Duration.ofSeconds(60);

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Autowired WebApplicationContext context;
    MockMvc mvc;

    /**
     * Transfers are created by a client: every request comes from CLIENT1, operator decisions explicitly from operator().
     */
    @BeforeEach
    void authenticate() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity())
                .defaultRequest(get("/").with(TestJwt.client(TestJwt.CLIENT1))).build();
    }
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE processed_messages, outbox_events, transfer_history, transfers CASCADE");
    }

    private String submit(String amount) throws Exception {
        String body = mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", UUID.randomUUID().toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"sourceAccountId":"%s","destinationAccountId":"%s",
                                 "amount":{"value":%s,"currency":"UAH"}}
                                """.formatted(UUID.randomUUID(), UUID.randomUUID(), amount)))
                .andExpect(status().isAccepted()).andReturn().getResponse().getContentAsString();
        return JsonPath.read(body, "$.id");
    }

    private String statusOf(String id) throws Exception {
        String body = mvc.perform(get("/api/v1/transfers/{id}", id)).andReturn().getResponse().getContentAsString();
        return JsonPath.read(body, "$.status");
    }

    private void awaitStatus(String id, String expected) {
        await().atMost(LONG).pollInterval(Duration.ofMillis(300))
                .untilAsserted(() -> assertEquals(expected, statusOf(id)));
    }

    private List<String> trail(String id) throws Exception {
        String body = mvc.perform(get("/api/v1/transfers/{id}/history", id)).andReturn().getResponse().getContentAsString();
        return JsonPath.read(body, "$[*].to");
    }

    @Test
    void happyPath_completesThroughKafka() throws Exception {
        String id = submit("1000.00");

        awaitStatus(id, "COMPLETED");
        assertEquals(List.of("FRAUD_CHECK", "RESERVING", "CREDITING", "COMPLETING", "COMPLETED"), trail(id));
    }

    @Test
    void creditFailure_isCompensated() throws Exception {
        String id = submit("1000.13");

        awaitStatus(id, "FAILED");
        assertEquals(List.of("FRAUD_CHECK", "RESERVING", "CREDITING", "COMPENSATING", "FAILED"), trail(id));
    }

    @Test
    void insufficientFunds_isRejectedWithoutCompensation() throws Exception {
        String id = submit("1000.14");

        awaitStatus(id, "REJECTED");
        assertEquals(List.of("FRAUD_CHECK", "RESERVING", "REJECTED"), trail(id));
    }

    @Test
    void fraudRejection_isRejected() throws Exception {
        String id = submit("1000.16");

        awaitStatus(id, "REJECTED");
        assertEquals(List.of("FRAUD_CHECK", "REJECTED"), trail(id));
    }

    @Test
    void fraudReview_waitsForOperator_thenCompletes() throws Exception {
        String id = submit("1000.15");

        awaitStatus(id, "MANUAL_REVIEW");
        mvc.perform(post("/api/v1/transfers/{id}/review", id).with(TestJwt.operator())
                        .contentType(MediaType.APPLICATION_JSON).content("{\"decision\":\"APPROVE\"}"))
                .andExpect(status().isOk());

        awaitStatus(id, "COMPLETED");
        assertEquals(List.of("FRAUD_CHECK", "MANUAL_REVIEW", "RESERVING", "CREDITING", "COMPLETING", "COMPLETED"),
                trail(id));
    }

    @Test
    void duplicateDeliveries_doNotApplyTransitionsTwice() throws Exception {
        String id = submit("1000.17"); // every participant reply arrives twice with the same eventId

        awaitStatus(id, "COMPLETED");
        // let the duplicates arrive: wait a little and make sure nothing changed
        Thread.sleep(2000);
        assertEquals("COMPLETED", statusOf(id));
        assertEquals(List.of("FRAUD_CHECK", "RESERVING", "CREDITING", "COMPLETING", "COMPLETED"), trail(id));
    }

    @Test
    void silentParticipant_triggersRetries_thenOperatorEscalation() throws Exception {
        String id = submit("1000.18"); // CreditBeneficiary gets no reply

        awaitStatus(id, "ACTION_REQUIRED");
        assertEquals(List.of("FRAUD_CHECK", "RESERVING", "CREDITING", "ACTION_REQUIRED"), trail(id));

        Integer sent = jdbc.queryForObject(
                "SELECT count(*) FROM outbox_events WHERE event_type = 'CreditBeneficiary'", Integer.class);
        assertEquals(3, sent, "first send + 2 retries");
    }
}
