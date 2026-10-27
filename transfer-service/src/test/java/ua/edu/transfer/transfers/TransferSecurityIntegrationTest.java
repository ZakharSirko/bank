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
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.transfers.saga.SagaMessageType;
import ua.edu.transfer.transfers.saga.TransferSagaService;

import java.util.UUID;

import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static ua.edu.transfer.transfers.TestJwt.*;

/** transfer-service access matrix and how the initiator reaches the saga commands. No Kafka needed. */
@SpringBootTest(properties = {
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"})
@AutoConfigureMockMvc
@Testcontainers
class TransferSecurityIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired MockMvc mvc;
    @Autowired JdbcTemplate jdbc;
    @Autowired TransferSagaService saga;

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE processed_messages, outbox_events, transfer_history, transfers CASCADE");
    }

    private String submit(RequestPostProcessor user, String key) throws Exception {
        String body = mvc.perform(post("/api/v1/transfers").with(user).header("Idempotency-Key", key)
                        .contentType(MediaType.APPLICATION_JSON).content("""
                                {"sourceAccountId":"%s","destinationAccountId":"%s",
                                 "amount":{"value":100.00,"currency":"UAH"}}
                                """.formatted(UUID.randomUUID(), UUID.randomUUID())))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();
        return JsonPath.read(body, "$.id");
    }

    @Test
    void withoutToken_returns401_problemDetail() throws Exception {
        mvc.perform(get("/api/v1/transfers"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", containsString("Bearer")))
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.status").value(401));
    }

    @Test
    void manualResolution_isForOperatorsOnly_andRequiresComment() throws Exception {
        String body = "{\"action\":\"ROLLBACK\",\"comment\":\"reconciled\"}";
        UUID any = UUID.randomUUID();
        mvc.perform(post("/api/v1/transfers/{id}/resolution", any).with(client(CLIENT1))
                .contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isForbidden());
        mvc.perform(post("/api/v1/transfers/{id}/resolution", any).with(operator())
                .contentType(MediaType.APPLICATION_JSON).content("{\"action\":\"ROLLBACK\"}")).andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/transfers/{id}/resolution", any).with(operator())
                .contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isNotFound());
        mvc.perform(get("/api/v1/transfers/{id}/resolutions", any).with(client(CLIENT1))).andExpect(status().isForbidden());
        mvc.perform(get("/api/v1/transfers/{id}/resolutions", any).with(admin())).andExpect(status().isOk());
    }

    @Test
    void actuator_onApplicationPort_onlyHealthIsPublic() throws Exception {
        mvc.perform(get("/actuator/health")).andExpect(status().isOk());
        mvc.perform(get("/actuator/health/readiness")).andExpect(status().isOk());
        mvc.perform(get("/actuator/prometheus")).andExpect(status().isUnauthorized());
        mvc.perform(get("/actuator/prometheus").with(client(CLIENT1))).andExpect(status().isForbidden());
        // the Prometheus registry is off in Spring Boot tests, so the metric is read via /actuator/metrics
        mvc.perform(get("/actuator/metrics/bank.outbox.pending").with(admin())).andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("bank.outbox.pending"));
    }

    @Test
    void onlyClientsCreateTransfers() throws Exception {
        mvc.perform(post("/api/v1/transfers").with(operator()).header("Idempotency-Key", "op")
                        .contentType(MediaType.APPLICATION_JSON).content("""
                                {"sourceAccountId":"%s","destinationAccountId":"%s",
                                 "amount":{"value":1.00,"currency":"UAH"}}
                                """.formatted(UUID.randomUUID(), UUID.randomUUID())))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.title").value("Forbidden"));
    }

    @Test
    void clientSeesOnlyOwnTransfers_operatorSeesAll() throws Exception {
        String own = submit(client(CLIENT1), "k1");
        submit(client(CLIENT2), "k2");

        mvc.perform(get("/api/v1/transfers/{id}", own).with(client(CLIENT1)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.initiatorId").value(CLIENT1.toString()));
        mvc.perform(get("/api/v1/transfers/{id}", own).with(client(CLIENT2))).andExpect(status().isForbidden());
        mvc.perform(get("/api/v1/transfers/{id}/history", own).with(client(CLIENT2))).andExpect(status().isForbidden());

        mvc.perform(get("/api/v1/transfers").with(client(CLIENT1))).andExpect(jsonPath("$.totalElements").value(1));
        mvc.perform(get("/api/v1/transfers").with(client(CLIENT2))).andExpect(jsonPath("$.totalElements").value(1));
        mvc.perform(get("/api/v1/transfers").with(operator())).andExpect(jsonPath("$.totalElements").value(2));
        mvc.perform(get("/api/v1/transfers/{id}", own).with(operator())).andExpect(status().isOk());
    }

    @Test
    void idempotencyKey_isScopedPerUser_soForeignTransferIsNeverReplayed() throws Exception {
        String first = submit(client(CLIENT1), "same-key");
        String second = submit(client(CLIENT2), "same-key"); // 202, not 200 with someone else's transfer

        assertNotEquals(first, second);
    }

    @Test
    void review_isForOperatorsOnly() throws Exception {
        String id = submit(client(CLIENT1), "r1");
        String approve = "{\"decision\":\"APPROVE\"}";

        mvc.perform(post("/api/v1/transfers/{id}/review", id).with(client(CLIENT1))
                .contentType(MediaType.APPLICATION_JSON).content(approve)).andExpect(status().isForbidden());
        mvc.perform(post("/api/v1/transfers/{id}/review", id).with(operator())
                        .contentType(MediaType.APPLICATION_JSON).content(approve))
                .andExpect(status().isConflict()); // access granted, but the transfer is not in MANUAL_REVIEW
    }

    @Test
    void initiator_travelsWithAccountCommands_forOwnershipCheckInAccountService() throws Exception {
        String id = submit(client(CLIENT1), "cmd");
        saga.handle(UUID.randomUUID(), UUID.fromString(id), SagaMessageType.FRAUD_APPROVED, null);

        String reserve = jdbc.queryForObject(
                "SELECT payload FROM outbox_events WHERE event_type = 'ReserveFunds'", String.class);
        assertEquals(CLIENT1.toString(), JsonPath.read(reserve, "$.initiatorId"));
    }
}
