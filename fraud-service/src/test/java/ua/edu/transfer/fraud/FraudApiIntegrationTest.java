package ua.edu.transfer.fraud;

import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.fraud.domain.CurrencyCode;
import ua.edu.transfer.fraud.domain.Decision;
import ua.edu.transfer.fraud.domain.FraudCheck;
import ua.edu.transfer.fraud.repository.FraudCheckRepository;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static ua.edu.transfer.fraud.TestJwt.*;

/** REST антифроду: перевірки бачать лише працівники банку, чорний список змінює лише ADMIN. */
@SpringBootTest(properties = {"app.kafka.listeners.enabled=false", "outbox.publisher.enabled=false",
        "spring.kafka.admin.auto-create=false"})
@AutoConfigureMockMvc
@Testcontainers
class FraudApiIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired MockMvc mvc;
    @Autowired FraudCheckRepository checks;
    @Autowired JdbcTemplate jdbc;

    UUID reviewed;

    @BeforeEach
    void seed() {
        jdbc.execute("TRUNCATE fraud_checks, blocked_accounts");
        reviewed = UUID.randomUUID();
        checks.save(new FraudCheck(reviewed, UUID.randomUUID(), CLIENT1, CLIENT1, UUID.randomUUID(), UUID.randomUUID(),
                new BigDecimal("60000.0000"), CurrencyCode.UAH, 90, Decision.REVIEW, "LARGE_AMOUNT:60,NEW_RECIPIENT:30",
                Instant.parse("2026-10-24T09:00:00Z")));
        checks.save(new FraudCheck(UUID.randomUUID(), UUID.randomUUID(), CLIENT2, CLIENT2, UUID.randomUUID(), UUID.randomUUID(),
                new BigDecimal("10.0000"), CurrencyCode.UAH, 0, Decision.APPROVE, "", Instant.parse("2026-10-24T09:01:00Z")));
    }

    @Test
    void withoutToken_returns401ProblemDetail() throws Exception {
        mvc.perform(get("/api/v1/fraud/checks"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", containsString("Bearer")))
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"));
    }

    @Test
    void clients_cannotSeeChecksOrBlocklist() throws Exception {
        mvc.perform(get("/api/v1/fraud/checks/{id}", reviewed).with(client(CLIENT1))).andExpect(status().isForbidden());
        mvc.perform(get("/api/v1/fraud/checks").with(client(CLIENT1))).andExpect(status().isForbidden());
        mvc.perform(get("/api/v1/fraud/blocklist").with(client(CLIENT1)))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.title").value("Forbidden"));
    }

    @Test
    void operator_seesCheckWithScoreRulesAndReason() throws Exception {
        mvc.perform(get("/api/v1/fraud/checks/{id}", reviewed).with(operator()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.decision").value("REVIEW"))
                .andExpect(jsonPath("$.score").value(90))
                .andExpect(jsonPath("$.rules[0].code").value("LARGE_AMOUNT"))
                .andExpect(jsonPath("$.rules[0].weight").value(60))
                .andExpect(jsonPath("$.rules[1].code").value("NEW_RECIPIENT"))
                .andExpect(jsonPath("$.reason").value("FRAUD_REVIEW:LARGE_AMOUNT,NEW_RECIPIENT;score=90"));
        mvc.perform(get("/api/v1/fraud/checks/{id}", UUID.randomUUID()).with(operator()))
                .andExpect(status().isNotFound());
    }

    @Test
    void operator_filtersAndPagesChecks() throws Exception {
        mvc.perform(get("/api/v1/fraud/checks").with(operator()))
                .andExpect(jsonPath("$.totalElements").value(2))
                .andExpect(jsonPath("$.content[0].decision").value("APPROVE")); // новіші спершу
        mvc.perform(get("/api/v1/fraud/checks?decision=REVIEW").with(operator()))
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].transferId").value(reviewed.toString()));
        mvc.perform(get("/api/v1/fraud/checks?initiatorId={i}&size=1&sort=score,desc", CLIENT1).with(operator()))
                .andExpect(jsonPath("$.content.length()").value(1))
                .andExpect(jsonPath("$.content[0].score").value(90));
        mvc.perform(get("/api/v1/fraud/checks?sort=initiatorKey,asc").with(operator()))
                .andExpect(status().isBadRequest());
    }

    @Test
    void onlyAdmin_managesBlocklist() throws Exception {
        UUID account = UUID.randomUUID();
        String body = "{\"accountId\":\"%s\",\"reason\":\"money mule\"}".formatted(account);

        mvc.perform(post("/api/v1/fraud/blocklist").with(operator()).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isForbidden());
        mvc.perform(post("/api/v1/fraud/blocklist").with(admin()).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.accountId").value(account.toString()))
                .andExpect(jsonPath("$.addedBy").value(ADMIN.toString()));
        mvc.perform(post("/api/v1/fraud/blocklist").with(admin()).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isConflict());
        mvc.perform(get("/api/v1/fraud/blocklist").with(operator()))
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].reason").value("money mule"));

        mvc.perform(delete("/api/v1/fraud/blocklist/{a}", account).with(operator())).andExpect(status().isForbidden());
        mvc.perform(delete("/api/v1/fraud/blocklist/{a}", account).with(admin())).andExpect(status().isNoContent());
        mvc.perform(delete("/api/v1/fraud/blocklist/{a}", account).with(admin())).andExpect(status().isNoContent());
        mvc.perform(get("/api/v1/fraud/blocklist").with(operator())).andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void blocklistRequest_isValidated() throws Exception {
        mvc.perform(post("/api/v1/fraud/blocklist").with(admin()).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"accountId\":\"%s\"}".formatted(UUID.randomUUID())))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.reason").exists());
    }

    /** Таблиці, рядки яких оновлюються одразу після вставки, мають запас місця на сторінці (V5__fillfactor.sql). */
    @Test
    void hotTables_haveRoomForSamePageUpdates() {
        for (String table : new String[]{"outbox_events"}) {
            String options = jdbc.queryForObject("SELECT array_to_string(reloptions, ',') FROM pg_class WHERE relname = ?",
                    String.class, table);
            assertTrue(options != null && options.contains("fillfactor=70"), table + ": " + options);
        }
    }
}
