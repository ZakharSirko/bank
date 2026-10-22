package ua.edu.transfer.history;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.history.repository.TransactionRepository;

import java.util.UUID;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static ua.edu.transfer.history.TestJwt.*;

/** Матриця доступу до історії: клієнт бачить лише рахунки, власником яких його вказала подія account-service. */
@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false", "spring.kafka.admin.auto-create=false",
        "app.cache.enabled=false"})
@AutoConfigureMockMvc
@Testcontainers
class TransactionSecurityIntegrationTest {

    @Container
    @ServiceConnection
    static MongoDBContainer mongodb = new MongoDBContainer("mongo:7.0");

    @Autowired MockMvc mvc;
    @Autowired TransactionRepository repository;

    private static final String PERIOD = "currency=UAH&from=2026-10-01T00:00:00Z&to=2026-11-01T00:00:00Z";

    @BeforeEach
    void clean() {
        repository.deleteAll();
    }

    /** Запис від імені оператора (так само, як із події account-service): власник рахунку - owner. */
    private String ingest(UUID account, UUID owner) throws Exception {
        String body = mvc.perform(post("/api/v1/transactions").with(operator()).contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"eventId":"%s","transferId":"%s","accountId":"%s","ownerId":"%s","direction":"DEBIT",
                                 "amount":{"value":10.00,"currency":"UAH"},"category":"TRANSFER",
                                 "bookedAt":"2026-10-05T10:00:00Z"}
                                """.formatted(UUID.randomUUID(), UUID.randomUUID(), account, owner)))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        return JsonPath.read(body, "$.id");
    }

    @Test
    void withoutToken_returns401_problemDetail() throws Exception {
        mvc.perform(get("/api/v1/accounts/{a}/transactions", UUID.randomUUID()))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", containsString("Bearer")))
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"));
    }

    @Test
    void clientReadsOnlyOwnHistoryAndStatistics() throws Exception {
        UUID account = UUID.randomUUID();
        String id = ingest(account, CLIENT1);

        mvc.perform(get("/api/v1/accounts/{a}/transactions", account).with(client(CLIENT1)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1));
        mvc.perform(get("/api/v1/accounts/{a}/statistics/summary?" + PERIOD, account).with(client(CLIENT1)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(1));
        mvc.perform(get("/api/v1/transactions/{id}", id).with(client(CLIENT1))).andExpect(status().isOk());

        mvc.perform(get("/api/v1/accounts/{a}/transactions", account).with(client(CLIENT2)))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.title").value("Forbidden"));
        mvc.perform(get("/api/v1/accounts/{a}/statistics/summary?" + PERIOD, account).with(client(CLIENT2)))
                .andExpect(status().isForbidden());
        mvc.perform(get("/api/v1/accounts/{a}/statistics/daily?" + PERIOD, account).with(client(CLIENT2)))
                .andExpect(status().isForbidden());
        mvc.perform(get("/api/v1/transactions/{id}", id).with(client(CLIENT2))).andExpect(status().isForbidden());

        mvc.perform(get("/api/v1/accounts/{a}/transactions", account).with(operator()))
                .andExpect(jsonPath("$.totalElements").value(1));
    }

    @Test
    void accountWithoutHistory_givesClientEmptyPage_notError() throws Exception {
        mvc.perform(get("/api/v1/accounts/{a}/transactions", UUID.randomUUID()).with(client(CLIENT2)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(0));
    }

    @Test
    void recordsWithoutOwner_areVisibleToStaffOnly() throws Exception {
        UUID account = UUID.randomUUID();
        mvc.perform(post("/api/v1/transactions").with(operator()).contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {"eventId":"%s","transferId":"%s","accountId":"%s","direction":"CREDIT",
                         "amount":{"value":5.00,"currency":"UAH"},"category":"OTHER"}
                        """.formatted(UUID.randomUUID(), UUID.randomUUID(), account)))
                .andExpect(status().isCreated());

        mvc.perform(get("/api/v1/accounts/{a}/transactions", account).with(client(CLIENT1)))
                .andExpect(status().isForbidden());
        mvc.perform(get("/api/v1/accounts/{a}/transactions", account).with(operator()))
                .andExpect(status().isOk());
    }

    @Test
    void manualIngest_isForStaffOnly() throws Exception {
        mvc.perform(post("/api/v1/transactions").with(client(CLIENT1)).contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"eventId":"%s","transferId":"%s","accountId":"%s","ownerId":"%s","direction":"CREDIT",
                                 "amount":{"value":1000000.00,"currency":"UAH"},"category":"OTHER"}
                                """.formatted(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), CLIENT1)))
                .andExpect(status().isForbidden());
    }
}
