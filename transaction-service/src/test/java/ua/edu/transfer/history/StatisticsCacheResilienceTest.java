package ua.edu.transfer.history;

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

import java.util.UUID;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static ua.edu.transfer.history.TestJwt.*;

/** Redis unavailable: event ingestion and statistics work from MongoDB, the cache is just skipped. */
@SpringBootTest(properties = {
        "spring.data.redis.host=localhost", "spring.data.redis.port=1",
        "spring.data.redis.connect-timeout=300ms", "spring.data.redis.timeout=300ms",
        "spring.kafka.listener.auto-startup=false", "spring.kafka.admin.auto-create=false"})
@AutoConfigureMockMvc
@Testcontainers
class StatisticsCacheResilienceTest {

    @Container
    @ServiceConnection
    static MongoDBContainer mongodb = new MongoDBContainer("mongo:7.0");

    @Autowired MockMvc mvc;

    @Test
    void ingestAndStatistics_work_whenRedisIsDown() throws Exception {
        UUID account = UUID.randomUUID();
        String period = "currency=UAH&from=2026-10-01T00:00:00Z&to=2026-11-01T00:00:00Z";

        mvc.perform(post("/api/v1/transactions").with(operator()).contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"eventId":"%s","transferId":"%s","accountId":"%s","ownerId":"%s","direction":"DEBIT",
                                 "amount":{"value":42.00,"currency":"UAH"},"category":"TRANSFER",
                                 "bookedAt":"2026-10-05T10:00:00Z"}
                                """.formatted(UUID.randomUUID(), UUID.randomUUID(), account, CLIENT1)))
                .andExpect(status().isCreated());

        for (int attempt = 0; attempt < 2; attempt++) {
            mvc.perform(get("/api/v1/accounts/{a}/statistics/summary?" + period, account).with(client(CLIENT1)))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalDebit").value(42.0));
        }
    }
}
