package ua.edu.transfer.account;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.domain.FundReservation;
import ua.edu.transfer.account.repository.FundReservationRepository;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static ua.edu.transfer.account.TestJwt.*;

/**
 * Redis unreachable (nobody listens on the port): the cache degrades to misses and the API and the saga work from
 * PostgreSQL, instead of a 500 on every request that touches the cache.
 */
@SpringBootTest(properties = {
        "spring.data.redis.host=localhost", "spring.data.redis.port=1",
        "spring.data.redis.connect-timeout=300ms", "spring.data.redis.timeout=300ms",
        "outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DIRECT"})
@AutoConfigureMockMvc
@Testcontainers
class AccountCacheResilienceTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired MockMvc mvc;
    @Autowired AccountCommandHandler handler;
    @Autowired FundReservationRepository reservations;

    @Test
    void api_and_saga_keepWorking_whenRedisIsDown() throws Exception {
        String body = mvc.perform(post("/api/v1/accounts").with(client(CLIENT1)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ownerId\":\"%s\",\"currency\":\"UAH\",\"name\":\"Main\"}".formatted(CLIENT1)))
                .andExpect(status().isCreated())                                  // @CachePut after the commit
                .andReturn().getResponse().getContentAsString();
        String id = JsonPath.read(body, "$.id");

        mvc.perform(get("/api/v1/accounts/{id}", id).with(client(CLIENT1)))        // @Cacheable -> miss -> database
                .andExpect(status().isOk());
        mvc.perform(put("/api/v1/accounts/{id}", id).with(client(CLIENT1)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Renamed\"}"))
                .andExpect(status().isOk());
        mvc.perform(get("/api/v1/accounts/{id}", id).with(client(CLIENT2)))        // access is checked without the cache too
                .andExpect(status().isNotFound());                                 // someone else's: like a missing one

        UUID transfer = UUID.randomUUID();                                         // saga: evict after the commit
        reservations.save(FundReservation.reserved(transfer, UUID.fromString(id), new BigDecimal("10.00"),
                CurrencyCode.UAH));                                                // a credit needs a reservation
        var result = handler.handle(new AccountCommand(UUID.randomUUID(), "CreditBeneficiary", transfer,
                UUID.fromString(id), null, null, new AccountCommand.Amount(new BigDecimal("10.00"), CurrencyCode.UAH),
                0, Instant.now(), null));
        assertEquals("Credited", result.reply());

        mvc.perform(get("/api/v1/accounts/{id}", id).with(client(CLIENT1)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("Renamed"))
                .andExpect(jsonPath("$.balance").value(10.0));
    }
}
