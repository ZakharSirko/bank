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
 * Redis недоступний (порт, на якому ніхто не слухає): кеш деградує до промахів, а API й сага працюють
 * з PostgreSQL. До змін тут був би 500 на кожному запиті, що торкається кешу.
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
                .andExpect(status().isCreated())                                  // @CachePut після коміту
                .andReturn().getResponse().getContentAsString();
        String id = JsonPath.read(body, "$.id");

        mvc.perform(get("/api/v1/accounts/{id}", id).with(client(CLIENT1)))        // @Cacheable -> промах -> БД
                .andExpect(status().isOk());
        mvc.perform(put("/api/v1/accounts/{id}", id).with(client(CLIENT1)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Renamed\"}"))
                .andExpect(status().isOk());
        mvc.perform(get("/api/v1/accounts/{id}", id).with(client(CLIENT2)))        // доступ перевіряється й без кешу
                .andExpect(status().isForbidden());

        UUID transfer = UUID.randomUUID();                                         // сага: evict після коміту
        reservations.save(FundReservation.reserved(transfer, UUID.fromString(id), new BigDecimal("10.00"),
                CurrencyCode.UAH));                                                // зарахування - лише під резерв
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
