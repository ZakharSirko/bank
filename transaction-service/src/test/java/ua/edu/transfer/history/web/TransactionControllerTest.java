package ua.edu.transfer.history.web;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import ua.edu.transfer.history.TestJwt;
import ua.edu.transfer.history.security.HistoryAccess;
import ua.edu.transfer.common.security.SecurityConfig;
import ua.edu.transfer.history.domain.*;
import ua.edu.transfer.history.dto.IngestResult;
import ua.edu.transfer.history.dto.IngestTransactionRequest;
import ua.edu.transfer.history.dto.TransactionFilter;
import ua.edu.transfer.common.web.error.ConflictException;
import ua.edu.transfer.common.web.error.InvalidRequestException;
import ua.edu.transfer.history.exception.TransactionNotFoundException;
import ua.edu.transfer.history.service.StatisticsService;
import ua.edu.transfer.history.service.TransactionService;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;

import static org.hamcrest.Matchers.endsWith;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Web-layer slice test. The services are hand-written fakes instead of Mockito, so the test does not depend on Byte
 * Buddy or the JDK version and behaves the same in Maven and the IDE.
 */
@WebMvcTest({TransactionController.class, StatisticsController.class})
@Import({TransactionControllerTest.Fakes.class, SecurityConfig.class})
class TransactionControllerTest {

    @Autowired WebApplicationContext context;
    MockMvc mvc;

    /**
     * HTTP contract tests: every request comes from an operator (access is covered by TransactionSecurityIntegrationTest).
     */
    @BeforeEach
    void authenticateAsOperator() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity())
                .defaultRequest(get("/").with(TestJwt.operator())).build();
    }
    @Autowired FakeTransactionService service;

    @BeforeEach
    void resetStubs() {
        service.reset();
    }

    // ---------- fakes ----------

    @TestConfiguration
    static class Fakes {
        @Bean
        FakeTransactionService transactionService() {
            return new FakeTransactionService();
        }

        /**
         * The statistics controller needs the bean; these tests never reach the service (parameter validation comes first).
         */
        @Bean
        StatisticsService statisticsService() {
            return new StatisticsService(null);
        }

        /** An operator passes the check without touching MongoDB. */
        @Bean
        HistoryAccess historyAccess() {
            return new HistoryAccess(null);
        }
    }

    static class FakeTransactionService extends TransactionService {

        interface Search {
            Page<TransactionRecord> apply(UUID accountId, TransactionFilter filter, Pageable pageable);
        }

        Function<IngestTransactionRequest, IngestResult> onIngest;
        Function<String, TransactionRecord> onGet;
        Search onSearch;

        FakeTransactionService() {
            super(null, null, null);
            reset();
        }

        void reset() {
            onIngest = request -> { throw new UnsupportedOperationException("ingest is not stubbed"); };
            onGet = id -> { throw new UnsupportedOperationException("get is not stubbed"); };
            onSearch = (accountId, filter, pageable) -> { throw new UnsupportedOperationException("search is not stubbed"); };
        }

        @Override
        public IngestResult ingest(IngestTransactionRequest request) {
            return onIngest.apply(request);
        }

        @Override
        public TransactionRecord get(String id) {
            return onGet.apply(id);
        }

        @Override
        public Page<TransactionRecord> search(UUID accountId, TransactionFilter filter, Pageable pageable) {
            return onSearch.apply(accountId, filter, pageable);
        }
    }

    // ---------- data ----------

    private static TransactionRecord sample() {
        return new TransactionRecord("665f1c2e8a1b2c3d4e5f6a7b", UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), Direction.DEBIT, new Money(new BigDecimal("1000.0000"), "UAH"),
                new Counterparty("Іван", "UA123", "Bank"), null, TransactionCategory.TRANSFER,
                List.of("salary"), Instant.parse("2026-10-01T10:00:00Z"),
                Instant.parse("2026-10-01T10:00:01Z"), TransactionStatus.COMPLETED, UUID.randomUUID());
    }

    private static String body(UUID eventId, String amount) {
        return """
                {"eventId":"%s","transferId":"%s","accountId":"%s","direction":"DEBIT",
                 "amount":{"value":%s,"currency":"UAH"},"category":"TRANSFER"}
                """.formatted(eventId, UUID.randomUUID(), UUID.randomUUID(), amount);
    }

    // ---------- tests ----------

    @Test
    void ingest_newEvent_returns201_withLocation() throws Exception {
        TransactionRecord rec = sample();
        service.onIngest = request -> new IngestResult(rec, true);

        mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON)
                        .content(body(rec.eventId(), "1000.00")))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", endsWith("/api/v1/transactions/" + rec.id())))
                .andExpect(jsonPath("$.id").value(rec.id()))
                .andExpect(jsonPath("$.status").value("COMPLETED"));
    }

    @Test
    void ingest_duplicate_returns200_withReplayHeader() throws Exception {
        TransactionRecord rec = sample();
        service.onIngest = request -> new IngestResult(rec, false);

        mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON)
                        .content(body(rec.eventId(), "1000.00")))
                .andExpect(status().isOk())
                .andExpect(header().string("Idempotent-Replay", "true"));
    }

    @Test
    void ingest_sameEventIdDifferentPayload_returns409() throws Exception {
        service.onIngest = request -> { throw new ConflictException("eventId already used"); };

        mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON)
                        .content(body(UUID.randomUUID(), "5.00")))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail").value("eventId already used"));
    }

    @Test
    void ingest_invalidBody_returns400_withFieldErrors() throws Exception {
        mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"amount":{"value":-5,"currency":"uah"},"category":"TRANSFER"}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.errors.eventId").exists())
                .andExpect(jsonPath("$.errors.accountId").exists())
                .andExpect(jsonPath("$.errors.direction").exists())
                .andExpect(jsonPath("$.errors['amount.value']").exists())
                .andExpect(jsonPath("$.errors['amount.currency']").exists());
    }

    @Test
    void ingest_wrongContentType_returns415() throws Exception {
        mvc.perform(post("/api/v1/transactions").contentType(MediaType.TEXT_PLAIN).content("x"))
                .andExpect(status().isUnsupportedMediaType());
    }

    @Test
    void get_unknownId_returns404() throws Exception {
        service.onGet = id -> { throw new TransactionNotFoundException(id); };

        mvc.perform(get("/api/v1/transactions/nope"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Transaction not found"));
    }

    @Test
    void list_returnsPageEnvelope() throws Exception {
        service.onSearch = (accountId, filter, pageable) -> new PageImpl<>(List.of(sample()), PageRequest.of(0, 20), 1);

        mvc.perform(get("/api/v1/accounts/{id}/transactions", UUID.randomUUID()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(1))
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].amount.currency").value("UAH"));
    }

    @Test
    void list_invalidFilter_returns400() throws Exception {
        service.onSearch = (accountId, filter, pageable) -> { throw new InvalidRequestException("'from' must be before 'to'"); };

        mvc.perform(get("/api/v1/accounts/{id}/transactions?from=2026-10-02T00:00:00Z&to=2026-10-01T00:00:00Z",
                        UUID.randomUUID()))
                .andExpect(status().isBadRequest());
    }

    @Test
    void list_unknownEnumValue_returns400() throws Exception {
        mvc.perform(get("/api/v1/accounts/{id}/transactions?direction=SIDEWAYS", UUID.randomUUID()))
                .andExpect(status().isBadRequest());
    }

    @Test
    void list_malformedAccountId_returns400() throws Exception {
        mvc.perform(get("/api/v1/accounts/not-a-uuid/transactions"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void statistics_missingRequiredParams_returns400() throws Exception {
        mvc.perform(get("/api/v1/accounts/{id}/statistics/daily", UUID.randomUUID()))
                .andExpect(status().isBadRequest());
    }
}
