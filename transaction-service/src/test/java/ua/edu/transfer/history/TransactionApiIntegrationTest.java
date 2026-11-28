package ua.edu.transfer.history;

import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.index.IndexInfo;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.history.config.MongoIndexInitializer;
import ua.edu.transfer.history.domain.Direction;
import ua.edu.transfer.history.domain.TransactionCategory;
import ua.edu.transfer.history.dto.IngestResult;
import ua.edu.transfer.history.dto.IngestTransactionRequest;
import ua.edu.transfer.history.dto.MoneyDto;
import ua.edu.transfer.history.repository.TransactionRepository;
import ua.edu.transfer.history.service.TransactionService;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/** End to end: HTTP -> service -> Spring Data MongoDB -> real MongoDB 7 (Testcontainers). */
// statistics cache off: this test checks query correctness; the cache is covered by StatisticsCacheIntegrationTest
@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false", "spring.kafka.admin.auto-create=false",
        "app.cache.enabled=false"})
@AutoConfigureMockMvc
@Testcontainers
class TransactionApiIntegrationTest {

    @Container
    @ServiceConnection
    static MongoDBContainer mongodb = new MongoDBContainer("mongo:7.0");

    @Autowired WebApplicationContext context;
    MockMvc mvc;

    /** Functional tests, not access tests: requests come from an operator (only staff may write events by hand). */
    @BeforeEach
    void authenticateAsOperator() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity())
                .defaultRequest(get("/").with(TestJwt.operator())).build();
    }
    @Autowired MongoTemplate mongo;
    @Autowired TransactionRepository repository;
    @Autowired TransactionService service;

    @BeforeEach
    void clean() {
        repository.deleteAll();
    }

    private static String json(UUID eventId, UUID account, String direction, String amount, String currency,
                               String category, String cpIban, String bookedAt) {
        String cp = cpIban == null ? "" : ",\"counterparty\":{\"name\":\"cp-" + cpIban + "\",\"iban\":\"" + cpIban + "\"}";
        return """
                {"eventId":"%s","transferId":"%s","accountId":"%s","direction":"%s",
                 "amount":{"value":%s,"currency":"%s"},"category":"%s","bookedAt":"%s"%s}
                """.formatted(eventId, UUID.randomUUID(), account, direction, amount, currency, category, bookedAt, cp);
    }

    private void ingest(UUID account, String direction, String amount, String currency, String category,
                        String cpIban, String bookedAt) throws Exception {
        mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON)
                        .content(json(UUID.randomUUID(), account, direction, amount, currency, category, cpIban, bookedAt)))
                .andExpect(status().isCreated());
    }

    @Test
    void ingest_isIdempotent_byEventId() throws Exception {
        UUID event = UUID.randomUUID();
        UUID account = UUID.randomUUID();
        String payload = json(event, account, "DEBIT", "100.00", "UAH", "TRANSFER", "UA1", "2026-10-01T10:00:00Z");

        mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isCreated());
        mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isOk())
                .andExpect(header().string("Idempotent-Replay", "true"));

        assertEquals(1, repository.count());
    }

    @Test
    void ingest_sameEventIdWithDifferentAmount_returns409() throws Exception {
        UUID event = UUID.randomUUID();
        UUID account = UUID.randomUUID();
        mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON)
                        .content(json(event, account, "DEBIT", "100.00", "UAH", "TRANSFER", null, "2026-10-01T10:00:00Z")))
                .andExpect(status().isCreated());

        mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON)
                        .content(json(event, account, "DEBIT", "999.00", "UAH", "TRANSFER", null, "2026-10-01T10:00:00Z")))
                .andExpect(status().isConflict());
        assertEquals(1, repository.count());
    }

    @Test
    void ingest_zeroAmount_returns400() throws Exception {
        mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON)
                        .content(json(UUID.randomUUID(), UUID.randomUUID(), "DEBIT", "0", "UAH", "FEE", null,
                                "2026-10-01T10:00:00Z")))
                .andExpect(status().isBadRequest());
    }

    /** Race: the same eventId from many threads at once. Exactly one record, exactly one created=true. */
    @Test
    void concurrentDuplicates_createExactlyOneDocument() throws Exception {
        int threads = 16;
        UUID event = UUID.randomUUID();
        UUID transfer = UUID.randomUUID();
        UUID account = UUID.randomUUID();
        IngestTransactionRequest request = new IngestTransactionRequest(event, transfer, account, Direction.DEBIT,
                new MoneyDto(new BigDecimal("10.00"), "UAH"), null, null, TransactionCategory.TRANSFER, List.of(), null, null);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<IngestResult>> futures = new ArrayList<>();
        for (int index = 0; index < threads; index++) {
            futures.add(pool.submit(() -> {
                start.await();
                return service.ingest(request);
            }));
        }
        start.countDown();
        long created = 0;
        for (Future<IngestResult> future : futures) {
            if (future.get(30, TimeUnit.SECONDS).created()) created++;
        }
        pool.shutdown();

        assertEquals(1, created, "exactly one thread must win");
        assertEquals(1, repository.count());
    }

    @Test
    void amount_isStoredAsDecimal128_notString() throws Exception {
        ingest(UUID.randomUUID(), "DEBIT", "123.4500", "UAH", "TRANSFER", "UA1", "2026-10-01T10:00:00Z");

        Document raw = mongo.getCollection("transactions").find().first();
        assertNotNull(raw);
        Object value = raw.get("amount", Document.class).get("value");
        assertInstanceOf(Decimal128.class, value);
        assertEquals(new BigDecimal("123.4500"), ((Decimal128) value).bigDecimalValue());
    }

    @Test
    void indexes_exist_andEventIdIsUnique() {
        List<IndexInfo> indexes = mongo.indexOps("transactions").getIndexInfo();

        IndexInfo eventIdx = indexes.stream().filter(indexInfo -> indexInfo.getName().equals(MongoIndexInitializer.UNIQUE_EVENT_ID))
                .findFirst().orElseThrow();
        assertTrue(eventIdx.isUnique());
        List<String> names = indexes.stream().map(IndexInfo::getName).toList();
        assertTrue(names.contains(MongoIndexInitializer.ACCOUNT_BOOKED_AT));
        assertTrue(names.contains(MongoIndexInitializer.ACCOUNT_CATEGORY_BOOKED_AT));
        assertTrue(names.contains(MongoIndexInitializer.TRANSFER_ID));
    }

    @Test
    void list_paginationFilteringAndSorting() throws Exception {
        UUID account = UUID.randomUUID();
        ingest(account, "DEBIT", "10.00", "UAH", "TRANSFER", "UA1", "2026-10-01T10:00:00Z");
        ingest(account, "DEBIT", "20.00", "UAH", "PAYMENT", "UA2", "2026-10-02T10:00:00Z");
        ingest(account, "CREDIT", "30.00", "UAH", "TRANSFER", "UA3", "2026-10-03T10:00:00Z");
        ingest(account, "DEBIT", "40.00", "USD", "TRANSFER", "UA4", "2026-10-04T10:00:00Z");
        ingest(UUID.randomUUID(), "DEBIT", "50.00", "UAH", "TRANSFER", "UA5", "2026-10-05T10:00:00Z"); // another account

        mvc.perform(get("/api/v1/accounts/{a}/transactions?size=2&page=0", account))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(4))
                .andExpect(jsonPath("$.totalPages").value(2))
                .andExpect(jsonPath("$.content.length()").value(2))
                .andExpect(jsonPath("$.content[0].counterparty.iban").value("UA4")); // default bookedAt desc

        mvc.perform(get("/api/v1/accounts/{a}/transactions?direction=DEBIT&currency=UAH", account))
                .andExpect(jsonPath("$.totalElements").value(2));

        mvc.perform(get("/api/v1/accounts/{a}/transactions?minAmount=15&maxAmount=35&sort=amount,asc", account))
                .andExpect(jsonPath("$.totalElements").value(2))
                .andExpect(jsonPath("$.content[0].amount.value").value(20.0))
                .andExpect(jsonPath("$.content[1].amount.value").value(30.0));

        // [from, to): the upper bound is excluded
        mvc.perform(get("/api/v1/accounts/{a}/transactions?from=2026-10-02T00:00:00Z&to=2026-10-03T10:00:00Z", account))
                .andExpect(jsonPath("$.totalElements").value(1));
    }

    @Test
    void list_invalidParameters_return400() throws Exception {
        UUID account = UUID.randomUUID();
        mvc.perform(get("/api/v1/accounts/{a}/transactions?sort=iban,asc", account)).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/accounts/{a}/transactions?minAmount=10&maxAmount=1", account)).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/accounts/{a}/transactions?from=2026-10-02T00:00:00Z&to=2026-10-01T00:00:00Z", account))
                .andExpect(status().isBadRequest());
    }

    @Test
    void pageSize_isCappedAtMaximum() throws Exception {
        mvc.perform(get("/api/v1/accounts/{a}/transactions?size=100000", UUID.randomUUID()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.size").value(100));
    }

    @Test
    void aggregations_computeCorrectTotals() throws Exception {
        UUID account = UUID.randomUUID();
        // day 1: debit 100 (X, TRANSFER) + 50 (X, PAYMENT), credit 300 (Y); day 2: debit 25 (Z, TRANSFER)
        ingest(account, "DEBIT", "100.00", "UAH", "TRANSFER", "UA-X", "2026-10-01T09:00:00Z");
        ingest(account, "DEBIT", "50.00", "UAH", "PAYMENT", "UA-X", "2026-10-01T12:00:00Z");
        ingest(account, "CREDIT", "300.00", "UAH", "TRANSFER", "UA-Y", "2026-10-01T15:00:00Z");
        ingest(account, "DEBIT", "25.00", "UAH", "TRANSFER", "UA-Z", "2026-10-02T09:00:00Z");
        // noise that must not reach the answers: another currency, another account, outside the period
        ingest(account, "DEBIT", "999.00", "USD", "TRANSFER", "UA-X", "2026-10-01T09:00:00Z");
        ingest(UUID.randomUUID(), "DEBIT", "999.00", "UAH", "TRANSFER", "UA-X", "2026-10-01T09:00:00Z");
        ingest(account, "DEBIT", "999.00", "UAH", "TRANSFER", "UA-X", "2026-11-01T09:00:00Z");

        String period = "currency=UAH&from=2026-10-01T00:00:00Z&to=2026-10-03T00:00:00Z";
        String base = "/api/v1/accounts/" + account + "/statistics";

        mvc.perform(get(base + "/daily?" + period))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].date").value("2026-10-01"))
                .andExpect(jsonPath("$[0].debit").value(150.0))
                .andExpect(jsonPath("$[0].credit").value(300.0))
                .andExpect(jsonPath("$[0].count").value(3))
                .andExpect(jsonPath("$[1].date").value("2026-10-02"))
                .andExpect(jsonPath("$[1].debit").value(25.0))
                .andExpect(jsonPath("$[1].credit").value(0.0));

        mvc.perform(get(base + "/top-counterparties?" + period + "&direction=DEBIT&limit=2"))
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].iban").value("UA-X"))
                .andExpect(jsonPath("$[0].total").value(150.0))
                .andExpect(jsonPath("$[0].count").value(2))
                .andExpect(jsonPath("$[1].iban").value("UA-Z"));

        mvc.perform(get(base + "/by-category?" + period))
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].category").value("TRANSFER"))
                .andExpect(jsonPath("$[0].total").value(125.0))
                .andExpect(jsonPath("$[1].category").value("PAYMENT"))
                .andExpect(jsonPath("$[1].total").value(50.0));

        mvc.perform(get(base + "/summary?" + period))
                .andExpect(jsonPath("$.totalDebit").value(175.0))
                .andExpect(jsonPath("$.totalCredit").value(300.0))
                .andExpect(jsonPath("$.count").value(4))
                .andExpect(jsonPath("$.spendingByCategory.length()").value(2))
                .andExpect(jsonPath("$.largestOperations[0].amount.value").value(300.0))
                .andExpect(jsonPath("$.largestOperations.length()").value(4));
    }

    @Test
    void aggregations_emptyPeriod_returnZerosNotErrors() throws Exception {
        String base = "/api/v1/accounts/" + UUID.randomUUID() + "/statistics";
        String period = "currency=UAH&from=2026-10-01T00:00:00Z&to=2026-10-03T00:00:00Z";

        mvc.perform(get(base + "/daily?" + period)).andExpect(status().isOk()).andExpect(jsonPath("$.length()").value(0));
        mvc.perform(get(base + "/summary?" + period))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(0))
                .andExpect(jsonPath("$.totalDebit").value(0.0));
    }

    @Test
    void aggregations_invalidParameters_return400() throws Exception {
        String base = "/api/v1/accounts/" + UUID.randomUUID() + "/statistics";
        mvc.perform(get(base + "/daily?currency=uah&from=2026-10-01T00:00:00Z&to=2026-10-03T00:00:00Z"))
                .andExpect(status().isBadRequest());
        mvc.perform(get(base + "/daily?currency=UAH&from=2026-10-03T00:00:00Z&to=2026-10-01T00:00:00Z"))
                .andExpect(status().isBadRequest());
        mvc.perform(get(base + "/top-counterparties?currency=UAH&from=2026-10-01T00:00:00Z&to=2026-10-03T00:00:00Z&limit=0"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void openApiDocs_areAvailable() throws Exception {
        mvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.paths['/api/v1/transactions']").exists())
                .andExpect(jsonPath("$.paths['/api/v1/accounts/{accountId}/statistics/summary']").exists());
    }
}
