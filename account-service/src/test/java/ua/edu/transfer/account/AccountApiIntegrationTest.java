package ua.edu.transfer.account;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.repository.AccountRepository;

import java.util.UUID;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/** End to end: HTTP -> controller -> service -> JPA -> real PostgreSQL (Testcontainers) + Flyway. */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false"})
@AutoConfigureMockMvc
@Testcontainers
class AccountApiIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:latest");

    /** Redis for the account cache, so the test does not depend on a local Redis on 6379. */
    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired WebApplicationContext context;
    MockMvc mvc;

    /** These tests check functionality, not access: every request is made as a bank operator. */
    @BeforeEach
    void authenticateAsOperator() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity())
                .defaultRequest(get("/").with(TestJwt.operator())).build();
    }
    @Autowired AccountRepository repository;

    @BeforeEach
    void clean() {
        repository.deleteAll();
    }

    private String createAccount(UUID owner, String currency, String name) throws Exception {
        MvcResult result = mvc.perform(post("/api/v1/accounts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"ownerId":"%s","currency":"%s","name":"%s"}
                                """.formatted(owner, currency, name)))
                .andExpect(status().isCreated())
                .andReturn();
        return JsonPath.read(result.getResponse().getContentAsString(), "$.id");
    }

    @Test
    void fullLifecycle_create_read_update_block_close() throws Exception {
        UUID owner = UUID.randomUUID();
        String id = createAccount(owner, "UAH", "Main");

        mvc.perform(get("/api/v1/accounts/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.ownerId").value(owner.toString()))
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.iban").value(org.hamcrest.Matchers.startsWith("UA")));

        mvc.perform(put("/api/v1/accounts/{id}", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Salary account\",\"dailyLimit\":10000.00}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("Salary account"));

        mvc.perform(patch("/api/v1/accounts/{id}/status", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"status\":\"BLOCKED\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("BLOCKED"));

        mvc.perform(delete("/api/v1/accounts/{id}", id)).andExpect(status().isNoContent());
        // Check for idempotent DELETE
        mvc.perform(delete("/api/v1/accounts/{id}", id)).andExpect(status().isNoContent());

        mvc.perform(get("/api/v1/accounts/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CLOSED"));

        //A closed account can neither be edited nor "reopened."
        mvc.perform(patch("/api/v1/accounts/{id}/status", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"status\":\"ACTIVE\"}"))
                .andExpect(status().isConflict());
        mvc.perform(put("/api/v1/accounts/{id}", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"X\"}"))
                .andExpect(status().isConflict());
    }

    @Test
    void get_unknownId_returns404() throws Exception {
        mvc.perform(get("/api/v1/accounts/{id}", UUID.randomUUID()))
                .andExpect(status().isNotFound());
    }

    @Test
    void pagination_splitsResultIntoPages() throws Exception {
        UUID owner = UUID.randomUUID();
        for (int number = 1; number <= 5; number++) {
            createAccount(owner, "UAH", "acc-" + number);
        }

        mvc.perform(get("/api/v1/accounts?size=2&page=0&sort=name,asc"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(2))
                .andExpect(jsonPath("$.content[0].name").value("acc-1"))
                .andExpect(jsonPath("$.totalElements").value(5))
                .andExpect(jsonPath("$.totalPages").value(3));

        mvc.perform(get("/api/v1/accounts?size=2&page=2&sort=name,asc"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(1))
                .andExpect(jsonPath("$.content[0].name").value("acc-5"));
    }

    @Test
    void filtering_combinesParametersWithAnd() throws Exception {
        UUID owner1 = UUID.randomUUID();
        UUID owner2 = UUID.randomUUID();
        createAccount(owner1, "UAH", "a");
        createAccount(owner1, "USD", "b");
        createAccount(owner2, "USD", "c");

        mvc.perform(get("/api/v1/accounts?ownerId={o}&currency=USD", owner1))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].name").value("b"));

        mvc.perform(get("/api/v1/accounts?currency=USD"))
                .andExpect(jsonPath("$.totalElements").value(2));

        mvc.perform(get("/api/v1/accounts?status=BLOCKED"))
                .andExpect(jsonPath("$.totalElements").value(0));
    }

    @Test
    void invalidQueryParameters_return400() throws Exception {
        mvc.perform(get("/api/v1/accounts?sort=iban,asc")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/accounts?minBalance=10&maxBalance=1")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/accounts?currency=XXX")).andExpect(status().isBadRequest());
    }

    @Test
    void pageSize_isCappedAtConfiguredMaximum() throws Exception {
        mvc.perform(get("/api/v1/accounts?size=100000"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.size").value(100));
    }

    @Test
    void v2_returnsMoneyObjects_v1_returnsFlatFields() throws Exception {
        String id = createAccount(UUID.randomUUID(), "EUR", "Travel");

        mvc.perform(get("/api/v2/accounts/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.balance.currency").value("EUR"))
                .andExpect(jsonPath("$.balance.amount").exists())
                .andExpect(jsonPath("$.version").doesNotExist());

        mvc.perform(get("/api/v1/accounts/{id}", id))
                .andExpect(jsonPath("$.currency").value("EUR"))
                .andExpect(jsonPath("$.version").exists());
    }

    @Test
    void openApiDocs_andSwaggerUi_areAvailable() throws Exception {
        mvc.perform(get("/v3/api-docs/v1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.paths['/api/v1/accounts']").exists());
        mvc.perform(get("/v3/api-docs/v2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.paths['/api/v2/accounts']").exists());
    }
}
