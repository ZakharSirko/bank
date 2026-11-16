package ua.edu.transfer.account;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.cache.CacheManager;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.repository.AccountRepository;

import java.util.UUID;

import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static ua.edu.transfer.account.TestJwt.*;

/**
 * account-service access matrix: no token 401, someone else's account 404 like a missing one (also when it is already
 * in Redis),
 * blocking an account only for staff. Errors in RFC 7807 like the rest of the API.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false"})
@AutoConfigureMockMvc
@Testcontainers
class AccountSecurityIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired MockMvc mvc;
    @Autowired AccountRepository repository;
    @Autowired CacheManager cacheManager;

    @BeforeEach
    void clean() {
        repository.deleteAll();
        cacheManager.getCache("accounts").clear();
    }

    private String open(RequestPostProcessor user, UUID owner) throws Exception {
        String body = mvc.perform(post("/api/v1/accounts").with(user).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ownerId\":\"%s\",\"currency\":\"UAH\",\"name\":\"Main\"}".formatted(owner)))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        return JsonPath.read(body, "$.id");
    }

    @Test
    void withoutToken_returns401_problemDetail_withBearerChallenge() throws Exception {
        mvc.perform(get("/api/v1/accounts"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", containsString("Bearer")))
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.status").value(401))
                .andExpect(jsonPath("$.title").value("Unauthorized"));
    }

    @Test
    void requestId_fromGateway_isEchoed_otherwiseGenerated() throws Exception {
        mvc.perform(get("/api/v1/accounts").with(client(CLIENT1)).header("X-Request-Id", "gw-req-0001"))
                .andExpect(header().string("X-Request-Id", "gw-req-0001"));
        mvc.perform(get("/api/v1/accounts").header("X-Request-Id", "<script>"))   // for 401 too
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("X-Request-Id", org.hamcrest.Matchers.matchesPattern("[0-9a-f-]{36}")));
    }

    @Test
    void swaggerDocs_arePublic() throws Exception {
        mvc.perform(get("/v3/api-docs/v1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.components.securitySchemes.keycloak.type").value("oauth2"));
    }

    @Test
    void client_opensAccountsOnlyForThemselves() throws Exception {
        open(client(CLIENT1), CLIENT1);

        mvc.perform(post("/api/v1/accounts").with(client(CLIENT1)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ownerId\":\"%s\",\"currency\":\"UAH\",\"name\":\"X\"}".formatted(CLIENT2)))
                .andExpect(status().isForbidden())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.status").value(403));

        open(operator(), CLIENT2); // staff open accounts for anyone
    }

    /** A foreign and a missing account give the same answer, apart from the id the client asked for. */
    @Test
    void foreignAndMissingAccount_areAnsweredIdentically() throws Exception {
        String foreign = open(client(CLIENT1), CLIENT1);
        String missing = UUID.randomUUID().toString();
        for (String path : java.util.List.of("/api/v1/accounts/{id}", "/api/v2/accounts/{id}")) {
            String foreignBody = mvc.perform(get(path, foreign).with(client(CLIENT2)))
                    .andExpect(status().isNotFound()).andReturn().getResponse().getContentAsString();
            String missingBody = mvc.perform(get(path, missing).with(client(CLIENT2)))
                    .andExpect(status().isNotFound()).andReturn().getResponse().getContentAsString();
            assertEquals(missingBody.replace(missing, "<id>"), foreignBody.replace(foreign, "<id>"), path);
        }
    }

    @Test
    void client_cannotReadOrModifyForeignAccount_evenWhenItIsCached() throws Exception {
        String id = open(client(CLIENT1), CLIENT1);

        mvc.perform(get("/api/v1/accounts/{id}", id).with(client(CLIENT1))).andExpect(status().isOk());
        assertNotNull(cacheManager.getCache("accounts").get(UUID.fromString(id)), "account is now in Redis");

        // someone else's account is answered like one that does not exist
        mvc.perform(get("/api/v1/accounts/{id}", id).with(client(CLIENT2))).andExpect(status().isNotFound());
        mvc.perform(get("/api/v2/accounts/{id}", id).with(client(CLIENT2))).andExpect(status().isNotFound());
        mvc.perform(put("/api/v1/accounts/{id}", id).with(client(CLIENT2)).contentType(MediaType.APPLICATION_JSON)
                .content("{\"name\":\"stolen\"}")).andExpect(status().isNotFound());
        mvc.perform(delete("/api/v1/accounts/{id}", id).with(client(CLIENT2))).andExpect(status().isNotFound());

        mvc.perform(get("/api/v1/accounts/{id}", id).with(client(CLIENT1)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("Main"));
        mvc.perform(get("/api/v1/accounts/{id}", id).with(operator())).andExpect(status().isOk());
    }

    @Test
    void list_showsClientOnlyOwnAccounts_operatorAll() throws Exception {
        open(client(CLIENT1), CLIENT1);
        open(client(CLIENT1), CLIENT1);
        open(client(CLIENT2), CLIENT2);

        mvc.perform(get("/api/v1/accounts").with(client(CLIENT1)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(2));
        mvc.perform(get("/api/v2/accounts").with(client(CLIENT2)))
                .andExpect(jsonPath("$.totalElements").value(1));
        mvc.perform(get("/api/v1/accounts?ownerId={o}", CLIENT2).with(client(CLIENT1)))
                .andExpect(status().isForbidden());
        mvc.perform(get("/api/v1/accounts").with(operator()))
                .andExpect(jsonPath("$.totalElements").value(3));
    }

    @Test
    void changingStatus_isReservedForBankStaff() throws Exception {
        String id = open(client(CLIENT1), CLIENT1);
        String block = "{\"status\":\"BLOCKED\"}";

        mvc.perform(patch("/api/v1/accounts/{id}/status", id).with(client(CLIENT1))
                .contentType(MediaType.APPLICATION_JSON).content(block)).andExpect(status().isForbidden());
        mvc.perform(patch("/api/v1/accounts/{id}/status", id).with(operator())
                        .contentType(MediaType.APPLICATION_JSON).content(block))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("BLOCKED"));
    }

    @Test
    void tokenWithoutKnownRole_cannotAccessAccounts() throws Exception {
        String id = open(client(CLIENT1), CLIENT1);
        RequestPostProcessor noRole = org.springframework.security.test.web.servlet.request
                .SecurityMockMvcRequestPostProcessors.jwt().jwt(token -> token.subject(UUID.randomUUID().toString()));

        mvc.perform(get("/api/v1/accounts/{id}", id).with(noRole)).andExpect(status().isForbidden());
    }
}
