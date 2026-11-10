package ua.edu.transfer.account.web;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.MediaType;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.junit.jupiter.api.BeforeEach;
import ua.edu.transfer.account.TestJwt;
import ua.edu.transfer.account.security.AccountAccess;
import ua.edu.transfer.common.security.SecurityConfig;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.exception.AccountNotFoundException;
import ua.edu.transfer.common.web.error.ConflictException;
import ua.edu.transfer.account.service.AccountOpening;
import ua.edu.transfer.account.service.AccountSearch;
import ua.edu.transfer.account.service.AccountService;
import ua.edu.transfer.account.web.v1.AccountControllerV1;

import java.util.List;
import java.util.UUID;

import static org.hamcrest.Matchers.endsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/** Web-layer slice test: the service is mocked; checks the HTTP contract, validation and error format. */
@WebMvcTest(AccountControllerV1.class)
@Import({SecurityConfig.class, AccountAccess.class})
class AccountControllerV1Test {

    @Autowired WebApplicationContext context;
    MockMvc mvc;

    /** These tests check functionality, not access: every request is made as a bank operator. */
    @BeforeEach
    void authenticateAsOperator() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity())
                .defaultRequest(get("/").with(TestJwt.operator())).build();
    }
    @MockBean AccountService service;
    @MockBean AccountOpening opening;
    @MockBean AccountSearch search;

    private static Account sample() {
        return Account.open(UUID.randomUUID(), "UA000000000000000000000000000",
                CurrencyCode.UAH, "Main", null);
    }

    @Test
    void create_returns201_withLocationHeader() throws Exception {
        Account account = sample();
        when(opening.open(any())).thenReturn(account);

        mvc.perform(post("/api/v1/accounts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"ownerId":"%s","currency":"UAH","name":"Main"}
                                """.formatted(account.getOwnerId())))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", endsWith("/api/v1/accounts/" + account.getId())))
                .andExpect(jsonPath("$.id").value(account.getId().toString()))
                .andExpect(jsonPath("$.status").value("ACTIVE"));
    }

    @Test
    void create_withInvalidBody_returns400_withFieldErrors() throws Exception {
        mvc.perform(post("/api/v1/accounts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"currency":"UAH","name":"   ","dailyLimit":-5}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.errors.ownerId").exists())
                .andExpect(jsonPath("$.errors.name").exists())
                .andExpect(jsonPath("$.errors.dailyLimit").exists());
    }

    @Test
    void create_withUnknownCurrency_returns400() throws Exception {
        mvc.perform(post("/api/v1/accounts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"ownerId":"%s","currency":"XXX","name":"A"}
                                """.formatted(UUID.randomUUID())))
                .andExpect(status().isBadRequest());
    }

    @Test
    void create_withWrongContentType_returns415() throws Exception {
        mvc.perform(post("/api/v1/accounts")
                        .contentType(MediaType.TEXT_PLAIN)
                        .content("hello"))
                .andExpect(status().isUnsupportedMediaType());
    }

    @Test
    void get_unknownId_returns404_problemDetail() throws Exception {
        UUID id = UUID.randomUUID();
        when(service.get(id)).thenThrow(new AccountNotFoundException(id));

        mvc.perform(get("/api/v1/accounts/{id}", id))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Account not found"))
                .andExpect(jsonPath("$.status").value(404));
    }

    @Test
    void get_withMalformedUuid_returns400() throws Exception {
        mvc.perform(get("/api/v1/accounts/not-a-uuid"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void list_returnsPageEnvelope() throws Exception {
        when(search.list(any(), any())).thenReturn(new AccountSearch.Listing<>(
                new PageImpl<>(List.of(sample()), PageRequest.of(0, 20), 1), List.of()));

        mvc.perform(get("/api/v1/accounts"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(1))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(20))
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.totalPages").value(1));
    }

    @Test
    void changeStatus_conflict_returns409() throws Exception {
        UUID id = UUID.randomUUID();
        when(service.changeStatus(any(), any())).thenThrow(new ConflictException("Closed account cannot change status"));

        mvc.perform(patch("/api/v1/accounts/{id}/status", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"status\":\"ACTIVE\"}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail").value("Closed account cannot change status"));
    }

    @Test
    void delete_returns204_withoutBody() throws Exception {
        mvc.perform(delete("/api/v1/accounts/{id}", UUID.randomUUID()))
                .andExpect(status().isNoContent())
                .andExpect(content().string(""));
    }

    @Test
    void unsupportedMethod_returns405() throws Exception {
        mvc.perform(delete("/api/v1/accounts"))
                .andExpect(status().isMethodNotAllowed());
    }
}
