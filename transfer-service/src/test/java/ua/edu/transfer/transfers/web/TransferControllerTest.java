package ua.edu.transfer.transfers.web;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.MediaType;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import ua.edu.transfer.transfers.TestJwt;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.common.security.SecurityConfig;
import ua.edu.transfer.transfers.security.TransferAccess;
import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.dto.CreateResult;
import ua.edu.transfer.common.web.error.ConflictException;
import ua.edu.transfer.common.web.error.InvalidRequestException;
import ua.edu.transfer.transfers.exception.TransferNotFoundException;
import ua.edu.transfer.transfers.saga.TransferSagaService;
import ua.edu.transfer.transfers.service.TransferCommandService;
import ua.edu.transfer.transfers.service.TransferQueryService;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.hamcrest.Matchers.endsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/** Web-layer slice test: the services are mocked; checks the HTTP contract, validation and error format. */
@WebMvcTest(TransferController.class)
@Import({SecurityConfig.class, TransferAccess.class})
class TransferControllerTest {

    @Autowired WebApplicationContext context;
    MockMvc mvc;

    /**
     * Transfers are created by a client: every request comes from CLIENT1, operator decisions explicitly from operator().
     */
    @BeforeEach
    void authenticate() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity())
                .defaultRequest(get("/").with(TestJwt.client(TestJwt.CLIENT1))).build();
    }
    @MockBean TransferCommandService commands;
    @MockBean TransferQueryService queries;
    @MockBean TransferSagaService saga;
    @MockBean TransferRepository transfers; // for TransferAccess (empty Optional -> 404)

    private static Transfer sample() {
        Instant now = Instant.now();
        return Transfer.create(TestJwt.CLIENT1, "key-1", UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("1000.0000"),
                CurrencyCode.UAH, "rent", now, now.plusSeconds(10));
    }

    private static String body(UUID source, UUID destination, String amount) {
        return """
                {"sourceAccountId":"%s","destinationAccountId":"%s",
                 "amount":{"value":%s,"currency":"UAH"},"description":"rent"}
                """.formatted(source, destination, amount);
    }

    @Test
    void create_returns202_withLocation_andPendingStatus() throws Exception {
        Transfer transfer = sample();
        when(commands.create(any(), eq("key-1"), any())).thenReturn(new CreateResult(transfer, true));

        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body(transfer.getSourceAccountId(), transfer.getDestinationAccountId(), "1000.00")))
                .andExpect(status().isAccepted())
                .andExpect(header().string("Location", endsWith("/api/v1/transfers/" + transfer.getId())))
                .andExpect(jsonPath("$.id").value(transfer.getId().toString()))
                .andExpect(jsonPath("$.status").value("FRAUD_CHECK"))
                .andExpect(jsonPath("$.amount.currency").value("UAH"));
    }

    @Test
    void create_replay_returns200_withReplayHeader() throws Exception {
        Transfer transfer = sample();
        when(commands.create(any(), eq("key-1"), any())).thenReturn(new CreateResult(transfer, false));

        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body(transfer.getSourceAccountId(), transfer.getDestinationAccountId(), "1000.00")))
                .andExpect(status().isOk())
                .andExpect(header().string("Idempotent-Replay", "true"));
    }

    @Test
    void create_sameKeyDifferentPayload_returns409() throws Exception {
        when(commands.create(any(), any(), any())).thenThrow(new ConflictException("Idempotency-Key was already used"));

        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body(UUID.randomUUID(), UUID.randomUUID(), "5.00")))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail").value("Idempotency-Key was already used"));
    }

    @Test
    void create_withoutIdempotencyKey_returns400() throws Exception {
        mvc.perform(post("/api/v1/transfers").contentType(MediaType.APPLICATION_JSON)
                        .content(body(UUID.randomUUID(), UUID.randomUUID(), "5.00")))
                .andExpect(status().isBadRequest());
    }

    @Test
    void create_invalidBody_returns400_withFieldErrors() throws Exception {
        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "k")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"amount\":{\"value\":0,\"currency\":\"UAH\"}}"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.errors.sourceAccountId").exists())
                .andExpect(jsonPath("$.errors.destinationAccountId").exists())
                .andExpect(jsonPath("$.errors['amount.value']").exists());
    }

    @Test
    void create_unknownCurrency_returns400() throws Exception {
        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "k")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"sourceAccountId\":\"%s\",\"destinationAccountId\":\"%s\",\"amount\":{\"value\":5,\"currency\":\"XXX\"}}"
                                .formatted(UUID.randomUUID(), UUID.randomUUID())))
                .andExpect(status().isBadRequest());
    }

    @Test
    void create_wrongContentType_returns415() throws Exception {
        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "k")
                        .contentType(MediaType.TEXT_PLAIN).content("x"))
                .andExpect(status().isUnsupportedMediaType());
    }

    @Test
    void get_unknownId_returns404() throws Exception {
        UUID id = UUID.randomUUID();
        when(queries.get(id)).thenThrow(new TransferNotFoundException(id));

        mvc.perform(get("/api/v1/transfers/{id}", id))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Transfer not found"));
    }

    @Test
    void get_malformedUuid_returns400() throws Exception {
        mvc.perform(get("/api/v1/transfers/not-a-uuid")).andExpect(status().isBadRequest());
    }

    @Test
    void list_returnsPageEnvelope() throws Exception {
        when(queries.search(any(), any(), any()))
                .thenReturn(new PageImpl<>(List.of(sample()), PageRequest.of(0, 20), 1));

        mvc.perform(get("/api/v1/transfers"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(1))
                .andExpect(jsonPath("$.totalElements").value(1));
    }

    @Test
    void list_invalidSort_returns400() throws Exception {
        when(queries.search(any(), any(), any())).thenThrow(new InvalidRequestException("Sorting by 'x' is not supported"));

        mvc.perform(get("/api/v1/transfers?sort=x,asc")).andExpect(status().isBadRequest());
    }

    @Test
    void review_wrongState_returns409() throws Exception {
        when(saga.review(any(), any(), any())).thenThrow(new ConflictException("review is possible only in MANUAL_REVIEW"));

        mvc.perform(post("/api/v1/transfers/{id}/review", UUID.randomUUID()).with(TestJwt.operator())
                        .contentType(MediaType.APPLICATION_JSON).content("{\"decision\":\"APPROVE\"}"))
                .andExpect(status().isConflict());
    }

    @Test
    void review_missingDecision_returns400() throws Exception {
        mvc.perform(post("/api/v1/transfers/{id}/review", UUID.randomUUID()).with(TestJwt.operator())
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.decision").exists());
    }
}
