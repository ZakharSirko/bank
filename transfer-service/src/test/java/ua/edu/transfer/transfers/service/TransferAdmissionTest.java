package ua.edu.transfer.transfers.service;

import org.junit.jupiter.api.Test;
import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.domain.SagaVersion;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.dto.CreateResult;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.dto.MoneyDto;
import ua.edu.transfer.transfers.exception.SagaOverloadedException;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.saga.SagaBacklog;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Admission of new transfers by the number of sagas in flight (SagaBacklog). */
class TransferAdmissionTest {

    private final TransferRepository transfers = mock(TransferRepository.class);
    private final TransferRegistrar registrar = mock(TransferRegistrar.class);
    private final SagaBacklog backlog = mock(SagaBacklog.class);
    private final TransferCommandService service = new TransferCommandService(transfers, registrar, backlog);

    private final UUID initiator = UUID.randomUUID();
    private final CreateTransferRequest request = new CreateTransferRequest(UUID.randomUUID(), UUID.randomUUID(),
            new MoneyDto(new BigDecimal("10.00"), CurrencyCode.UAH), null);

    @Test
    void saturated_newTransferIsRefusedBeforeAnythingIsWritten() {
        when(transfers.findByInitiatorIdAndIdempotencyKey(initiator, "k1")).thenReturn(Optional.empty());
        when(backlog.saturated(request.sourceAccountId(), request.destinationAccountId())).thenReturn(true);
        when(backlog.inFlight()).thenReturn(500L);

        assertThatThrownBy(() -> service.create(SagaVersion.PARALLEL, initiator, "k1", request))
                .isInstanceOf(SagaOverloadedException.class).hasMessageContaining("retry later")
                .hasMessageNotContaining("500"); // the number of sagas in flight is not disclosed
        verify(registrar, never()).register(any(), any(), any(), any());
    }

    @Test
    void saturated_replayOfAnAlreadyAcceptedTransferIsStillAnswered() {
        Transfer existing = Transfer.create(SagaVersion.PARALLEL, TransferStatus.SCREENING, initiator, "k1",
                request.sourceAccountId(), request.destinationAccountId(), new BigDecimal("10.0000"), CurrencyCode.UAH,
                null, Instant.now(), Instant.now());
        when(transfers.findByInitiatorIdAndIdempotencyKey(initiator, "k1")).thenReturn(Optional.of(existing));
        when(backlog.saturated(request.sourceAccountId(), request.destinationAccountId())).thenReturn(true);

        CreateResult result = service.create(SagaVersion.PARALLEL, initiator, "k1", request);

        assertThat(result.created()).isFalse();
        assertThat(result.transfer()).isSameAs(existing);
    }
}
