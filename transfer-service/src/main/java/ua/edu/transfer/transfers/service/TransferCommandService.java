package ua.edu.transfer.transfers.service;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import ua.edu.transfer.transfers.domain.SagaVersion;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.dto.CreateResult;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.common.web.error.ConflictException;
import ua.edu.transfer.common.web.error.InvalidRequestException;
import ua.edu.transfer.transfers.exception.SagaOverloadedException;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.saga.SagaBacklog;

import java.util.Optional;
import java.util.UUID;

/**
 * Accepts a transfer, idempotent by (initiator, Idempotency-Key). Deliberately NOT @Transactional: a race of two identical
 * requests is decided by the unique index, and the winner is read after the losing transaction has rolled back.
 */
@Service
public class TransferCommandService {

    private final TransferRepository transfers;
    private final TransferRegistrar registrar;
    private final SagaBacklog backlog;

    public TransferCommandService(TransferRepository transfers, TransferRegistrar registrar, SagaBacklog backlog) {
        this.transfers = transfers;
        this.registrar = registrar;
        this.backlog = backlog;
    }

    public CreateResult create(UUID initiatorId, String idempotencyKey, CreateTransferRequest request) {
        return create(SagaVersion.ORCHESTRATION, initiatorId, idempotencyKey, request);
    }

    public CreateResult create(SagaVersion version, UUID initiatorId, String idempotencyKey, CreateTransferRequest request) {
        validate(idempotencyKey, request);

        Optional<Transfer> existing = transfers.findByInitiatorIdAndIdempotencyKey(initiatorId, idempotencyKey);
        if (existing.isPresent()) {
            return replay(existing.get(), request, version);
        }
        // a repeat of an accepted transfer (above) is always answered; a new one only while the system keeps up
        if (backlog.saturated(request.sourceAccountId(), request.destinationAccountId())) {
            // the load itself (sagas in flight) stays internal: it is in the metrics, not in the answer to a client
            throw new SagaOverloadedException("Too many transfers in progress, retry later");
        }
        try {
            return new CreateResult(registrar.register(version, initiatorId, idempotencyKey, request), true);
        } catch (DataIntegrityViolationException race) {
            Transfer winner = transfers.findByInitiatorIdAndIdempotencyKey(initiatorId, idempotencyKey)
                    .orElseThrow(() -> race);
            return replay(winner, request, version);
        }
    }

    private static CreateResult replay(Transfer existing, CreateTransferRequest request, SagaVersion version) {
        boolean same = existing.getSagaVersion() == version
                && existing.getSourceAccountId().equals(request.sourceAccountId())
                && existing.getDestinationAccountId().equals(request.destinationAccountId())
                && existing.getCurrency() == request.amount().currency()
                && existing.getAmount().compareTo(request.amount().value()) == 0;
        if (!same) {
            throw new ConflictException("Idempotency-Key was already used for a different transfer request");
        }
        return new CreateResult(existing, false);
    }

    private static void validate(String key, CreateTransferRequest request) {
        if (key == null || key.isBlank() || key.length() > 100) {
            throw new InvalidRequestException("Idempotency-Key header is required and must be 1-100 characters");
        }
        if (request.sourceAccountId().equals(request.destinationAccountId())) {
            throw new InvalidRequestException("sourceAccountId and destinationAccountId must differ");
        }
    }
}
