package ua.edu.transfer.transfers.service;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import ua.edu.transfer.transfers.domain.SagaVersion;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.dto.CreateResult;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.exception.ConflictException;
import ua.edu.transfer.transfers.exception.InvalidRequestException;
import ua.edu.transfer.transfers.exception.SagaOverloadedException;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.saga.SagaBacklog;

import java.util.Optional;
import java.util.UUID;

/**
 * Приймання переказу з ідемпотентністю за парою (ініціатор, Idempotency-Key).
 * Навмисно НЕ @Transactional: гонку двох однакових запитів вирішує унікальний індекс у БД,
 * а переможця ми читаємо вже після відкоту програвшої транзакції.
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
        // повтор уже прийнятого переказу (вище) відповідає завжди; новий - лише поки система встигає
        if (backlog.saturated()) {
            throw new SagaOverloadedException("Too many transfers in progress (" + backlog.inFlight() + "), retry later");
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
