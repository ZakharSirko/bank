package ua.edu.transfer.transfers.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.transfers.config.SagaProperties;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferHistory;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.repository.TransferHistoryRepository;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.saga.SagaMessenger;

import java.time.Instant;
import java.util.UUID;

/**
 * Одна атомарна транзакція приймання: переказ + запис в історію + TransferCreated + команда CheckFraud.
 * Винесено в окремий бін, щоб порушення унікальності Idempotency-Key відкочувало лише цю транзакцію,
 * а викликач міг після цього спокійно прочитати переможця.
 */
@Service
public class TransferRegistrar {

    private static final Logger log = LoggerFactory.getLogger(TransferRegistrar.class);

    private final TransferRepository transfers;
    private final TransferHistoryRepository history;
    private final SagaMessenger messenger;
    private final SagaProperties props;

    public TransferRegistrar(TransferRepository transfers, TransferHistoryRepository history,
                             SagaMessenger messenger, SagaProperties props) {
        this.transfers = transfers;
        this.history = history;
        this.messenger = messenger;
        this.props = props;
    }

    @Transactional
    public Transfer register(UUID initiatorId, String idempotencyKey, CreateTransferRequest request) {
        Instant now = Instant.now();
        Transfer transfer = Transfer.create(initiatorId, idempotencyKey,
                request.sourceAccountId(), request.destinationAccountId(),
                request.amount().value().setScale(4), request.amount().currency(),
                request.description(), now, now.plus(props.stepTimeout()));

        transfers.saveAndFlush(transfer); // порушення унікальності ключа проявляється тут, а не при commit
        history.save(new TransferHistory(transfer.getId(), null, TransferStatus.FRAUD_CHECK, null, now));
        messenger.publishCreated(transfer);
        messenger.sendCommandFor(transfer, 0);
        // аудит: хто й що створив; X-Request-Id від gateway потрапляє в рядок через MDC
        log.info("Transfer {} accepted: initiator={}, {} -> {}, {} {}", transfer.getId(), initiatorId,
                transfer.getSourceAccountId(), transfer.getDestinationAccountId(), transfer.getAmount(), transfer.getCurrency());
        return transfer;
    }
}
