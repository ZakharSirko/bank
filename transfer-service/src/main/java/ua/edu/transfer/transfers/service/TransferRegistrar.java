package ua.edu.transfer.transfers.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.transfers.config.SagaProperties;
import ua.edu.transfer.transfers.domain.SagaVersion;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.saga.SagaBacklog;
import ua.edu.transfer.transfers.saga.SagaStarter;

import java.time.Instant;
import java.util.UUID;

@Service
public class TransferRegistrar {

    private static final Logger log = LoggerFactory.getLogger(TransferRegistrar.class);

    private final TransferRepository transfers;
    private final SagaStarter starter;
    private final SagaProperties props;
    private final SagaBacklog backlog;

    public TransferRegistrar(TransferRepository transfers, SagaStarter starter, SagaProperties props, SagaBacklog backlog) {
        this.transfers = transfers;
        this.starter = starter;
        this.props = props;
        this.backlog = backlog;
    }

    @Transactional
    public Transfer register(UUID initiatorId, String idempotencyKey, CreateTransferRequest request) {
        return register(SagaVersion.ORCHESTRATION, initiatorId, idempotencyKey, request);
    }

    /** Запис переказу, перший запис історії і перші повідомлення саги - в одній транзакції (outbox). */
    @Transactional
    public Transfer register(SagaVersion version, UUID initiatorId, String idempotencyKey, CreateTransferRequest request) {
        Instant now = Instant.now();
        SagaStarter.Plan plan = starter.plan(version, initiatorId, request);
        Transfer transfer = Transfer.create(version, plan.initialStatus(), initiatorId, idempotencyKey,
                request.sourceAccountId(), request.destinationAccountId(),
                request.amount().value().setScale(4), request.amount().currency(),
                request.description(), now, now.plus(version == SagaVersion.CHOREOGRAPHY
                        ? props.choreographyStallTimeout() : backlog.stepTimeout()));
        plan.apply(transfer);

        transfers.saveAndFlush(transfer); // порушення унікальності ключа проявляється тут, а не при commit
        starter.start(transfer);
        // аудит: хто й що створив; X-Request-Id від gateway потрапляє в рядок через MDC
        log.info("Transfer {} accepted: initiator={}, {} -> {}, {} {}", transfer.getId(), initiatorId,
                transfer.getSourceAccountId(), transfer.getDestinationAccountId(), transfer.getAmount(), transfer.getCurrency());
        return transfer;
    }
}
