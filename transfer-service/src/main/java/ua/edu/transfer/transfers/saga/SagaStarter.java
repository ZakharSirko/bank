package ua.edu.transfer.transfers.saga;

import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.domain.SagaVersion;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.repository.TransferRepository;

import java.util.UUID;
import java.util.function.Consumer;

/** Start of the saga for each version: the initial state (and for v3 the mode decision) and the first messages. */
@Component
public class SagaStarter {

    private final TransferRepository transfers;
    private final SagaMessenger messenger;
    private final SagaRecorder recorder;
    private final ChoreographySaga choreography;
    private final RassSaga rass;

    public SagaStarter(TransferRepository transfers, SagaMessenger messenger, SagaRecorder recorder,
                       ChoreographySaga choreography, RassSaga rass) {
        this.transfers = transfers;
        this.messenger = messenger;
        this.recorder = recorder;
        this.choreography = choreography;
        this.rass = rass;
    }

    public record Plan(TransferStatus initialStatus, Consumer<Transfer> decoration) {
        public void apply(Transfer transfer) {
            decoration.accept(transfer);
        }
    }

    public Plan plan(SagaVersion version, UUID initiatorId, CreateTransferRequest request) {
        if (version != SagaVersion.PARALLEL) {
            return new Plan(TransferStatus.FRAUD_CHECK, transfer -> { });
        }
        boolean known = initiatorId != null && transfers.knownRecipient(initiatorId, request.destinationAccountId());
        RassSaga.Choice choice = rass.choose(request.amount().value(), request.amount().currency(), known);
        return new Plan(choice.initialStatus(),
                transfer -> transfer.decideMode(choice.mode(), choice.risk(), choice.bucket(), choice.reason()));
    }

    public void start(Transfer transfer) {
        recorder.created(transfer);
        switch (transfer.getSagaVersion()) {
            case CHOREOGRAPHY -> choreography.start(transfer);
            case PARALLEL -> rass.start(transfer);
            default -> {
                messenger.publishCreated(transfer);
                messenger.sendCommandFor(transfer, 0);
            }
        }
    }
}
