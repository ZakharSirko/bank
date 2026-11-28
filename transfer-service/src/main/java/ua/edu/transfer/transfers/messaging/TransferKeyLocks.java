package ua.edu.transfer.transfers.messaging;

import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.repository.TransferRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Records on fraud.events, account.replies and transfer.choreography are keyed by transfer id: a batch locks its
 * transfers in one query in id order. A key that is not a UUID is skipped (its record locks the transfer itself).
 */
@Component
class TransferKeyLocks implements BatchProcessing.KeyLocks {

    private final TransferRepository transfers;

    TransferKeyLocks(TransferRepository transfers) {
        this.transfers = transfers;
    }

    @Override
    public void lockInOrder(List<String> keys) {
        List<UUID> ids = keys.stream().map(TransferKeyLocks::uuid).flatMap(Optional::stream).distinct().toList();
        if (ids.size() > 1) {
            transfers.lockAllInIdOrder(ids);
        }
    }

    private static Optional<UUID> uuid(String key) {
        try {
            return Optional.of(UUID.fromString(key));
        } catch (IllegalArgumentException exception) {
            return Optional.empty();
        }
    }
}
