package ua.edu.transfer.transfers.messaging;

import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.repository.TransferRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Ключ записів у fraud.events, account.replies і transfer.choreography - id переказу: пачка блокує свої перекази
 * одним запитом у порядку id. Ключ, що не є UUID, пропускається (його запис заблокує переказ сам, як і раніше).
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
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }
}
