package ua.edu.transfer.account.saga;

import org.springframework.stereotype.Component;
import ua.edu.transfer.account.messaging.BatchProcessing;
import ua.edu.transfer.account.sharding.Shards;

import java.util.UUID;

/**
 * Which shard a saga command runs in (with sharding): the sender's for every step on its account and for the v3
 * settlement (a beneficiary in another shard gets its money asynchronously, {@link AsyncCredits}); the v1/v2 credit runs
 * in the beneficiary's shard when the sender is there too, otherwise it spans both ({@link CrossShardCredit}).
 */
@Component
public class CommandRouting {

    private final Shards shards;

    public CommandRouting(Shards shards) {
        this.shards = shards;
    }

    /** @return the shard index, or {@link BatchProcessing#MULTI_SHARD} */
    public int shardOf(AccountCommand command) {
        if (!shards.enabled()) {
            return 0;
        }
        SagaCommandType type = SagaCommandType.fromWire(command.commandType()).orElse(null);
        UUID source = command.sourceAccountId() != null ? command.sourceAccountId() : command.accountId();
        if (type == SagaCommandType.SETTLE_TRANSFER) {
            return shards.of(source);
        }
        if (type == SagaCommandType.CREDIT_BENEFICIARY && !shards.sameShard(source, command.accountId())) {
            return BatchProcessing.MULTI_SHARD;
        }
        return shards.of(command.accountId());
    }

    /** The sender's shard of a cross-shard credit (where its claim is written). */
    public int senderShardOf(AccountCommand command) {
        return shards.of(command.sourceAccountId());
    }

    public boolean crossShard(AccountCommand command) {
        return shardOf(command) == BatchProcessing.MULTI_SHARD;
    }
}
