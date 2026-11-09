package ua.edu.transfer.account.saga;

import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import ua.edu.transfer.account.domain.FundReservation;
import ua.edu.transfer.account.saga.AccountCommandHandler.Channel;
import ua.edu.transfer.account.sharding.Shards;

import java.util.Optional;

/**
 * v1/v2 CreditBeneficiary when the beneficiary is in another shard than the sender's reservation. No transaction spans
 * the two databases, so the step is a short protocol over local transactions ({@link CreditSteps}):
 * <ol>
 *   <li>sender's shard: the reservation (active) gets a credit claim; commit. From now on it cannot be released, and
 *       ConfirmDebit is allowed, as after a credit booked in the same database;</li>
 *   <li>sender's shard: the reservation is locked again (a redelivery of the command waits here) and, while it is held,</li>
 *   <li>beneficiary's shard, own transaction: the usual checks, the booking and the Credited reply, or a refusal;</li>
 *   <li>after a refusal, still under the reservation lock: the claim is cleared and CreditFailed replied.</li>
 * </ol>
 * The processed_messages mark is written with the reply, in whichever shard replied; both shards are checked. A crash
 * after step 1 leaves the claim: the redelivered command finishes the credit. If the beneficiary's shard stays down past
 * the retries, the claim stays and the orchestrator's compensation (ReleaseFunds) is refused: the transfer goes to
 * reconciliation (transfer state CREDIT_IN_FLIGHT) instead of risking a credit without a debit.
 */
@Component
public class CrossShardCredit {

    private final CreditSteps steps;
    private final Shards shards;
    private final TransactionTemplate tx;
    private final TransactionTemplate otherShardTx;

    CrossShardCredit(CreditSteps steps, Shards shards, PlatformTransactionManager transactionManager) {
        this.steps = steps;
        this.shards = shards;
        this.tx = new TransactionTemplate(transactionManager);
        this.otherShardTx = new TransactionTemplate(transactionManager);
        this.otherShardTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public CommandResult credit(AccountCommand command, Channel channel) {
        int senderShard = shards.of(command.sourceAccountId());
        int beneficiaryShard = shards.of(command.accountId());
        CommandResult answered = shards.call(senderShard, () -> tx.execute(status -> steps.claimCredit(command, channel)));
        if (answered != null) {
            return answered;
        }
        return shards.call(senderShard, () -> tx.execute(status -> {
            Optional<FundReservation> reservation = steps.lockClaimed(command);
            if (reservation.isEmpty()) {
                return CommandResult.of(CommandResult.Status.DUPLICATE);
            }
            CreditSteps.DestinationOutcome outcome = shards.callInNewTransaction(beneficiaryShard, otherShardTx,
                    beneficiaryStatus -> {
                        CreditSteps.DestinationOutcome result = steps.creditClaimed(command, channel);
                        if (result.refusal() != null) {
                            beneficiaryStatus.setRollbackOnly();
                        }
                        return result;
                    });
            return outcome.refusal() == null ? outcome.result()
                    : steps.refuseClaimed(command, channel, reservation.get(), outcome.refusal());
        }));
    }
}
