package ua.edu.transfer.account.saga;

import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import ua.edu.transfer.account.domain.FundReservation;
import ua.edu.transfer.account.saga.AccountCommandHandler.Channel;
import ua.edu.transfer.account.sharding.Shards;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * v1/v2 CreditBeneficiary when the beneficiary is in another shard than the sender's reservation. No transaction spans
 * the two databases, so the step is a short protocol over local transactions ({@link CreditSteps}):
 * <ol>
 *   <li>sender's shard: the reservation (active) gets a credit claim; commit. From now on it cannot be released, and
 *       ConfirmDebit is allowed, as after a credit booked in the same database;</li>
 *   <li>sender's shard: the transfer's cross-shard credit lock (an advisory lock, also taken by step 1, so a redelivery
 *       of the command waits here) and, while it is held,</li>
 *   <li>beneficiary's shard, own transaction: the usual checks, the booking and the Credited reply; a refusal writes
 *       nothing there;</li>
 *   <li>after a refusal, still under the reservation lock: the claim is cleared and CreditFailed replied.</li>
 * </ol>
 * The processed_messages mark is written with the reply, in whichever shard replied; both shards are checked. A crash
 * after step 1 leaves the claim: the redelivered command finishes the credit. If the beneficiary's shard stays down past
 * the retries, the claim stays and the orchestrator's compensation (ReleaseFunds) is refused: the transfer goes to
 * reconciliation (transfer state CREDIT_IN_FLIGHT) instead of risking a credit without a debit.
 * <p>
 * Several credits of a Kafka batch between the same two shards share the transactions of each step ({@link #creditAll}):
 * one commit per step and group instead of one per credit. Step 2 writes nothing unless a credit is refused, so its
 * commit usually needs no WAL flush. Locks are taken in transfer-id order, as in the single-shard batches.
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
        return creditAll(List.of(command), channel).get(0);
    }

    /**
     * Step 1 inside a transaction of the sender's shard that is open anyway (a batch group): true when the credit is
     * claimed there, so {@link #creditAll} need not run step 1 for it.
     */
    public boolean claimInTransaction(AccountCommand command, Channel channel) {
        return steps.claimCredit(command, channel) == null;
    }

    /** @return the result of each command, in the order given */
    public List<CommandResult> creditAll(List<AccountCommand> commands, Channel channel) {
        return creditAll(commands, channel, Collections.nCopies(commands.size(), false));
    }

    /** @param claimed per command: its claim already committed ({@link #claimInTransaction}) */
    public List<CommandResult> creditAll(List<AccountCommand> commands, Channel channel, List<Boolean> claimed) {
        Map<List<Integer>, List<Integer>> groups = new LinkedHashMap<>();
        for (int index = 0; index < commands.size(); index++) {
            AccountCommand command = commands.get(index);
            groups.computeIfAbsent(List.of(shards.of(command.sourceAccountId()), shards.of(command.accountId())),
                    key -> new ArrayList<>()).add(index);
        }
        CommandResult[] results = new CommandResult[commands.size()];
        groups.forEach((pair, indices) -> creditGroup(pair.get(0), pair.get(1), commands, indices, channel, claimed,
                results));
        return Arrays.asList(results);
    }

    private void creditGroup(int senderShard, int beneficiaryShard, List<AccountCommand> commands, List<Integer> indices,
                             Channel channel, List<Boolean> alreadyClaimed, CommandResult[] results) {
        List<Integer> ordered = new ArrayList<>(indices);
        ordered.sort(Comparator.comparing(index -> commands.get(index).transferId()));
        List<Integer> toClaim = ordered.stream().filter(index -> !alreadyClaimed.get(index)).toList();
        // 1. claims, one commit in the sender's shard (none when all were claimed with a batch group already)
        List<Integer> newlyClaimed = toClaim.isEmpty() ? List.of() : shards.call(senderShard, () -> tx.execute(status -> {
            List<Integer> pending = new ArrayList<>();
            for (int index : toClaim) {
                CommandResult answered = steps.claimCredit(commands.get(index), channel);
                if (answered == null) {
                    pending.add(index);
                } else {
                    results[index] = answered;
                }
            }
            return pending;
        }));
        List<Integer> claimed = ordered.stream().filter(index -> alreadyClaimed.get(index) || newlyClaimed.contains(index))
                .toList();
        if (claimed.isEmpty()) {
            return;
        }
        // 2.-4. under the reservation locks: the credits in the beneficiary's shard, then the refusals here
        shards.run(senderShard, () -> tx.executeWithoutResult(status -> {
            Map<Integer, FundReservation> locked = new LinkedHashMap<>();
            for (int index : claimed) {
                Optional<FundReservation> reservation = steps.lockClaimed(commands.get(index));
                if (reservation.isPresent()) {
                    locked.put(index, reservation.get());
                } else {
                    results[index] = CommandResult.of(CommandResult.Status.DUPLICATE);
                }
            }
            if (locked.isEmpty()) {
                return;
            }
            Map<Integer, String> refused = shards.callInNewTransaction(beneficiaryShard, otherShardTx, beneficiary -> {
                steps.lockBeneficiaries(locked.keySet().stream().map(index -> commands.get(index).accountId()).toList());
                Map<Integer, String> refusals = new LinkedHashMap<>();
                for (int index : locked.keySet()) {
                    CreditSteps.DestinationOutcome outcome = steps.creditClaimed(commands.get(index), channel, locked.get(index).getAmount());
                    if (outcome.refusal() != null) {
                        refusals.put(index, outcome.refusal());
                    } else {
                        results[index] = outcome.result();
                    }
                }
                return refusals;
            });
            refused.forEach((index, reason) ->
                    results[index] = steps.refuseClaimed(commands.get(index), channel, locked.get(index), reason));
        }));
    }
}
