package ua.edu.transfer.account.sharding;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.TransactionStatus;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;

/**
 * Transactions of one shard for code that starts its own transactions and knows nothing about shards (the common
 * OutboxPublisher): the shard context is set from the start of a transaction until its end, then restored.
 */
final class ShardBoundTransactionManager implements PlatformTransactionManager {

    private static final ThreadLocal<Deque<Integer>> SAVED = ThreadLocal.withInitial(ArrayDeque::new);
    private static final int NONE = -1;

    private final PlatformTransactionManager delegate;
    private final int shard;

    ShardBoundTransactionManager(PlatformTransactionManager delegate, int shard) {
        this.delegate = delegate;
        this.shard = shard;
    }

    @Override
    public TransactionStatus getTransaction(TransactionDefinition definition) throws TransactionException {
        Integer current = ShardContext.current();
        if (current != null && current != shard) {
            throw new IllegalStateException("A shard " + shard + " transaction started inside shard " + current);
        }
        Integer previous = ShardContext.set(shard);
        try {
            TransactionStatus status = delegate.getTransaction(definition);
            SAVED.get().push(previous == null ? NONE : previous);
            return status;
        } catch (RuntimeException | Error exception) {
            ShardContext.set(previous);
            throw exception;
        }
    }

    @Override
    public void commit(TransactionStatus status) throws TransactionException {
        try {
            delegate.commit(status);
        } finally {
            restore();
        }
    }

    @Override
    public void rollback(TransactionStatus status) throws TransactionException {
        try {
            delegate.rollback(status);
        } finally {
            restore();
        }
    }

    private static void restore() {
        int previous = Objects.requireNonNull(SAVED.get().poll(), "unbalanced shard transaction");
        ShardContext.set(previous == NONE ? null : previous);
    }
}
