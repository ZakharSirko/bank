package ua.edu.transfer.common.persistence;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Write-only rows of a transaction (outbox messages, transfer history) inserted together just before its commit, one
 * multi-row {@code INSERT ... RETURNING id} per table, instead of one IDENTITY insert per row (Hibernate cannot batch
 * IDENTITY inserts). Off by default (app.persistence.deferred-inserts, DEFERRED_INSERTS): callers then insert as before.
 * <ul>
 *   <li><b>Order</b>: rows are inserted in the order they were added; the ids returned must ascend in that order,
 *       otherwise the transaction fails (checked on every insert). The insert still runs inside the transaction, while
 *       its row locks are held, so per-key order across transactions is the same as with immediate inserts.</li>
 *   <li><b>Scope</b>: the queue belongs to the current transaction (a synchronization of it): a nested REQUIRES_NEW
 *       transaction (e.g. another shard) has its own; a rollback discards it.</li>
 *   <li><b>Readers</b>: rows are not in the table until the commit. Only tables nobody reads back in the same
 *       transaction may use it; a reader of such a row checks {@link #pending} first.</li>
 * </ul>
 */
@Component
public class DeferredInserts {

    /** PostgreSQL allows 65 535 bind parameters per statement. */
    private static final int MAX_PARAMETERS = 60_000;

    private final JdbcTemplate jdbc;
    private final boolean enabled;

    public DeferredInserts(JdbcTemplate jdbc, @Value("${app.persistence.deferred-inserts:false}") boolean enabled) {
        this.jdbc = jdbc;
        this.enabled = enabled;
    }

    public boolean enabled() {
        return enabled;
    }

    /** Queues a row; columns must be the same for every row of a table. Requires an active transaction. */
    public void add(String table, List<String> columns, Object... values) {
        if (columns.size() != values.length) {
            throw new IllegalArgumentException("columns and values of " + table + " differ in number");
        }
        queue().add(table, columns, values);
    }

    /** Whether a queued (not yet inserted) row of this transaction matches. */
    public boolean pending(String table, Predicate<Object[]> match) {
        Queue queue = current();
        return queue != null && queue.rows(table).stream().anyMatch(match);
    }

    private Queue queue() {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            throw new IllegalStateException("Deferred inserts need an active transaction");
        }
        Queue queue = current();
        if (queue == null) {
            queue = new Queue();
            TransactionSynchronizationManager.registerSynchronization(queue);
        }
        return queue;
    }

    private Queue current() {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            return null;
        }
        for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
            if (synchronization instanceof Queue queue && queue.owner == this) {
                return queue;
            }
        }
        return null;
    }

    /** One table's columns and its rows in insert order. */
    private record Table(List<String> columns, List<Object[]> rows) {
    }

    /** The queue of one transaction; flushed in beforeCommit (in the transaction, on its connection). */
    private final class Queue implements TransactionSynchronization {

        final DeferredInserts owner = DeferredInserts.this;
        final Map<String, Table> tables = new LinkedHashMap<>();

        void add(String table, List<String> columns, Object[] values) {
            Table rows = tables.computeIfAbsent(table, name -> new Table(List.copyOf(columns), new ArrayList<>()));
            if (!rows.columns().equals(columns)) {
                throw new IllegalArgumentException("Other columns for " + table + ": " + columns);
            }
            rows.rows().add(values);
        }

        List<Object[]> rows(String table) {
            Table rows = tables.get(table);
            return rows == null ? List.of() : Collections.unmodifiableList(rows.rows());
        }

        @Override
        public void beforeCommit(boolean readOnly) {
            tables.forEach(DeferredInserts.this::insert);
            tables.clear();
        }
    }

    /** The rows of one table, chunked by the parameter limit; fails when the returned ids do not follow the row order. */
    void insert(String table, Table rows) {
        int width = rows.columns().size();
        int perStatement = Math.max(1, MAX_PARAMETERS / width);
        String head = "INSERT INTO " + table + " (" + String.join(", ", rows.columns()) + ") VALUES ";
        String row = "(" + String.join(", ", Collections.nCopies(width, "?")) + ")";
        long previous = Long.MIN_VALUE;
        for (int from = 0; from < rows.rows().size(); from += perStatement) {
            List<Object[]> chunk = rows.rows().subList(from, Math.min(rows.rows().size(), from + perStatement));
            String sql = head + String.join(", ", Collections.nCopies(chunk.size(), row)) + " RETURNING id";
            Object[] parameters = new Object[chunk.size() * width];
            for (int index = 0; index < chunk.size(); index++) {
                System.arraycopy(chunk.get(index), 0, parameters, index * width, width);
            }
            List<Long> ids = jdbc.queryForList(sql, Long.class, parameters);
            for (Long id : ids) {
                if (id <= previous) {
                    throw new IllegalStateException("Ids of " + table + " not in insert order: " + previous + " then " + id);
                }
                previous = id;
            }
        }
    }
}
