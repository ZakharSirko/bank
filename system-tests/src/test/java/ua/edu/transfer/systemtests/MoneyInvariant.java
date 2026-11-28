package ua.edu.transfer.systemtests;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * The money invariant, checked directly in the databases (not through the API):
 * <ol>
 *   <li>sum of balances = sum of deposits = CREDIT - DEBIT in the ledger (money neither appears nor disappears);</li>
 *   <li>no negative balance or reservation; an account's reserved amount = the sum of its active reservations;</li>
 *   <li>every transfer agrees with its bookings: COMPLETED has both CREDIT and DEBIT; REJECTED/FAILED have no booking and
 *       hold no reservation; ACTION_REQUIRED is allowed (an operator reconciles it) but reported.</li>
 * </ol>
 */
final class MoneyInvariant {

    private MoneyInvariant() {
    }

    static List<String> violations(BankStack stack, Map<UUID, String> transfers) throws SQLException {
        List<String> problems = new ArrayList<>();
        try (Connection acc = stack.db("account_db")) {
            // balances plus credits not folded yet (app.credits.mode=DEFERRED; none in DIRECT), in one snapshot
            BigDecimal balances = one(acc, "SELECT (SELECT coalesce(sum(balance), 0) FROM accounts)"
                    + " + (SELECT coalesce(sum(amount), 0) FROM ledger_entries WHERE applied_at IS NULL)");
            BigDecimal deposits = one(acc, "SELECT coalesce(sum(amount), 0) FROM deposits");
            BigDecimal net = one(acc, "SELECT coalesce(sum(CASE direction WHEN 'CREDIT' THEN amount ELSE -amount END), 0) FROM ledger_entries");
            if (balances.compareTo(deposits) != 0 || net.compareTo(deposits) != 0) {
                problems.add("money: balances+pending=" + balances + " deposits=" + deposits + " ledger CREDIT-DEBIT=" + net);
            }
            BigDecimal negative = one(acc, "SELECT count(*) FROM accounts WHERE balance < 0 OR reserved < 0 OR reserved > balance");
            if (negative.signum() != 0) {
                problems.add(negative + " account(s) with negative balance/reserve or reserve above balance");
            }
            BigDecimal reserveMismatch = one(acc, """
                    SELECT count(*) FROM accounts a WHERE a.reserved <> coalesce((SELECT sum(r.amount) FROM fund_reservations r
                        WHERE r.account_id = a.id AND r.status = 'RESERVED'), 0)""");
            if (reserveMismatch.signum() != 0) {
                problems.add(reserveMismatch + " account(s) where reserved differs from active reservations");
            }
            for (Map.Entry<UUID, String> transfer : transfers.entrySet()) {
                long credits = count(acc,
                        "SELECT count(*) FROM ledger_entries WHERE transfer_id = ? AND direction = 'CREDIT'", transfer.getKey());
                long debits = count(acc,
                        "SELECT count(*) FROM ledger_entries WHERE transfer_id = ? AND direction = 'DEBIT'", transfer.getKey());
                long held = count(acc,
                        "SELECT count(*) FROM fund_reservations WHERE transfer_id = ? AND status = 'RESERVED'", transfer.getKey());
                switch (transfer.getValue()) {
                    case "COMPLETED" -> {
                        if (credits != 1 || debits != 1 || held != 0) {
                            problems.add(transfer + ": credits=" + credits + " debits=" + debits + " held=" + held);
                        }
                    }
                    case "REJECTED", "FAILED" -> {
                        if (credits != 0 || debits != 0 || held != 0) {
                            problems.add(transfer + ": credits=" + credits + " debits=" + debits + " held=" + held);
                        }
                    }
                    case "ACTION_REQUIRED" -> { } // outcome left to operator reconciliation; the money was checked in total above
                    default -> problems.add(transfer + ": not settled");
                }
            }
        }
        return problems;
    }

    static Map<String, Long> countByStatus(Collection<String> statuses) {
        Map<String, Long> counts = new java.util.TreeMap<>();
        statuses.forEach(status -> counts.merge(status, 1L, Long::sum));
        return counts;
    }

    private static BigDecimal one(Connection connection, String sql) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getBigDecimal(1);
        }
    }

    private static long count(Connection connection, String sql, UUID id) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }
}
