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
 * Інваріант грошей, перевірений прямо в базах (не через API):
 * <ol>
 *   <li>сума балансів = сума поповнень = CREDIT − DEBIT у ledger (гроші не з'являються і не зникають);</li>
 *   <li>жодного від'ємного балансу чи резерву, резерв рахунку = сума його активних резервів;</li>
 *   <li>кожен переказ узгоджений зі своїми проводками: COMPLETED - є і CREDIT, і DEBIT; REJECTED/FAILED - жодної
 *       проводки і резерв не утримується; ACTION_REQUIRED допустимий (оператор звірить), але потрапляє у звіт.</li>
 * </ol>
 */
final class MoneyInvariant {

    private MoneyInvariant() {
    }

    static List<String> violations(BankStack stack, Map<UUID, String> transfers) throws SQLException {
        List<String> problems = new ArrayList<>();
        try (Connection acc = stack.db("account_db")) {
            // баланси плюс ще не згорнуті зарахування (app.credits.mode=DEFERRED; у DIRECT їх немає) - один знімок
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
            for (Map.Entry<UUID, String> t : transfers.entrySet()) {
                long credits = count(acc, "SELECT count(*) FROM ledger_entries WHERE transfer_id = ? AND direction = 'CREDIT'", t.getKey());
                long debits = count(acc, "SELECT count(*) FROM ledger_entries WHERE transfer_id = ? AND direction = 'DEBIT'", t.getKey());
                long held = count(acc, "SELECT count(*) FROM fund_reservations WHERE transfer_id = ? AND status = 'RESERVED'", t.getKey());
                switch (t.getValue()) {
                    case "COMPLETED" -> {
                        if (credits != 1 || debits != 1 || held != 0) {
                            problems.add(t + ": credits=" + credits + " debits=" + debits + " held=" + held);
                        }
                    }
                    case "REJECTED", "FAILED" -> {
                        if (credits != 0 || debits != 0 || held != 0) {
                            problems.add(t + ": credits=" + credits + " debits=" + debits + " held=" + held);
                        }
                    }
                    case "ACTION_REQUIRED" -> { } // результат на звірку оператору; гроші перевірені сумарно вище
                    default -> problems.add(t + ": not settled");
                }
            }
        }
        return problems;
    }

    static Map<String, Long> countByStatus(Collection<String> statuses) {
        Map<String, Long> counts = new java.util.TreeMap<>();
        statuses.forEach(s -> counts.merge(s, 1L, Long::sum));
        return counts;
    }

    private static BigDecimal one(Connection c, String sql) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getBigDecimal(1);
        }
    }

    private static long count(Connection c, String sql, UUID id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }
}
