package ua.edu.transfer.account.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.sharding.Shards;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * The money invariant: no money appears or disappears inside the bank. Per shard:
 * <pre>
 *   balances + unapplied (deferred) credits + credits sent to other accounts and not returned (outgoing SENT)
 *     - credits received from them (incoming) - deposits = net
 * </pre>
 * A shard where every transfer is local or asynchronous nets to 0 on its own; a v1/v2 transfer across shards credits one
 * shard and debits the other, so only the sum over all shards is 0. Money in transit = sent - received over all shards.
 * Each shard is read in its own snapshot, so the totals are exact only with no transfer in flight (after a run drains).
 */
@Component
public class MoneyInvariant {

    public record Shard(int shard, BigDecimal balances, BigDecimal unappliedCredits, BigDecimal creditsSent,
                        BigDecimal creditsReceived, BigDecimal deposits, long activeReservations) {
        public BigDecimal net() {
            return balances.add(unappliedCredits).add(creditsSent).subtract(creditsReceived).subtract(deposits);
        }
    }

    public record Result(List<Shard> shards, BigDecimal net, BigDecimal inTransit, long activeReservations) {
        public boolean balanced() {
            return net.signum() == 0;
        }
    }

    private final Shards shards;
    private final JdbcTemplate jdbc;

    public MoneyInvariant(Shards shards, JdbcTemplate jdbc) {
        this.shards = shards;
        this.jdbc = jdbc;
    }

    public Result check() {
        List<Shard> parts = new ArrayList<>();
        BigDecimal net = BigDecimal.ZERO;
        BigDecimal inTransit = BigDecimal.ZERO;
        long reservations = 0;
        for (int shard = 0; shard < shards.count(); shard++) {
            int index = shard;
            Shard part = shards.call(shard, () -> jdbc.queryForObject("""
                    SELECT (SELECT coalesce(sum(balance), 0) FROM accounts),
                           (SELECT coalesce(sum(amount), 0) FROM ledger_entries WHERE applied_at IS NULL),
                           (SELECT coalesce(sum(amount), 0) FROM outgoing_credits WHERE status = 'SENT'),
                           (SELECT coalesce(sum(amount), 0) FROM incoming_credits),
                           (SELECT coalesce(sum(amount), 0) FROM deposits),
                           (SELECT count(*) FROM fund_reservations WHERE status = 'RESERVED')
                    """, (rs, rowNum) -> new Shard(index, rs.getBigDecimal(1), rs.getBigDecimal(2), rs.getBigDecimal(3),
                    rs.getBigDecimal(4), rs.getBigDecimal(5), rs.getLong(6))));
            parts.add(part);
            net = net.add(part.net());
            inTransit = inTransit.add(part.creditsSent()).subtract(part.creditsReceived());
            reservations += part.activeReservations();
        }
        return new Result(parts, net, inTransit, reservations);
    }
}
