package ua.edu.transfer.account.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.dto.AccountFilter;
import ua.edu.transfer.account.dto.ScrollCursor;
import ua.edu.transfer.account.sharding.ShardUnavailableException;
import ua.edu.transfer.account.sharding.Shards;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Account lists. Without sharding a plain query ({@link AccountService#search}). With sharding a scatter-gather: every
 * shard returns its first offset + size accounts in the requested order, the lists are merged in that order and the page
 * is cut out; the total is the sum of the shards' totals.
 * <p>
 * Keyset listing ({@link #scroll}): every shard returns its first size accounts after the cursor, so a deep position
 * costs as much as the first one. With sharding a shard that is down is left out and reported
 * ({@link Listing#unavailableShards()}), so the other shards' accounts are still listed.
 */
@Component
public class AccountSearch {

    private static final Logger log = LoggerFactory.getLogger(AccountSearch.class);

    /** Sortable fields ({@link AccountService#SORTABLE}) for merging the shards' results. */
    private static final Map<String, Function<Account, Comparable>> FIELDS = Map.of(
            "createdAt", Account::getCreatedAt,
            "name", Account::getName,
            "balance", Account::getBalance,
            "currency", Account::getCurrency,
            "status", Account::getStatus);

    /** {@link AccountService#SCROLL_ORDER} in Java: the id as PostgreSQL orders uuids (bytes = hex text). */
    private static final Comparator<Account> SCROLL_ORDER = Comparator.comparing(Account::getCreatedAt)
            .thenComparing(account -> account.getId().toString()).reversed();

    /** A list, and the shards that could not be read for it (empty: complete). */
    public record Listing<T>(T result, List<Integer> unavailableShards) {
        public boolean partial() {
            return !unavailableShards.isEmpty();
        }
    }

    /** One keyset page: the accounts and the cursor of the next page (null: no more). */
    public record Scroll(List<Account> content, String nextCursor) {
    }

    private final AccountService accounts;
    private final Shards shards;

    public AccountSearch(AccountService accounts, Shards shards) {
        this.accounts = accounts;
        this.shards = shards;
    }

    public Page<Account> search(AccountFilter filter, Pageable pageable) {
        return list(filter, pageable).result();
    }

    public Listing<Page<Account>> list(AccountFilter filter, Pageable pageable) {
        if (!shards.enabled()) {
            return new Listing<>(accounts.search(filter, pageable), List.of());
        }
        int needed = Math.toIntExact(pageable.getOffset() + pageable.getPageSize());
        Pageable head = PageRequest.of(0, needed, pageable.getSort());
        List<Account> merged = new ArrayList<>();
        List<Integer> unavailable = new ArrayList<>();
        long total = 0;
        for (int shard = 0; shard < shards.count(); shard++) {
            Page<Account> page = fromShard(shard, unavailable, () -> accounts.search(filter, head));
            if (page != null) {
                merged.addAll(page.getContent());
                total += page.getTotalElements();
            }
        }
        merged.sort(comparator(pageable.getSort()));
        int from = (int) Math.min(pageable.getOffset(), merged.size());
        int to = Math.min(from + pageable.getPageSize(), merged.size());
        return new Listing<>(new PageImpl<>(new ArrayList<>(merged.subList(from, to)), pageable, total), unavailable);
    }

    public Listing<Scroll> scroll(AccountFilter filter, String cursor, int size) {
        ScrollCursor after = cursor == null || cursor.isBlank() ? null : ScrollCursor.decode(cursor);
        // one more than asked: whether a next page exists
        int limit = size + 1;
        List<Account> merged = new ArrayList<>();
        List<Integer> unavailable = new ArrayList<>();
        for (int shard = 0; shard < shards.count(); shard++) {
            List<Account> part = shards.enabled()
                    ? fromShard(shard, unavailable, () -> accounts.scroll(filter, after, limit))
                    : accounts.scroll(filter, after, limit);
            if (part != null) {
                merged.addAll(part);
            }
        }
        merged.sort(SCROLL_ORDER);
        List<Account> page = new ArrayList<>(merged.subList(0, Math.min(size, merged.size())));
        String next = merged.size() > size && !page.isEmpty()
                ? new ScrollCursor(page.get(page.size() - 1).getCreatedAt(), page.get(page.size() - 1).getId()).encode()
                : null;
        return new Listing<>(new Scroll(page, next), unavailable);
    }

    /** A shard's part of a list, or null (and the shard reported) when its database cannot be reached. */
    private <T> T fromShard(int shard, List<Integer> unavailable, Supplier<T> read) {
        try {
            return shards.call(shard, read);
        } catch (ShardUnavailableException | DataAccessException | TransactionException exception) {
            log.warn("Account list without shard {}: {}", shard, exception.toString());
            unavailable.add(shard);
            return null;
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Comparator<Account> comparator(Sort sort) {
        Comparator<Account> result = (first, second) -> 0;
        for (Sort.Order order : sort) {
            Function<Account, Comparable> field = FIELDS.get(order.getProperty());
            if (field == null) {
                continue; // rejected by AccountService.search already
            }
            Comparator<Account> byField = Comparator.comparing(field, Comparator.nullsLast(Comparator.naturalOrder()));
            result = result.thenComparing(order.isAscending() ? byField : byField.reversed());
        }
        return result.thenComparing(Account::getId);
    }
}
