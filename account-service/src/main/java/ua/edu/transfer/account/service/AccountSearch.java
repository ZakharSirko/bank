package ua.edu.transfer.account.service;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.dto.AccountFilter;
import ua.edu.transfer.account.sharding.Shards;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Account lists. Without sharding a plain query ({@link AccountService#search}). With sharding a scatter-gather: every
 * shard returns its first offset + size accounts in the requested order, the lists are merged in that order and the page
 * is cut out; the total is the sum of the shards' totals.
 */
@Component
public class AccountSearch {

    /** Sortable fields ({@link AccountService#SORTABLE}) for merging the shards' results. */
    private static final Map<String, Function<Account, Comparable>> FIELDS = Map.of(
            "createdAt", Account::getCreatedAt,
            "name", Account::getName,
            "balance", Account::getBalance,
            "currency", Account::getCurrency,
            "status", Account::getStatus);

    private final AccountService accounts;
    private final Shards shards;

    public AccountSearch(AccountService accounts, Shards shards) {
        this.accounts = accounts;
        this.shards = shards;
    }

    public Page<Account> search(AccountFilter filter, Pageable pageable) {
        if (!shards.enabled()) {
            return accounts.search(filter, pageable);
        }
        int needed = Math.toIntExact(pageable.getOffset() + pageable.getPageSize());
        Pageable head = PageRequest.of(0, needed, pageable.getSort());
        List<Account> merged = new ArrayList<>();
        long total = 0;
        for (int shard = 0; shard < shards.count(); shard++) {
            Page<Account> page = shards.call(shard, () -> accounts.search(filter, head));
            merged.addAll(page.getContent());
            total += page.getTotalElements();
        }
        merged.sort(comparator(pageable.getSort()));
        int from = (int) Math.min(pageable.getOffset(), merged.size());
        int to = Math.min(from + pageable.getPageSize(), merged.size());
        return new PageImpl<>(new ArrayList<>(merged.subList(from, to)), pageable, total);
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
