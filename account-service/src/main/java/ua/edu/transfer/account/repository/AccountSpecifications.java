package ua.edu.transfer.account.repository;

import jakarta.persistence.criteria.Predicate;
import org.springframework.data.jpa.domain.Specification;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.dto.AccountFilter;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public final class AccountSpecifications {

    private AccountSpecifications() {
    }

    /** Keyset position: accounts after (createdAt, id) in descending order. */
    public static Specification<Account> before(Instant createdAt, UUID id) {
        return (root, query, cb) -> cb.or(cb.lessThan(root.get("createdAt"), createdAt),
                cb.and(cb.equal(root.get("createdAt"), createdAt), cb.lessThan(root.<UUID>get("id"), id)));
    }

    public static Specification<Account> from(AccountFilter filter) {
        return (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();
            if (filter.ownerId() != null) {
                predicates.add(cb.equal(root.get("ownerId"), filter.ownerId()));
            }
            if (filter.status() != null) {
                predicates.add(cb.equal(root.get("status"), filter.status()));
            }
            if (filter.currency() != null) {
                predicates.add(cb.equal(root.get("currency"), filter.currency()));
            }
            if (filter.minBalance() != null) {
                predicates.add(cb.greaterThanOrEqualTo(root.get("balance"), filter.minBalance()));
            }
            if (filter.maxBalance() != null) {
                predicates.add(cb.lessThanOrEqualTo(root.get("balance"), filter.maxBalance()));
            }
            return cb.and(predicates.toArray(Predicate[]::new));
        };
    }
}
