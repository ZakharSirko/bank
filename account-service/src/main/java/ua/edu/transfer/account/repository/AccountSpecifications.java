package ua.edu.transfer.account.repository;

import jakarta.persistence.criteria.Predicate;
import org.springframework.data.jpa.domain.Specification;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.dto.AccountFilter;

import java.util.ArrayList;
import java.util.List;

public final class AccountSpecifications {

    private AccountSpecifications() {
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
