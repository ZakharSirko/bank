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

    public static Specification<Account> from(AccountFilter f) {
        return (root, query, cb) -> {
            List<Predicate> p = new ArrayList<>();
            if (f.ownerId() != null) {
                p.add(cb.equal(root.get("ownerId"), f.ownerId()));
            }
            if (f.status() != null) {
                p.add(cb.equal(root.get("status"), f.status()));
            }
            if (f.currency() != null) {
                p.add(cb.equal(root.get("currency"), f.currency()));
            }
            if (f.minBalance() != null) {
                p.add(cb.greaterThanOrEqualTo(root.get("balance"), f.minBalance()));
            }
            if (f.maxBalance() != null) {
                p.add(cb.lessThanOrEqualTo(root.get("balance"), f.maxBalance()));
            }
            return cb.and(p.toArray(Predicate[]::new));
        };
    }
}
