package ua.edu.transfer.transfers.repository;

import jakarta.persistence.criteria.Predicate;
import org.springframework.data.jpa.domain.Specification;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.dto.TransferFilter;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public final class TransferSpecifications {

    private TransferSpecifications() {
    }

    /** @param initiatorId when not null, only this user's transfers (a client sees only its own) */
    public static Specification<Transfer> from(TransferFilter filter, UUID initiatorId) {
        return (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();
            if (initiatorId != null) {
                predicates.add(cb.equal(root.get("initiatorId"), initiatorId));
            }
            if (filter.sourceAccountId() != null) {
                predicates.add(cb.equal(root.get("sourceAccountId"), filter.sourceAccountId()));
            }
            if (filter.destinationAccountId() != null) {
                predicates.add(cb.equal(root.get("destinationAccountId"), filter.destinationAccountId()));
            }
            if (filter.status() != null) {
                predicates.add(cb.equal(root.get("status"), filter.status()));
            }
            if (filter.currency() != null) {
                predicates.add(cb.equal(root.get("currency"), filter.currency()));
            }
            if (filter.from() != null) {
                predicates.add(cb.greaterThanOrEqualTo(root.get("createdAt"), filter.from()));
            }
            if (filter.to() != null) {
                predicates.add(cb.lessThan(root.get("createdAt"), filter.to()));
            }
            return cb.and(predicates.toArray(Predicate[]::new));
        };
    }
}
