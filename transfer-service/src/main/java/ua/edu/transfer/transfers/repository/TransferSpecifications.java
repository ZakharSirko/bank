package ua.edu.transfer.transfers.repository;

import jakarta.persistence.criteria.Predicate;
import org.springframework.data.jpa.domain.Specification;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.dto.TransferFilter;

import java.util.ArrayList;
import java.util.List;

public final class TransferSpecifications {

    private TransferSpecifications() {
    }

    public static Specification<Transfer> from(TransferFilter f) {
        return (root, query, cb) -> {
            List<Predicate> p = new ArrayList<>();
            if (f.sourceAccountId() != null) {
                p.add(cb.equal(root.get("sourceAccountId"), f.sourceAccountId()));
            }
            if (f.destinationAccountId() != null) {
                p.add(cb.equal(root.get("destinationAccountId"), f.destinationAccountId()));
            }
            if (f.status() != null) {
                p.add(cb.equal(root.get("status"), f.status()));
            }
            if (f.currency() != null) {
                p.add(cb.equal(root.get("currency"), f.currency()));
            }
            if (f.from() != null) {
                p.add(cb.greaterThanOrEqualTo(root.get("createdAt"), f.from()));
            }
            if (f.to() != null) {
                p.add(cb.lessThan(root.get("createdAt"), f.to()));
            }
            return cb.and(p.toArray(Predicate[]::new));
        };
    }
}
