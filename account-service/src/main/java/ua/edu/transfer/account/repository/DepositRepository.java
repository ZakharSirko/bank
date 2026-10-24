package ua.edu.transfer.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ua.edu.transfer.account.domain.Deposit;

import java.util.Optional;
import java.util.UUID;

public interface DepositRepository extends JpaRepository<Deposit, UUID> {

    Optional<Deposit> findByCreatedByAndIdempotencyKey(UUID createdBy, String idempotencyKey);
}
