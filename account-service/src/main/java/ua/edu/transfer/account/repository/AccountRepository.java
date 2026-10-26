package ua.edu.transfer.account.repository;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ua.edu.transfer.account.domain.Account;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface AccountRepository extends JpaRepository<Account, UUID>, JpaSpecificationExecutor<Account> {

    /** SELECT ... FOR UPDATE: операції саги над одним рахунком виконуються послідовно. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select a from Account a where a.id = :id")
    Optional<Account> lockById(@Param("id") UUID id);

    /**
     * SELECT ... ORDER BY id FOR UPDATE: рахунки пачки команд одним запитом у порядку id (у PostgreSQL замки накладаються
     * на вже відсортовані рядки). Сталий порядок - без взаємоблокувань між пачками.
     */
    @Query(value = "SELECT id FROM accounts WHERE id IN (:ids) ORDER BY id FOR UPDATE", nativeQuery = true)
    List<UUID> lockAllInIdOrder(@Param("ids") Collection<UUID> ids);
}
