package ua.edu.transfer.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ua.edu.transfer.account.domain.Account;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface AccountRepository extends JpaRepository<Account, UUID>, JpaSpecificationExecutor<Account> {

    /**
     * SELECT ... FOR NO KEY UPDATE: saga operations on one account run one at a time. The lock excludes any change of the
     * row but does not conflict with FOR KEY SHARE, the foreign-key check PostgreSQL does when a booking or reservation
     * referencing the account is inserted (the account key never changes). With FOR UPDATE (what PESSIMISTIC_WRITE generates)
     * a deferred credit to an account held by another transaction would wait for it.
     */
    @Query(value = "SELECT * FROM accounts WHERE id = :id FOR NO KEY UPDATE", nativeQuery = true)
    Optional<Account> lockById(@Param("id") UUID id);

    /**
     * SELECT ... ORDER BY id FOR NO KEY UPDATE: the accounts of a command batch in one query, in id order (PostgreSQL locks
     * rows after sorting). A stable order means no deadlocks between batches. Lock mode as in lockById.
     */
    @Query(value = "SELECT id FROM accounts WHERE id IN (:ids) ORDER BY id FOR NO KEY UPDATE", nativeQuery = true)
    List<UUID> lockAllInIdOrder(@Param("ids") Collection<UUID> ids);

    /** Like {@link #lockAllInIdOrder}, but skips accounts locked by other transactions (CreditFolder never waits). */
    @Query(value = "SELECT id FROM accounts WHERE id IN (:ids) ORDER BY id FOR NO KEY UPDATE SKIP LOCKED", nativeQuery = true)
    List<UUID> lockAllInIdOrderSkipLocked(@Param("ids") Collection<UUID> ids);
}
