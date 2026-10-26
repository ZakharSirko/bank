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
     * SELECT ... FOR NO KEY UPDATE: операції саги над одним рахунком виконуються послідовно. Замок виключний для будь-яких
     * змін рядка, але не конфліктує з FOR KEY SHARE - перевіркою зовнішнього ключа, яку PostgreSQL робить при вставці
     * проводки чи резерву, що посилається на рахунок (ключ рахунку ніколи не змінюється). Інакше відкладене зарахування на
     * рахунок, який тримає інша транзакція, чекало б на неї (FOR UPDATE, як генерує PESSIMISTIC_WRITE, конфліктує з ним).
     */
    @Query(value = "SELECT * FROM accounts WHERE id = :id FOR NO KEY UPDATE", nativeQuery = true)
    Optional<Account> lockById(@Param("id") UUID id);

    /**
     * SELECT ... ORDER BY id FOR NO KEY UPDATE: рахунки пачки команд одним запитом у порядку id (у PostgreSQL замки
     * накладаються на вже відсортовані рядки). Сталий порядок - без взаємоблокувань між пачками. Режим - як у lockById.
     */
    @Query(value = "SELECT id FROM accounts WHERE id IN (:ids) ORDER BY id FOR NO KEY UPDATE", nativeQuery = true)
    List<UUID> lockAllInIdOrder(@Param("ids") Collection<UUID> ids);

    /** Як {@link #lockAllInIdOrder}, але рахунки, заблоковані іншими транзакціями, пропускаються (CreditFolder не чекає). */
    @Query(value = "SELECT id FROM accounts WHERE id IN (:ids) ORDER BY id FOR NO KEY UPDATE SKIP LOCKED", nativeQuery = true)
    List<UUID> lockAllInIdOrderSkipLocked(@Param("ids") Collection<UUID> ids);
}
