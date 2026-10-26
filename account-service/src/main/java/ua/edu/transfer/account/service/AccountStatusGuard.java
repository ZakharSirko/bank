package ua.edu.transfer.account.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * Відкладене зарахування (app.credits.mode=DEFERRED) не блокує рядок рахунку отримувача, тож статус рахунку (активний,
 * валюта) воно перевіряє звичайним читанням. Щоб рахунок не закрили чи не заблокували між цією перевіркою і комітом
 * зарахування, обидві сторони беруть advisory-замок рахунку до кінця транзакції: зарахування - спільний (зарахування на
 * той самий рахунок не чекають одне одного), зміна статусу - ексклюзивний (чекає на зарахування в дорозі; ті, що прийдуть
 * після, побачать новий статус).
 * <p>
 * Порядок замків: спершу рядки (рахунки, резерви), потім advisory - так само в транзакції пачки команд і в зміні статусу,
 * тож циклів очікування немає.
 */
@Component
public class AccountStatusGuard {

    private static final ResultSetExtractor<Void> IGNORE = rs -> null;

    private final JdbcTemplate jdbc;

    public AccountStatusGuard(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void sharedForCredit(UUID accountId) {
        jdbc.query("SELECT pg_advisory_xact_lock_shared(hashtextextended(?, 0))", IGNORE, accountId.toString());
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void exclusiveForStatusChange(UUID accountId) {
        jdbc.query("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", IGNORE, accountId.toString());
    }
}
