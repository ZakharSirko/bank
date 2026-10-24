package ua.edu.transfer.account.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.account.config.TopicProperties;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.FundReservation;
import ua.edu.transfer.account.domain.LedgerEntry;
import ua.edu.transfer.account.outbox.OutboxService;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.repository.FundReservationRepository;
import ua.edu.transfer.account.repository.LedgerEntryRepository;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Account Service як учасник саги переказу.
 * <ul>
 *   <li>Кожна команда - одна транзакція: відмітка "оброблено", зміна балансу, резерв, проводка ledger,
 *       відповідь оркестратору і подія для історії (обидві через outbox) фіксуються разом.</li>
 *   <li>Рахунок блокується (SELECT ... FOR UPDATE): паралельні операції над ним виконуються послідовно.</li>
 *   <li>Бізнес-відмова (брак коштів, неактивний рахунок, інша валюта) - це відповідь, а не виняток.</li>
 *   <li>Суперечливий стан (списання без резерву, зняття резерву після списання) - теж явна відповідь
 *       (DebitFailed / ReleaseFailed з причиною): оркестратор одразу віддає переказ на звірку з видимою
 *       причиною, а не чекає вичерпання повторів.</li>
 * </ul>
 */
@Service
public class AccountCommandHandler {

    private static final Logger log = LoggerFactory.getLogger(AccountCommandHandler.class);
    static final String CONSUMER = "account-saga";
    static final String ACCOUNTS_CACHE = "accounts";

    private final AccountRepository accounts;
    private final FundReservationRepository reservations;
    private final LedgerEntryRepository ledger;
    private final ProcessedMessageStore processed;
    private final OutboxService outbox;
    private final TopicProperties topics;
    private final CacheManager cacheManager;

    public AccountCommandHandler(AccountRepository accounts, FundReservationRepository reservations,
                                 LedgerEntryRepository ledger, ProcessedMessageStore processed,
                                 OutboxService outbox, TopicProperties topics, CacheManager cacheManager) {
        this.accounts = accounts;
        this.reservations = reservations;
        this.ledger = ledger;
        this.processed = processed;
        this.outbox = outbox;
        this.topics = topics;
        this.cacheManager = cacheManager;
    }

    @Transactional
    public CommandResult handle(AccountCommand c) {
        Optional<SagaCommandType> type = SagaCommandType.fromWire(c.commandType());
        if (type.isEmpty()) {
            log.info("Ignoring unsupported command '{}' for transfer {}", c.commandType(), c.transferId());
            return CommandResult.of(CommandResult.Status.IGNORED);
        }
        if (!processed.markProcessed(CONSUMER, c.commandId())) {
            // Відповідь на перший екземпляр уже в outbox і буде доставлена (at-least-once).
            log.info("Duplicate command {} ({}) for transfer {} skipped", c.commandId(), c.commandType(), c.transferId());
            return CommandResult.of(CommandResult.Status.DUPLICATE);
        }
        CommandResult result = switch (type.get()) {
            case RESERVE_FUNDS -> reserve(c);
            case CREDIT_BENEFICIARY -> credit(c);
            case CONFIRM_DEBIT -> confirmDebit(c);
            case RELEASE_FUNDS -> release(c);
        };
        log.info("Transfer {}: {} on account {} -> {} {}", c.transferId(), c.commandType(), c.accountId(),
                result.reply() != null ? result.reply() : result.status(),
                result.reason() != null ? "(" + result.reason() + ")" : "");
        return result;
    }

    /** Утримує суму на рахунку відправника. Доступний залишок зменшується, баланс ще ні. */
    private CommandResult reserve(AccountCommand c) {
        Optional<Account> found = accounts.lockById(c.accountId());
        Optional<FundReservation> existing = reservations.findById(c.transferId());
        if (existing.isPresent()) {
            // RELEASED тут означає, що оркестратор уже скасував резерв (таймаут), а команда запізнилась
            return existing.get().getStatus() == FundReservation.Status.RELEASED
                    ? reply(c, SagaReplyType.RESERVE_FAILED, "RESERVATION_CANCELLED")
                    : reply(c, SagaReplyType.FUNDS_RESERVED, null);
        }
        if (found.isEmpty()) {
            return reply(c, SagaReplyType.RESERVE_FAILED, "ACCOUNT_NOT_FOUND");
        }
        Account a = found.get();
        BigDecimal amount = c.amount().value();
        String reason = reserveRejection(a, c, amount);
        if (reason != null) {
            return reply(c, SagaReplyType.RESERVE_FAILED, reason);
        }
        a.reserve(amount);
        reservations.save(FundReservation.reserved(c.transferId(), a.getId(), amount, a.getCurrency()));
        evictFromCache(a.getId());
        return reply(c, SagaReplyType.FUNDS_RESERVED, null);
    }

    private String reserveRejection(Account a, AccountCommand c, BigDecimal amount) {
        // Авторизація на боці власника даних: transfer-service не знає, чий рахунок, а тут це відомо точно.
        if (c.initiatorId() != null && !c.initiatorId().equals(a.getOwnerId())) {
            return "NOT_ACCOUNT_OWNER";
        }
        if (a.getStatus() != AccountStatus.ACTIVE) {
            return "ACCOUNT_NOT_ACTIVE";
        }
        if (a.getCurrency() != c.amount().currency()) {
            return "CURRENCY_MISMATCH";
        }
        if (a.getAvailableBalance().compareTo(amount) < 0) {
            return "INSUFFICIENT_FUNDS";
        }
        if (a.getDailyLimit() != null) {
            Instant startOfDay = LocalDate.now(ZoneOffset.UTC).atStartOfDay().toInstant(ZoneOffset.UTC);
            BigDecimal spent = ledger.sumDebitsSince(a.getId(), startOfDay).add(reservations.sumActive(a.getId()));
            if (spent.add(amount).compareTo(a.getDailyLimit()) > 0) {
                return "DAILY_LIMIT_EXCEEDED";
            }
        }
        return null;
    }

    /** Зараховує кошти отримувачу: проводка CREDIT і подія для історії. */
    private CommandResult credit(AccountCommand c) {
        Optional<Account> found = accounts.lockById(c.accountId());
        if (found.isEmpty()) {
            return reply(c, SagaReplyType.CREDIT_FAILED, "BENEFICIARY_NOT_FOUND");
        }
        Account a = found.get();
        if (a.getStatus() != AccountStatus.ACTIVE) {
            return reply(c, SagaReplyType.CREDIT_FAILED, "BENEFICIARY_NOT_ACTIVE");
        }
        if (a.getCurrency() != c.amount().currency()) {
            return reply(c, SagaReplyType.CREDIT_FAILED, "CURRENCY_MISMATCH");
        }
        a.credit(c.amount().value());
        book(a, c.transferId(), LedgerEntry.Direction.CREDIT, c.amount().value(), c.sourceAccountId());
        return reply(c, SagaReplyType.CREDITED, null);
    }

    /** Фіналізує списання: зарезервована сума залишає рахунок відправника. */
    private CommandResult confirmDebit(AccountCommand c) {
        Optional<Account> found = accounts.lockById(c.accountId());
        Optional<FundReservation> reservation = reservations.findById(c.transferId());
        if (reservation.isPresent() && reservation.get().getStatus() == FundReservation.Status.CONFIRMED) {
            return reply(c, SagaReplyType.DEBITED, null);
        }
        if (found.isEmpty()) {
            return reply(c, SagaReplyType.DEBIT_FAILED, "ACCOUNT_NOT_FOUND");
        }
        if (reservation.isEmpty() || reservation.get().getStatus() != FundReservation.Status.RESERVED) {
            // Списати нічого: резерву немає або його вже знято. Гроші отримувачу вже зараховано, тож
            // автоматично нічого не виправити - оркестратор переведе переказ в ACTION_REQUIRED (звірка).
            String reason = reservation.isEmpty() ? "NO_RESERVATION" : "RESERVATION_" + reservation.get().getStatus().name();
            log.warn("Transfer {}: ConfirmDebit without active reservation ({})", c.transferId(), reason);
            return reply(c, SagaReplyType.DEBIT_FAILED, reason);
        }
        Account a = found.get();
        FundReservation r = reservation.get();
        a.debitReserved(r.getAmount());
        r.confirm();
        book(a, c.transferId(), LedgerEntry.Direction.DEBIT, r.getAmount(), c.destinationAccountId());
        return reply(c, SagaReplyType.DEBITED, null);
    }

    /** Компенсація: знімає резерв. Ідемпотентна і безпечна, навіть якщо резерву не було. */
    private CommandResult release(AccountCommand c) {
        Optional<Account> found = accounts.lockById(c.accountId());
        Optional<FundReservation> reservation = reservations.findById(c.transferId());
        if (reservation.isEmpty()) {
            // Резерв ще не виконувався (команда загубилась або запізнюється): "надгробок" не дасть йому пройти пізніше.
            reservations.save(FundReservation.tombstone(c.transferId(), c.accountId(),
                    c.amount().value(), c.amount().currency()));
            return reply(c, SagaReplyType.FUNDS_RELEASED, null);
        }
        FundReservation r = reservation.get();
        switch (r.getStatus()) {
            case RESERVED -> {
                found.ifPresent(a -> {
                    a.releaseReserve(r.getAmount());
                    evictFromCache(a.getId());
                });
                r.release();
            }
            case RELEASED -> { }
            case CONFIRMED -> {
                // Гроші вже списано: автоматичне "зняття резерву" задвоїло б їх. Лише звірка оператором.
                log.warn("Transfer {}: ReleaseFunds after debit was confirmed", c.transferId());
                return reply(c, SagaReplyType.RELEASE_FAILED, "DEBIT_ALREADY_CONFIRMED");
            }
        }
        return reply(c, SagaReplyType.FUNDS_RELEASED, null);
    }

    /** Проводка ledger + подія transaction.events у тій самій транзакції, що й зміна балансу. */
    private void book(Account a, UUID transferId, LedgerEntry.Direction direction, BigDecimal amount,
                      UUID counterpartyAccountId) {
        LedgerEntry entry = ledger.save(new LedgerEntry(a, transferId, direction, amount, Instant.now()));
        evictFromCache(a.getId());

        TransactionBookedEvent.Counterparty counterparty = counterpartyAccountId == null ? null
                : accounts.findById(counterpartyAccountId)
                        .map(o -> new TransactionBookedEvent.Counterparty(o.getName(), o.getIban(), null))
                        .orElse(null);
        UUID eventId = deterministicId("booking:" + transferId + ":" + a.getId() + ":" + direction);
        TransactionBookedEvent event = new TransactionBookedEvent(eventId, transferId, a.getId(), a.getOwnerId(),
                direction.name(),
                new TransactionBookedEvent.Money(amount, a.getCurrency().name()), counterparty,
                "TRANSFER", List.of(), entry.getBookedAt());
        // ключ = рахунок: події одного рахунку впорядковані в межах партиції
        outbox.enqueue(eventId, "Account", a.getId().toString(), "TransactionBooked",
                topics.transactionEvents(), event);
    }

    private CommandResult reply(AccountCommand c, SagaReplyType type, String reason) {
        UUID eventId = deterministicId(c.commandId() + ":reply");
        SagaReply payload = new SagaReply(eventId, type.wireName(), c.transferId(), c.accountId(), reason, Instant.now());
        // ключ = transferId, як у контракті account.replies
        outbox.enqueue(eventId, "Transfer", c.transferId().toString(), type.wireName(),
                topics.accountReplies(), payload);
        return CommandResult.replied(type, reason);
    }

    /**
     * Видаляє рахунок з кешу. TransactionAwareCacheManagerProxy відкладає це до коміту (раніше інший запит
     * міг би знову закешувати старий баланс), а ResilientCacheManager не дає збою Redis зірвати обробку.
     */
    private void evictFromCache(UUID accountId) {
        Cache cache = cacheManager.getCache(ACCOUNTS_CACHE);
        if (cache != null) {
            cache.evict(accountId);
        }
    }

    private static UUID deterministicId(String seed) {
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
    }
}
