package ua.edu.transfer.account.saga;

import ua.edu.transfer.common.messaging.ProcessedMessageStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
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
import ua.edu.transfer.account.service.AccountStatusGuard;
import ua.edu.transfer.account.service.LedgerBooking;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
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
 *   <li>Рахунок блокується (SELECT ... FOR UPDATE): паралельні операції над ним виконуються послідовно.
 *       Резерв переказу блокується теж (після рахунків): кроки одного переказу над різними рахунками
 *       (зарахування і зняття резерву) інакше бачили б стан одне одного до коміту.</li>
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

    private final AccountRepository accounts;
    private final FundReservationRepository reservations;
    private final LedgerEntryRepository ledger;
    private final ProcessedMessageStore processed;
    private final OutboxService outbox;
    private final TopicProperties topics;
    private final LedgerBooking booking;
    private final AccountStatusGuard statusGuard;
    /** Штучна затримка відповіді на резерв (app.saga.reserve-extra-latency, змінна ACCOUNT_RESERVE_EXTRA_LATENCY_MS). */
    private final Duration reserveExtraLatency;
    /** Як зараховувати отримувачу: під замком його рахунку (DIRECT) чи проводкою, яку згорне CreditFolder (DEFERRED). */
    private final CreditMode creditMode;

    public AccountCommandHandler(AccountRepository accounts, FundReservationRepository reservations,
                                 LedgerEntryRepository ledger, ProcessedMessageStore processed,
                                 OutboxService outbox, TopicProperties topics, LedgerBooking booking,
                                 AccountStatusGuard statusGuard,
                                 @Value("${app.saga.reserve-extra-latency:0ms}")
                                 Duration reserveExtraLatency,
                                 @Value("${app.credits.mode:DIRECT}") CreditMode creditMode) {
        this.accounts = accounts;
        this.reservations = reservations;
        this.ledger = ledger;
        this.processed = processed;
        this.outbox = outbox;
        this.topics = topics;
        this.booking = booking;
        this.statusGuard = statusGuard;
        this.reserveExtraLatency = reserveExtraLatency;
        this.creditMode = creditMode;
    }

    /** Куди відповідати: оркестратору (account.replies) або подією хореографії (transfer.choreography). */
    public enum Channel { ORCHESTRATION, CHOREOGRAPHY }

    private final ThreadLocal<Channel> channel = ThreadLocal.withInitial(() -> Channel.ORCHESTRATION);

    @Transactional
    public CommandResult handle(AccountCommand c) {
        return handle(c, Channel.ORCHESTRATION);
    }

    /** Та сама обробка команди (ті самі запобіжники) для будь-якої версії саги; різниться лише канал відповіді. */
    @Transactional
    public CommandResult handle(AccountCommand c, Channel replyChannel) {
        channel.set(replyChannel);
        try {
            return doHandle(c);
        } finally {
            channel.remove();
        }
    }

    private CommandResult doHandle(AccountCommand c) {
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
            case SETTLE_TRANSFER -> settle(c);
        };
        // успішний крок - DEBUG; відмова кроку (з причиною) - INFO
        if (result.reason() != null) {
            log.info("Transfer {}: {} on account {} -> {} ({})", c.transferId(), c.commandType(), c.accountId(),
                    result.reply() != null ? result.reply() : result.status(), result.reason());
        } else {
            log.debug("Transfer {}: {} on account {} -> {}", c.transferId(), c.commandType(), c.accountId(),
                    result.reply() != null ? result.reply() : result.status());
        }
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

    /**
     * Зараховує кошти отримувачу: проводка CREDIT і подія для історії. Ідемпотентне за переказом (повторне
     * зарахування після ручного завершення не задвоїть гроші) і можливе лише під активний резерв відправника:
     * інакше гроші отримувача з'явилися б нізвідки.
     */
    private CommandResult credit(AccountCommand c) {
        if (creditMode == CreditMode.DEFERRED) {
            return creditDeferred(c);
        }
        Optional<Account> found = accounts.lockById(c.accountId());
        if (hasBooking(c.transferId(), LedgerEntry.Direction.CREDIT)) {
            return reply(c, SagaReplyType.CREDITED, null);
        }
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
        Optional<FundReservation> reservation = reservations.lockById(c.transferId());
        if (reservation.isEmpty() || reservation.get().getStatus() == FundReservation.Status.RELEASED) {
            return reply(c, SagaReplyType.CREDIT_FAILED, "NO_ACTIVE_RESERVATION");
        }
        a.credit(c.amount().value());
        booking.book(a, c.transferId(), LedgerEntry.Direction.CREDIT, c.amount().value(), c.sourceAccountId(), "TRANSFER");
        return reply(c, SagaReplyType.CREDITED, null);
    }

    /**
     * DEFERRED: зарахування - проводка CREDIT під замком резерву переказу, без замка рахунку отримувача (паралельні
     * зарахування на нього не чекають одне одного); у баланс її згорне CreditFolder. Ті самі перевірки, що й у DIRECT:
     * проводки ще немає, рахунок існує й активний, валюта, активний резерв відправника. Замок резерву - першим: саме він
     * робить зарахування і зняття резерву того самого переказу взаємовиключними. Спільний advisory-замок рахунку не дає
     * закрити чи заблокувати його, доки зарахування не зафіксовано.
     */
    private CommandResult creditDeferred(AccountCommand c) {
        Optional<FundReservation> reservation = reservations.lockById(c.transferId());
        if (hasBooking(c.transferId(), LedgerEntry.Direction.CREDIT)) {
            return reply(c, SagaReplyType.CREDITED, null);
        }
        statusGuard.sharedForCredit(c.accountId());
        Optional<Account> found = accounts.findById(c.accountId());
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
        if (reservation.isEmpty() || reservation.get().getStatus() == FundReservation.Status.RELEASED) {
            return reply(c, SagaReplyType.CREDIT_FAILED, "NO_ACTIVE_RESERVATION");
        }
        booking.bookPendingCredit(a, c.transferId(), c.amount().value(), c.sourceAccountId(), "TRANSFER");
        return reply(c, SagaReplyType.CREDITED, null);
    }

    /** Фіналізує списання: зарезервована сума залишає рахунок відправника. */
    private CommandResult confirmDebit(AccountCommand c) {
        Optional<Account> found = accounts.lockById(c.accountId());
        Optional<FundReservation> reservation = reservations.lockById(c.transferId());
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
        if (!hasBooking(c.transferId(), LedgerEntry.Direction.CREDIT)) {
            // Списання без зарахування знищило б гроші: лише після Credited (або ручної звірки)
            log.warn("Transfer {}: ConfirmDebit before the beneficiary was credited", c.transferId());
            return reply(c, SagaReplyType.DEBIT_FAILED, "CREDIT_NOT_BOOKED");
        }
        Account a = found.get();
        FundReservation r = reservation.get();
        a.debitReserved(r.getAmount());
        r.confirm();
        booking.book(a, c.transferId(), LedgerEntry.Direction.DEBIT, r.getAmount(), c.destinationAccountId(), "TRANSFER");
        return reply(c, SagaReplyType.DEBITED, null);
    }

    /** Компенсація: знімає резерв. Ідемпотентна і безпечна, навіть якщо резерву не було. */
    private CommandResult release(AccountCommand c) {
        Optional<Account> found = accounts.lockById(c.accountId());
        Optional<FundReservation> reservation = reservations.lockById(c.transferId());
        if (reservation.isEmpty()) {
            // Резерв ще не виконувався (команда загубилась або запізнюється): "надгробок" не дасть йому пройти пізніше.
            reservations.save(FundReservation.tombstone(c.transferId(), c.accountId(),
                    c.amount().value(), c.amount().currency()));
            return reply(c, SagaReplyType.FUNDS_RELEASED, null);
        }
        FundReservation r = reservation.get();
        if (r.getStatus() == FundReservation.Status.RESERVED && hasBooking(c.transferId(), LedgerEntry.Direction.CREDIT)) {
            // Отримувачу вже зараховано: зняття резерву повернуло б гроші відправнику вдруге
            log.warn("Transfer {}: ReleaseFunds after the beneficiary was credited", c.transferId());
            return reply(c, SagaReplyType.RELEASE_FAILED, "CREDIT_ALREADY_BOOKED");
        }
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

    /**
     * v3: атомарний розрахунок - зарахування отримувачу і списання з резерву відправника в ОДНІЙ локальній транзакції
     * (обидва рахунки в цьому сервісі). Проміжного стану «отримувачу зараховано, відправнику ще ні» не існує, тож
     * сума балансів не «подвоюється» між кроками, а замість двох команд і двох відповідей - одна пара.
     * Рахунки блокуються в порядку id (без взаємоблокувань з іншими розрахунками). Ідемпотентна за переказом.
     */
    private CommandResult settle(AccountCommand c) {
        UUID sourceId = c.sourceAccountId() != null ? c.sourceAccountId() : c.accountId();
        UUID destinationId = c.destinationAccountId();
        if (destinationId == null) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "BENEFICIARY_NOT_FOUND");
        }
        if (creditMode == CreditMode.DEFERRED) {
            return settleDeferred(c, sourceId, destinationId);
        }
        boolean sourceFirst = sourceId.compareTo(destinationId) < 0;
        Optional<Account> firstLocked = accounts.lockById(sourceFirst ? sourceId : destinationId);
        Optional<Account> secondLocked = accounts.lockById(sourceFirst ? destinationId : sourceId);
        Optional<Account> source = sourceFirst ? firstLocked : secondLocked;
        Optional<Account> destination = sourceFirst ? secondLocked : firstLocked;
        // резерв - лише після замків рахунків: прочитаний раніше, він міг застаріти, поки чекали на замок
        // (паралельне зняття резерву того самого переказу тримало рахунок відправника)
        Optional<FundReservation> reservation = reservations.lockById(c.transferId());
        if (reservation.isPresent() && reservation.get().getStatus() == FundReservation.Status.CONFIRMED
                && hasBooking(c.transferId(), LedgerEntry.Direction.CREDIT)) {
            return reply(c, SagaReplyType.SETTLED, null);
        }
        if (reservation.isEmpty() || reservation.get().getStatus() != FundReservation.Status.RESERVED) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "NO_ACTIVE_RESERVATION");
        }
        if (destination.isEmpty()) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "BENEFICIARY_NOT_FOUND");
        }
        Account to = destination.get();
        if (to.getStatus() != AccountStatus.ACTIVE) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "BENEFICIARY_NOT_ACTIVE");
        }
        FundReservation r = reservation.get();
        if (to.getCurrency() != r.getCurrency()) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "CURRENCY_MISMATCH");
        }
        if (source.isEmpty()) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "ACCOUNT_NOT_FOUND");
        }
        Account from = source.get();
        to.credit(r.getAmount());
        booking.book(to, c.transferId(), LedgerEntry.Direction.CREDIT, r.getAmount(), from.getId(), "TRANSFER");
        from.debitReserved(r.getAmount());
        r.confirm();
        booking.book(from, c.transferId(), LedgerEntry.Direction.DEBIT, r.getAmount(), to.getId(), "TRANSFER");
        return reply(c, SagaReplyType.SETTLED, null);
    }

    /**
     * DEFERRED: той самий атомарний розрахунок, але рахунок отримувача не блокується - зарахування йому лише проводка
     * (згорне CreditFolder), списання з резерву відправника - як у DIRECT. Замки: рахунок відправника, потім резерв.
     */
    private CommandResult settleDeferred(AccountCommand c, UUID sourceId, UUID destinationId) {
        Optional<Account> source = accounts.lockById(sourceId);
        Optional<FundReservation> reservation = reservations.lockById(c.transferId());
        if (reservation.isPresent() && reservation.get().getStatus() == FundReservation.Status.CONFIRMED
                && hasBooking(c.transferId(), LedgerEntry.Direction.CREDIT)) {
            return reply(c, SagaReplyType.SETTLED, null);
        }
        if (reservation.isEmpty() || reservation.get().getStatus() != FundReservation.Status.RESERVED) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "NO_ACTIVE_RESERVATION");
        }
        statusGuard.sharedForCredit(destinationId);
        Optional<Account> destination = accounts.findById(destinationId);
        if (destination.isEmpty()) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "BENEFICIARY_NOT_FOUND");
        }
        Account to = destination.get();
        if (to.getStatus() != AccountStatus.ACTIVE) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "BENEFICIARY_NOT_ACTIVE");
        }
        FundReservation r = reservation.get();
        if (to.getCurrency() != r.getCurrency()) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "CURRENCY_MISMATCH");
        }
        if (source.isEmpty()) {
            return reply(c, SagaReplyType.SETTLE_FAILED, "ACCOUNT_NOT_FOUND");
        }
        Account from = source.get();
        booking.bookPendingCredit(to, c.transferId(), r.getAmount(), from.getId(), "TRANSFER");
        from.debitReserved(r.getAmount());
        r.confirm();
        booking.book(from, c.transferId(), LedgerEntry.Direction.DEBIT, r.getAmount(), to.getId(), "TRANSFER");
        return reply(c, SagaReplyType.SETTLED, null);
    }

    private boolean hasBooking(UUID transferId, LedgerEntry.Direction direction) {
        return ledger.findByTransferIdOrderById(transferId).stream().anyMatch(e -> e.getDirection() == direction);
    }

    private CommandResult reply(AccountCommand c, SagaReplyType type, String reason) {
        UUID eventId = deterministicId(c.commandId() + ":reply");
        // штучна затримка лише відповіді на резерв: модель повільного виклику холду в core banking (експерименти RASS)
        Duration delay = type == SagaReplyType.FUNDS_RESERVED || type == SagaReplyType.RESERVE_FAILED
                ? reserveExtraLatency : Duration.ZERO;
        if (channel.get() == Channel.CHOREOGRAPHY) {
            // v2: результат кроку - подія для наступного учасника (і для проєкції статусу в transfer-service)
            ChoreographyEvent event = new ChoreographyEvent(eventId, type.wireName(), c.transferId(),
                    c.sourceAccountId(), c.destinationAccountId(),
                    new ChoreographyEvent.Money(c.amount().value(), c.amount().currency()), c.initiatorId(),
                    reason, Instant.now());
            outbox.enqueue(eventId, "Transfer", c.transferId().toString(), type.wireName(), topics.choreography(), event, delay);
            return CommandResult.replied(type, reason);
        }
        SagaReply payload = new SagaReply(eventId, type.wireName(), c.transferId(), c.accountId(), reason, Instant.now());
        // ключ = transferId, як у контракті account.replies
        outbox.enqueue(eventId, "Transfer", c.transferId().toString(), type.wireName(),
                topics.accountReplies(), payload, delay);
        return CommandResult.replied(type, reason);
    }

    private void evictFromCache(UUID accountId) {
        booking.evict(accountId);
    }

    private static UUID deterministicId(String seed) {
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
    }
}
