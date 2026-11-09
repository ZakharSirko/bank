package ua.edu.transfer.account.service;

import ua.edu.transfer.account.sharding.ShardKey;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.Deposit;
import ua.edu.transfer.account.domain.LedgerEntry;
import ua.edu.transfer.account.dto.DepositRequest;
import ua.edu.transfer.account.exception.AccountNotFoundException;
import ua.edu.transfer.common.web.error.ConflictException;
import ua.edu.transfer.common.web.error.InvalidRequestException;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.repository.DepositRepository;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

/**
 * Deposits (OPERATOR/ADMIN). One transaction: balance, deposit row, CREDIT booking and the history event (category
 * DEPOSIT) in the outbox; the account is evicted from the cache after the commit. Idempotent like transfers: the same
 * Idempotency-Key of the same operator with the same body returns the existing deposit, with another body 409.
 * With sharding the key is unique per shard of the account (a retry targets the same account, hence the same shard).
 */
@Service
public class DepositService {

    private static final Logger audit = LoggerFactory.getLogger("account.audit");

    private final AccountRepository accounts;
    private final DepositRepository deposits;
    private final LedgerBooking booking;

    public DepositService(AccountRepository accounts, DepositRepository deposits, LedgerBooking booking) {
        this.accounts = accounts;
        this.deposits = deposits;
        this.booking = booking;
    }

    public record Result(Deposit deposit, boolean replayed) {
    }

    @Transactional
    public Result deposit(@ShardKey UUID accountId, UUID operatorId, String idempotencyKey, DepositRequest request) {
        if (idempotencyKey == null || idempotencyKey.isBlank() || idempotencyKey.length() > 100) {
            throw new InvalidRequestException("Idempotency-Key header is required (1..100 characters)");
        }
        String hash = hash(accountId + "|" + request.amount().stripTrailingZeros().toPlainString() + "|"
                + request.currency() + "|" + (request.comment() == null ? "" : request.comment()));
        Optional<Deposit> existing = deposits.findByCreatedByAndIdempotencyKey(operatorId, idempotencyKey);
        if (existing.isPresent()) {
            if (!existing.get().getRequestHash().equals(hash)) {
                throw new ConflictException("Idempotency-Key was already used with a different request");
            }
            return new Result(existing.get(), true);
        }

        Account account = accounts.lockById(accountId).orElseThrow(() -> new AccountNotFoundException(accountId));
        if (account.getStatus() != AccountStatus.ACTIVE) {
            throw new ConflictException("Account is " + account.getStatus() + "; deposits are possible only to ACTIVE accounts");
        }
        if (account.getCurrency() != request.currency()) {
            throw new InvalidRequestException("Currency " + request.currency() + " does not match account currency "
                    + account.getCurrency());
        }
        account.credit(request.amount());
        Deposit deposit = deposits.save(new Deposit(UUID.randomUUID(), accountId, request.amount(), request.currency(),
                request.comment(), operatorId, idempotencyKey, hash, Instant.now()));
        booking.book(account, deposit.getId(), LedgerEntry.Direction.CREDIT, request.amount(), null, "DEPOSIT");
        audit.info("Deposit {} to account {}: {} {} by {} ({})", deposit.getId(), accountId, request.amount(),
                request.currency(), operatorId, request.comment());
        return new Result(deposit, false);
    }

    private static String hash(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException(exception);
        }
    }
}
