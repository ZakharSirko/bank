package ua.edu.transfer.account.saga;

import org.junit.jupiter.api.Test;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.repository.FundReservationRepository;
import ua.edu.transfer.account.repository.LedgerEntryRepository;
import ua.edu.transfer.account.service.LedgerBooking;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** app.saga.require-initiator: a reserve without the initiator is refused instead of skipping the ownership check. */
class ReservationStepsInitiatorTest {

    @Test
    void aReserveWithoutInitiator_isRefused_whenRequired() {
        AccountRepository accounts = mock(AccountRepository.class);
        FundReservationRepository reservations = mock(FundReservationRepository.class);
        SagaReplies replies = mock(SagaReplies.class);
        Account account = mock(Account.class);
        UUID accountId = UUID.randomUUID();
        when(accounts.lockById(accountId)).thenReturn(Optional.of(account));
        when(reservations.findById(any())).thenReturn(Optional.empty());
        ReservationSteps steps = new ReservationSteps(accounts, reservations, mock(LedgerEntryRepository.class),
                mock(LedgerBooking.class), replies, true);
        AccountCommand reserve = new AccountCommand(UUID.randomUUID(), "ReserveFunds", UUID.randomUUID(), accountId,
                accountId, UUID.randomUUID(), new AccountCommand.Amount(new BigDecimal("10.00"), CurrencyCode.UAH), 0,
                Instant.now(), null);

        steps.reserve(reserve, AccountCommandHandler.Channel.ORCHESTRATION);

        verify(replies).reply(eq(reserve), eq(AccountCommandHandler.Channel.ORCHESTRATION),
                eq(SagaReplyType.RESERVE_FAILED), eq("INITIATOR_REQUIRED"));
    }
}
