package ua.edu.transfer.account.mapper;

import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.dto.AccountResponse;
import ua.edu.transfer.account.dto.AccountResponseV2;
import ua.edu.transfer.account.dto.MoneyDto;

public final class AccountMapper {

    private AccountMapper() {
    }

    public static AccountResponse toV1(Account account) {
        return new AccountResponse(account.getId(), account.getOwnerId(), account.getIban(), account.getName(),
                account.getCurrency(), account.getBalance(), account.getReserved(), account.getAvailableBalance(),
                        account.getDailyLimit(), account.getStatus(),
                account.getCreatedAt(), account.getUpdatedAt(), account.getVersion(), account.getPendingCredits());
    }

    public static AccountResponseV2 toV2(Account account) {
        MoneyDto limit = account.getDailyLimit() == null ? null
                : new MoneyDto(account.getDailyLimit(), account.getCurrency());
        return new AccountResponseV2(account.getId(), account.getOwnerId(), account.getIban(), account.getName(),
                new MoneyDto(account.getBalance(), account.getCurrency()), new MoneyDto(account.getPendingCredits(),
                        account.getCurrency()), limit,
                account.getStatus(), account.getCreatedAt(), account.getUpdatedAt());
    }
}
