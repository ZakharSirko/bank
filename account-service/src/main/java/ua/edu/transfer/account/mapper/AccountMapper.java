package ua.edu.transfer.account.mapper;

import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.dto.AccountResponse;
import ua.edu.transfer.account.dto.AccountResponseV2;
import ua.edu.transfer.account.dto.MoneyDto;

public final class AccountMapper {

    private AccountMapper() {
    }

    public static AccountResponse toV1(Account a) {
        return new AccountResponse(a.getId(), a.getOwnerId(), a.getIban(), a.getName(),
                a.getCurrency(), a.getBalance(), a.getReserved(), a.getAvailableBalance(), a.getDailyLimit(), a.getStatus(),
                a.getCreatedAt(), a.getUpdatedAt(), a.getVersion(), a.getPendingCredits());
    }

    public static AccountResponseV2 toV2(Account a) {
        MoneyDto limit = a.getDailyLimit() == null ? null
                : new MoneyDto(a.getDailyLimit(), a.getCurrency());
        return new AccountResponseV2(a.getId(), a.getOwnerId(), a.getIban(), a.getName(),
                new MoneyDto(a.getBalance(), a.getCurrency()), new MoneyDto(a.getPendingCredits(), a.getCurrency()), limit,
                a.getStatus(),
                a.getCreatedAt(), a.getUpdatedAt());
    }
}
