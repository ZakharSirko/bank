package ua.edu.transfer.account.service;

import org.springframework.stereotype.Component;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.dto.CreateAccountRequest;

import java.util.UUID;

/**
 * Opening an account: the id is chosen first, because with sharding it decides which database the account goes to,
 * then an IBAN unique across shards, then the account itself in its shard.
 */
@Component
public class AccountOpening {

    private final AccountService accounts;
    private final IbanRegistry ibans;

    public AccountOpening(AccountService accounts, IbanRegistry ibans) {
        this.accounts = accounts;
        this.ibans = ibans;
    }

    public Account open(CreateAccountRequest request) {
        UUID id = UUID.randomUUID();
        return accounts.create(id, ibans.reserve(id), request);
    }
}
