package ua.edu.transfer.fraud.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ua.edu.transfer.fraud.domain.BlockedAccount;

import java.util.List;
import java.util.UUID;

public interface BlockedAccountRepository extends JpaRepository<BlockedAccount, UUID> {

    List<BlockedAccount> findAllByOrderByAddedAtDesc();
}
