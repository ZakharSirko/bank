package ua.edu.transfer.transfers.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ua.edu.transfer.transfers.domain.TransferHistory;

import java.util.List;
import java.util.UUID;

public interface TransferHistoryRepository extends JpaRepository<TransferHistory, Long> {

    List<TransferHistory> findByTransferIdOrderByIdAsc(UUID transferId);
}
