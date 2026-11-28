package ua.edu.transfer.transfers.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ua.edu.transfer.transfers.domain.TransferResolution;

import java.util.List;
import java.util.UUID;

public interface TransferResolutionRepository extends JpaRepository<TransferResolution, Long> {

    List<TransferResolution> findByTransferIdOrderById(UUID transferId);
}
