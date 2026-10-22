package ua.edu.transfer.history.repository;

import org.springframework.data.mongodb.repository.MongoRepository;
import ua.edu.transfer.history.domain.TransactionRecord;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TransactionRepository extends MongoRepository<TransactionRecord, String> {

    Optional<TransactionRecord> findByEventId(UUID eventId);

    List<TransactionRecord> findByTransferId(UUID transferId);
}
