package ua.edu.transfer.history.service;

import ua.edu.transfer.common.web.PageResponse;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.support.PageableExecutionUtils;
import org.springframework.stereotype.Service;
import ua.edu.transfer.history.cache.StatisticsCacheKeys;
import ua.edu.transfer.history.domain.TransactionRecord;
import ua.edu.transfer.history.dto.IngestResult;
import ua.edu.transfer.history.dto.IngestTransactionRequest;
import ua.edu.transfer.history.dto.TransactionFilter;
import ua.edu.transfer.history.dto.TransactionMapper;
import ua.edu.transfer.common.web.error.ConflictException;
import ua.edu.transfer.common.web.error.InvalidRequestException;
import ua.edu.transfer.history.exception.TransactionNotFoundException;
import ua.edu.transfer.history.repository.TransactionRepository;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class TransactionService {


    /** Public sort field name -> document path. Allow-list. */
    static final Map<String, String> SORTABLE = Map.of(
            "bookedAt", "bookedAt",
            "amount", "amount.value",
            "category", "category");

    private final TransactionRepository repository;
    private final MongoTemplate mongo;
    private final StatisticsCacheKeys statisticsCache;

    public TransactionService(TransactionRepository repository, MongoTemplate mongo,
                              StatisticsCacheKeys statisticsCache) {
        this.repository = repository;
        this.mongo = mongo;
        this.statisticsCache = statisticsCache;
    }

    /**
     * Idempotent write. The guarantee is the unique index on eventId in the database, not "read first, then write" (which
     * races under concurrent retries).
     */
    public IngestResult ingest(IngestTransactionRequest request) {
        if (request.amount().value().signum() <= 0) {
            throw new InvalidRequestException("amount.value must be greater than zero");
        }
        TransactionRecord candidate = TransactionMapper.toRecord(request);
        try {
            IngestResult created = new IngestResult(repository.insert(candidate), true);
            // After the write: statistics of the account cached before this point are no longer read.
            statisticsCache.invalidate(request.accountId());
            return created;
        } catch (DuplicateKeyException duplicate) {
            TransactionRecord existing = repository.findByEventId(request.eventId())
                    .orElseThrow(() -> duplicate); // a duplicate should be by eventId; anything else is a real error
            ensureSamePayload(existing, candidate);
            return new IngestResult(existing, false);
        }
    }

    /** The same eventId with different content is not a retry but a producer bug. */
    private static void ensureSamePayload(TransactionRecord existing, TransactionRecord candidate) {
        boolean same = existing.accountId().equals(candidate.accountId())
                && existing.transferId().equals(candidate.transferId())
                && existing.direction() == candidate.direction()
                && existing.amount().currency().equals(candidate.amount().currency())
                && existing.amount().value().compareTo(candidate.amount().value()) == 0;
        if (!same) {
            throw new ConflictException("eventId " + existing.eventId()
                    + " was already used for a different transaction");
        }
    }

    public TransactionRecord get(String id) {
        return repository.findById(id).orElseThrow(() -> new TransactionNotFoundException(id));
    }

    public Page<TransactionRecord> search(UUID accountId, TransactionFilter f, Pageable pageable) {
        validateFilter(f);
        Pageable bounded = boundedAndMapped(pageable);

        List<Criteria> conditions = new ArrayList<>();
        conditions.add(Criteria.where("accountId").is(accountId));
        if (f.from() != null || f.to() != null) {
            Criteria time = Criteria.where("bookedAt");
            if (f.from() != null) time = time.gte(f.from());
            if (f.to() != null) time = time.lt(f.to());
            conditions.add(time);
        }
        if (f.direction() != null) conditions.add(Criteria.where("direction").is(f.direction()));
        if (f.category() != null) conditions.add(Criteria.where("category").is(f.category()));
        if (f.currency() != null) conditions.add(Criteria.where("amount.currency").is(f.currency()));
        if (f.minAmount() != null || f.maxAmount() != null) {
            Criteria amount = Criteria.where("amount.value");
            if (f.minAmount() != null) amount = amount.gte(f.minAmount());
            if (f.maxAmount() != null) amount = amount.lte(f.maxAmount());
            conditions.add(amount);
        }

        Query query = new Query(new Criteria().andOperator(conditions));
        List<TransactionRecord> content = mongo.find(Query.of(query).with(bounded), TransactionRecord.class);
        return PageableExecutionUtils.getPage(content, bounded,
                () -> mongo.count(Query.of(query).limit(-1).skip(-1), TransactionRecord.class));
    }

    private static void validateFilter(TransactionFilter f) {
        if (f.from() != null && f.to() != null && !f.from().isBefore(f.to())) {
            throw new InvalidRequestException("'from' must be before 'to'");
        }
        if (f.minAmount() != null && f.maxAmount() != null && f.minAmount().compareTo(f.maxAmount()) > 0) {
            throw new InvalidRequestException("minAmount must not be greater than maxAmount");
        }
        if (f.currency() != null && !f.currency().matches("[A-Z]{3}")) {
            throw new InvalidRequestException("currency must be a 3-letter ISO code");
        }
    }

    /** Caps the page size, checks the sort fields and adds a tie-breaker for a stable order. */
    private static Pageable boundedAndMapped(Pageable pageable) {
        int size = Math.min(pageable.getPageSize(), PageResponse.MAX_PAGE_SIZE);
        List<Sort.Order> orders = new ArrayList<>();
        pageable.getSort().forEach(o -> {
            String path = SORTABLE.get(o.getProperty());
            if (path == null) {
                throw new InvalidRequestException("Sorting by '" + o.getProperty()
                        + "' is not supported. Allowed: " + SORTABLE.keySet());
            }
            orders.add(new Sort.Order(o.getDirection(), path));
        });
        if (orders.isEmpty()) {
            orders.add(Sort.Order.desc("bookedAt"));
        }
        // Without a unique key in the sort, pages can drift between requests.
        orders.add(Sort.Order.desc("_id"));
        return PageRequest.of(pageable.getPageNumber(), size, Sort.by(orders));
    }
}
