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


    /** Публічна назва поля сортування -> шлях у документі. Білий список. */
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
     * Ідемпотентний запис. Гарантію дає унікальний індекс по eventId на рівні БД, а не перевірка
     * "спочатку прочитаємо, потім запишемо" (вона має гонку при паралельних повторах).
     */
    public IngestResult ingest(IngestTransactionRequest request) {
        if (request.amount().value().signum() <= 0) {
            throw new InvalidRequestException("amount.value must be greater than zero");
        }
        TransactionRecord candidate = TransactionMapper.toRecord(request);
        try {
            IngestResult created = new IngestResult(repository.insert(candidate), true);
            // Після запису: статистика рахунку, закешована до цього моменту, більше не читається.
            statisticsCache.invalidate(request.accountId());
            return created;
        } catch (DuplicateKeyException duplicate) {
            TransactionRecord existing = repository.findByEventId(request.eventId())
                    .orElseThrow(() -> duplicate); // дубль мав бути по eventId; інакше це справжня помилка
            ensureSamePayload(existing, candidate);
            return new IngestResult(existing, false);
        }
    }

    /** Той самий eventId з іншим вмістом - це не повтор, а помилка продюсера. */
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

    /** Обмежує розмір сторінки, перевіряє поля сортування, додає tie-breaker для стабільного порядку. */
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
        // Без унікального ключа в сортуванні сторінки можуть «пливти» між запитами.
        orders.add(Sort.Order.desc("_id"));
        return PageRequest.of(pageable.getPageNumber(), size, Sort.by(orders));
    }
}
