package ua.edu.transfer.transfers.service;

import ua.edu.transfer.common.web.PageResponse;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferHistory;
import ua.edu.transfer.transfers.dto.TransferFilter;
import ua.edu.transfer.common.web.error.InvalidRequestException;
import ua.edu.transfer.transfers.exception.TransferNotFoundException;
import ua.edu.transfer.transfers.repository.TransferHistoryRepository;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.repository.TransferSpecifications;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

@Service
@Transactional(readOnly = true)
public class TransferQueryService {

    /** Жорсткий ліміт розміру сторінки: правило сервісу, не залежить від конфігурації веб-шару. */

    /** Білий список полів сортування. */
    static final Set<String> SORTABLE = Set.of("createdAt", "amount", "status");

    private final TransferRepository transfers;
    private final TransferHistoryRepository history;

    public TransferQueryService(TransferRepository transfers, TransferHistoryRepository history) {
        this.transfers = transfers;
        this.history = history;
    }

    public Transfer get(UUID id) {
        return transfers.findById(id).orElseThrow(() -> new TransferNotFoundException(id));
    }

    public List<TransferHistory> history(UUID id) {
        if (!transfers.existsById(id)) {
            throw new TransferNotFoundException(id);
        }
        return history.findByTransferIdOrderByIdAsc(id);
    }

    /** @param initiatorId null - усі перекази (працівник банку); інакше лише перекази цього користувача */
    public Page<Transfer> search(TransferFilter filter, UUID initiatorId, Pageable pageable) {
        if (filter.from() != null && filter.to() != null && !filter.from().isBefore(filter.to())) {
            throw new InvalidRequestException("'from' must be before 'to'");
        }
        List<Sort.Order> orders = new ArrayList<>();
        pageable.getSort().forEach(order -> {
            if (!SORTABLE.contains(order.getProperty())) {
                throw new InvalidRequestException("Sorting by '" + order.getProperty()
                        + "' is not supported. Allowed: " + SORTABLE);
            }
            orders.add(order);
        });
        if (orders.isEmpty()) {
            orders.add(Sort.Order.desc("createdAt"));
        }
        orders.add(Sort.Order.desc("id")); // tie-breaker: стабільний порядок між сторінками

        Pageable bounded = PageRequest.of(pageable.getPageNumber(),
                Math.min(pageable.getPageSize(), PageResponse.MAX_PAGE_SIZE), Sort.by(orders));
        return transfers.findAll(TransferSpecifications.from(filter, initiatorId), bounded);
    }
}
