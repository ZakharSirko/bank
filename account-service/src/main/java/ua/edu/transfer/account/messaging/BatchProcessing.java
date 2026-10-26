package ua.edu.transfer.account.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Пакетна обробка команд саги: усі записи пачки - в одній транзакції (один commit і fsync WAL замість N). Ідемпотентність
 * кожного запису лишається як була: processed_messages у тій самій транзакції.
 * <p>
 * Транзакція пачки спершу блокує все, що зачеплять її записи ({@link BatchLock}): рахунки одним запитом у порядку id,
 * потім резерви переказів у порядку id. Пачки різних партицій (зарахування - за рахунком отримувача, зняття резерву - за
 * рахунком відправника) інакше брали б ті самі рахунки й резерви в різному порядку і взаємоблокувалися б. Записи всередині
 * пачки нових замків уже не чекають: усі потрібні рядки взято наперед.
 * <p>
 * <b>Бюджет рахунків</b> (app.saga.batch.max-distinct-accounts, 0 - без обмеження): отримана пачка ділиться на під-пачки,
 * у кожній не більше стількох різних рахунків, і кожна під-пачка - окрема транзакція. Замки рахунків тримаються лише до
 * коміту своєї під-пачки, тож пачки інших партицій чекають на спільних (гарячих) рахунках коротше - ціною більшої
 * кількості комітів. Порядок записів зберігається: під-пачки йдуть послідовно в тому самому потоці.
 * <p>
 * Якщо хоч один запис падає, транзакція (під-)пачки відкочується повністю, і її записи обробляються поодинці, кожен у
 * власній транзакції (як до пакетної обробки). Успішні фіксуються, а на першому збійному кидається
 * {@link BatchListenerFailedException} з його індексом у всій отриманій пачці: обробник помилок фіксує офсети до нього, а
 * повторює (чи відправляє в DLT) лише його.
 */
@Component
public class BatchProcessing {

    private static final Logger log = LoggerFactory.getLogger(BatchProcessing.class);

    private final TransactionTemplate tx;
    private final int maxDistinctAccounts;

    public BatchProcessing(PlatformTransactionManager transactionManager) {
        this(transactionManager, 0);
    }

    @Autowired
    public BatchProcessing(PlatformTransactionManager transactionManager,
                           @Value("${app.saga.batch.max-distinct-accounts:0}") int maxDistinctAccounts) {
        this.tx = new TransactionTemplate(transactionManager);
        this.maxDistinctAccounts = maxDistinctAccounts;
    }

    @FunctionalInterface
    public interface RecordHandler {
        void handle(ConsumerRecord<String, String> record) throws Exception;
    }

    /** Блокує рядки, які зачеплять записи пачки, у сталому порядку - до першого запису, у транзакції пачки. */
    @FunctionalInterface
    public interface BatchLock {
        void lock(List<ConsumerRecord<String, String>> records);
    }

    /** Рахунки, які заблокує запис (для бюджету під-пачок); запис, що не розбирається, - порожньо. */
    @FunctionalInterface
    public interface RecordAccounts {
        Collection<UUID> of(ConsumerRecord<String, String> record);
    }

    public void process(List<ConsumerRecord<String, String>> records, BatchLock lock, RecordHandler handler) {
        process(records, record -> List.of(), lock, handler);
    }

    public void process(List<ConsumerRecord<String, String>> records, RecordAccounts accounts, BatchLock lock,
                        RecordHandler handler) {
        int offset = 0;
        for (List<ConsumerRecord<String, String>> part : split(records, accounts)) {
            processPart(part, offset, lock, handler);
            offset += part.size();
        }
    }

    /** Під-пачки в порядку записів: нова починається, коли наступний запис вивів би кількість рахунків за бюджет. */
    List<List<ConsumerRecord<String, String>>> split(List<ConsumerRecord<String, String>> records, RecordAccounts accounts) {
        if (maxDistinctAccounts <= 0 || records.size() <= 1) {
            return List.of(records);
        }
        List<List<ConsumerRecord<String, String>>> parts = new ArrayList<>();
        List<ConsumerRecord<String, String>> current = new ArrayList<>();
        Set<UUID> seen = new HashSet<>();
        for (ConsumerRecord<String, String> record : records) {
            Collection<UUID> own = accounts.of(record);
            Set<UUID> union = new HashSet<>(seen);
            union.addAll(own);
            if (!current.isEmpty() && union.size() > maxDistinctAccounts) {
                parts.add(current);
                current = new ArrayList<>();
                union = new HashSet<>(own);
            }
            current.add(record);
            seen = union;
        }
        parts.add(current);
        return parts;
    }

    private void processPart(List<ConsumerRecord<String, String>> records, int offset, BatchLock lock,
                             RecordHandler handler) {
        if (records.size() > 1) {
            try {
                tx.executeWithoutResult(status -> {
                    lock.lock(records);
                    records.forEach(r -> run(handler, r));
                });
                return;
            } catch (RuntimeException batchFailure) {
                log.debug("Batch of {} records rolled back ({}), processing them one by one", records.size(),
                        batchFailure.toString());
            }
        }
        for (int i = 0; i < records.size(); i++) {
            ConsumerRecord<String, String> record = records.get(i);
            try {
                tx.executeWithoutResult(status -> run(handler, record));
            } catch (RuntimeException e) {
                throw new BatchListenerFailedException("Record " + record.topic() + "-" + record.partition() + "@"
                        + record.offset() + " failed", unwrap(e), offset + i);
            }
        }
    }

    private static void run(RecordHandler handler, ConsumerRecord<String, String> record) {
        try {
            handler.handle(record);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RecordFailedException(e);
        }
    }

    private static Throwable unwrap(RuntimeException e) {
        return e instanceof RecordFailedException ? e.getCause() : e;
    }

    /** Перевірений виняток обробника запису (напр. JsonProcessingException) - причина зберігається для класифікації. */
    static final class RecordFailedException extends RuntimeException {
        RecordFailedException(Exception cause) {
            super(cause);
        }
    }
}
