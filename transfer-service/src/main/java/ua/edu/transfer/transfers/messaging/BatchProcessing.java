package ua.edu.transfer.transfers.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;

/**
 * Пакетна обробка записів Kafka: усі записи пачки - в одній транзакції (один commit і fsync замість N).
 * Ідемпотентність кожного запису лишається як була: processed_messages у тій самій транзакції.
 * <p>
 * Якщо хоч один запис падає, транзакція пачки відкочується повністю, і записи обробляються поодинці, кожен у власній
 * транзакції. Успішні фіксуються, а на першому збійному кидається {@link BatchListenerFailedException} з його індексом:
 * обробник помилок фіксує офсети до нього, а повторює (чи відправляє в DLT) лише його. Отруйний запис не блокує і не
 * відкочує решту.
 * <p>
 * Лише для слухачів, чиї записи не змагаються за ті самі рядки (стан переказу, перевірка антифроду). В account-service
 * пакет тримав би блокування спільних рахунків до кінця пачки, тож там лишається транзакція на запис.
 */
@Component
public class BatchProcessing {

    private static final Logger log = LoggerFactory.getLogger(BatchProcessing.class);

    private final TransactionTemplate tx;

    public BatchProcessing(PlatformTransactionManager transactionManager) {
        this.tx = new TransactionTemplate(transactionManager);
    }

    @FunctionalInterface
    public interface RecordHandler {
        void handle(ConsumerRecord<String, String> record) throws Exception;
    }

    public void process(List<ConsumerRecord<String, String>> records, RecordHandler handler) {
        if (records.size() > 1) {
            try {
                tx.executeWithoutResult(status -> records.forEach(r -> run(handler, r)));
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
                        + record.offset() + " failed", unwrap(e), i);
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
