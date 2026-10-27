package ua.edu.transfer.history.messaging;

import org.junit.jupiter.api.Test;
import ua.edu.transfer.history.domain.TransactionCategory;
import ua.edu.transfer.history.dto.IngestTransactionRequest;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static ua.edu.transfer.history.messaging.Contracts.*;

/** transaction-service: consumer of transaction-booked (transfers and deposits). */
class KafkaContractTest {

    @Test
    void consumesBookings_ofTransfersAndDeposits() {
        assertThat(consume("transaction-booked", IngestTransactionRequest.class))
                .extracting(IngestTransactionRequest::category)
                .containsExactlyInAnyOrder(TransactionCategory.TRANSFER, TransactionCategory.DEPOSIT);
    }

    @Test
    void everyCategoryAndDirectionOfTheContractIsKnown() {
        assertThat(Arrays.stream(TransactionCategory.values()).map(Enum::name).toList())
                .containsAll(enumOf("transaction-booked", "category"));
        assertThat(enumOf("transaction-booked", "direction")).containsExactlyInAnyOrder("DEBIT", "CREDIT");
    }
}
