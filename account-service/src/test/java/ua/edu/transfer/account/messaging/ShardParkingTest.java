package ua.edu.transfer.account.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import ua.edu.transfer.account.sharding.Shards;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** A parked record goes to <topic>.shard-retry with its key, value and headers; the send is awaited. */
class ShardParkingTest {

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final Shards sharded = new Shards(true, List.of("jdbc:a", "jdbc:b"));

    @Test
    @SuppressWarnings("unchecked")
    void parksIntoTheRetryTopic_withKeyValueAndHeaders_andOnlyWithSharding() throws Exception {
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        ConsumerRecord<String, String> record = new ConsumerRecord<>("account.commands", 3, 7, "key-1", "{\"x\":1}");
        record.headers().add("eventId", "e-1".getBytes(StandardCharsets.UTF_8));

        new ShardParking(kafka, sharded, true, Duration.ofSeconds(1)).parking().park(record);
        // a record already in the retry topic goes back to the same topic
        new ShardParking(kafka, sharded, true, Duration.ofSeconds(1)).parking().park(
                new ConsumerRecord<>("account.commands.shard-retry", 0, 1, "key-2", "{}"));

        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka, org.mockito.Mockito.times(2)).send(sent.capture());
        ProducerRecord<String, String> first = sent.getAllValues().get(0);
        assertThat(first.topic()).isEqualTo("account.commands.shard-retry");
        assertThat(first.key()).isEqualTo("key-1");
        assertThat(first.value()).isEqualTo("{\"x\":1}");
        assertThat(new String(first.headers().lastHeader("eventId").value(), StandardCharsets.UTF_8)).isEqualTo("e-1");
        assertThat(sent.getAllValues().get(1).topic()).isEqualTo("account.commands.shard-retry");

        assertThat(new ShardParking(kafka, Shards.single(), true, Duration.ofSeconds(1)).parking()).isNull();
        assertThat(new ShardParking(kafka, sharded, false, Duration.ofSeconds(1)).parking()).isNull();
    }

    @Test
    @SuppressWarnings("unchecked")
    void aSendThatFails_failsTheParking() {
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")));
        BatchProcessing.Parking parking = new ShardParking(kafka, sharded, true, Duration.ofSeconds(1)).parking();
        assertThatThrownBy(() -> parking.park(new ConsumerRecord<>("account.commands", 0, 0, "k", "{}")))
                .hasRootCauseMessage("broker down");
    }

    /** A parked saga step tells the orchestrator it is delayed (account.replies, keyed by transfer); a credit does not. */
    @Test
    @SuppressWarnings("unchecked")
    void aParkedSagaStep_sendsAStepDelayedHint() throws Exception {
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        ua.edu.transfer.account.config.TopicProperties topics = new ua.edu.transfer.account.config.TopicProperties(
                "account.commands", "account.replies", "transaction.events", "transfer.choreography", "account.credits");
        BatchProcessing.Parking parking = new ShardParking(kafka, sharded, true, Duration.ofSeconds(1),
                new com.fasterxml.jackson.databind.ObjectMapper(), topics).parking();

        parking.park(new ConsumerRecord<>("account.commands", 0, 0, "t-1", "{\"transferId\":\"t-1\"}"));
        parking.park(new ConsumerRecord<>("account.credits", 0, 0, "a-1", "{\"transferId\":\"t-2\"}"));

        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka, org.mockito.Mockito.times(3)).send(sent.capture());
        List<ProducerRecord<String, String>> hints = sent.getAllValues().stream()
                .filter(record -> record.topic().equals("account.replies")).toList();
        assertThat(hints).hasSize(1);
        assertThat(hints.get(0).key()).isEqualTo("t-1");
        assertThat(hints.get(0).value()).contains("\"eventType\":\"StepDelayed\"").contains("SHARD_UNAVAILABLE");
    }
}
