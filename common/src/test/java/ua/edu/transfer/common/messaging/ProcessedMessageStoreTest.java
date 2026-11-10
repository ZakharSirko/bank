package ua.edu.transfer.common.messaging;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** A duplicate (the insert conflicts) is reported as such and counted per consumer. */
class ProcessedMessageStoreTest {

    @Test
    void duplicatesAreCountedPerConsumer() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.update(anyString(), any(Object[].class))).thenReturn(1, 0, 0);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        ProcessedMessageStore store = new ProcessedMessageStore(jdbc, registry);

        assertThat(store.markProcessed("account-saga", UUID.randomUUID())).isTrue();
        assertThat(store.markProcessed("account-saga", UUID.randomUUID())).isFalse();
        assertThat(store.markProcessed("account-saga", UUID.randomUUID())).isFalse();

        assertThat(registry.get("bank.messages.duplicates").tag("consumer", "account-saga").counter().count())
                .isEqualTo(2.0);
    }

    @Test
    void withoutARegistry_duplicatesAreStillReported() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.update(anyString(), any(Object[].class))).thenReturn(0);
        assertThat(new ProcessedMessageStore(jdbc).markProcessed("c", UUID.randomUUID())).isFalse();
    }
}
