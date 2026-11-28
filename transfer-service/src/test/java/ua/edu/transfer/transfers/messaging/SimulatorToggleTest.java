package ua.edu.transfer.transfers.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import ua.edu.transfer.transfers.config.TopicProperties;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The fraud and account stand-ins can be switched on independently (no Kafka or database). */
class SimulatorToggleTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withBean(KafkaTemplate.class, () -> new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(Map.of())))
            .withBean(ObjectMapper.class, ObjectMapper::new)
            .withBean(TopicProperties.class, () -> new TopicProperties("t", "fc", "fe", "ac", "ar", "ch"))
            .withUserConfiguration(ParticipantSimulator.class, FraudServiceSimulator.class,
                    AccountServiceSimulator.class);

    @Test
    void simulatorProfile_enablesBothStubsByDefault() {
        runner.withPropertyValues("spring.profiles.active=simulator").run(ctx -> {
            assertThat(ctx).hasSingleBean(FraudServiceSimulator.class);
            assertThat(ctx).hasSingleBean(AccountServiceSimulator.class);
        });
    }

    @Test
    void accountStub_canBeDisabled_toWorkWithRealAccountService() {
        runner.withPropertyValues("spring.profiles.active=simulator", "simulator.account.enabled=false").run(ctx -> {
            assertThat(ctx).hasSingleBean(FraudServiceSimulator.class);
            assertThat(ctx).doesNotHaveBean(AccountServiceSimulator.class);
        });
    }

    @Test
    void fraudStub_canBeDisabled() {
        runner.withPropertyValues("spring.profiles.active=simulator", "simulator.fraud.enabled=false").run(ctx -> {
            assertThat(ctx).doesNotHaveBean(FraudServiceSimulator.class);
            assertThat(ctx).hasSingleBean(AccountServiceSimulator.class);
        });
    }

    @Test
    void withoutSimulatorProfile_noStubs() {
        runner.run(ctx -> {
            assertThat(ctx).doesNotHaveBean(ParticipantSimulator.class);
            assertThat(ctx).doesNotHaveBean(FraudServiceSimulator.class);
            assertThat(ctx).doesNotHaveBean(AccountServiceSimulator.class);
        });
    }
}
