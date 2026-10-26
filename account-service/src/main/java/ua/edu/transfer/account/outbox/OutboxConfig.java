package ua.edu.transfer.account.outbox;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
public class OutboxConfig {

    @Bean
    NewTopic accountEventsTopic(@Value("${app.kafka.partitions:12}") int partitions) {
        return TopicBuilder.name(OutboxService.ACCOUNT_EVENTS_TOPIC).partitions(partitions).replicas(1).build();
    }
}