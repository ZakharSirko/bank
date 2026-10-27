package ua.edu.transfer.common.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;

/**
 * Static group membership (app.kafka.group-instance-id / KAFKA_GROUP_INSTANCE_ID): a member restarted with the same
 * group.instance.id gets its partitions back at once, without waiting for the session timeout or a rebalance.
 * <p>
 * Each listener container gets its own id (replica id + its topics; Spring appends -n per concurrency thread): containers
 * of one group sharing an id would be fenced by the broker (FencedInstanceIdException). The id must be stable and unique
 * per replica; blank means ordinary dynamic membership.
 */
@Configuration
public class KafkaMembershipConfig {

    @Bean
    ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>> staticGroupMembership(
            @Value("${app.kafka.group-instance-id:}") String instanceId) {
        return container -> {
            if (instanceId.isBlank()) {
                return;
            }
            String[] topics = container.getContainerProperties().getTopics();
            String suffix = topics == null ? container.getListenerId() : String.join("_", topics);
            container.getContainerProperties().getKafkaConsumerProperties()
                    .setProperty(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId + "-" + suffix);
        };
    }
}
