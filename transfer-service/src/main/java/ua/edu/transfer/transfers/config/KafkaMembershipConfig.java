package ua.edu.transfer.transfers.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;

/**
 * Статичне членство в групах Kafka (app.kafka.group-instance-id, змінна KAFKA_GROUP_INSTANCE_ID). Після падіння і рестарту
 * учасник з тим самим group.instance.id одразу отримує свої партиції: брокер не чекає session timeout, щоб вилучити
 * «мертвого», і не перерозподіляє партиції між рештою.
 * <p>
 * Кожен контейнер слухача отримує власний id (id репліки + його топіки), а Spring додає -n для кожного потоку
 * concurrency: кілька контейнерів однієї групи з однаковим id брокер відкидав би як дублікати (FencedInstanceIdException).
 * id має бути стабільним і унікальним для репліки; порожній - звичайне динамічне членство.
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
