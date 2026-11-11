package ua.edu.transfer.account.sharding;

import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.NewTopic;
import org.flywaydb.core.Flyway;
import org.springframework.aop.Advisor;
import org.springframework.aop.support.DefaultPointcutAdvisor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.flyway.FlywayMigrationStrategy;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Role;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import ua.edu.transfer.account.config.TopicProperties;
import ua.edu.transfer.account.messaging.ShardParking;
import ua.edu.transfer.common.outbox.OutboxStore;
import ua.edu.transfer.common.outbox.OutboxTracing;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Sharding of account-db (app.sharding.enabled=true, app.sharding.urls = one JDBC URL per shard, same credentials):
 * <ul>
 *   <li>the application DataSource routes to the shard of the current {@link ShardContext}, one Hikari pool per shard
 *       (spring.datasource.hikari.* applies to each);</li>
 *   <li>Flyway migrates every shard (same schema everywhere);</li>
 *   <li>methods with a {@link ShardKey} parameter run on that account's shard;</li>
 *   <li>outbox publishing, cleanups and outbox metrics run per shard ({@link ShardedOutboxPublishers},
 *       {@link ShardedOutboxMetrics}); the common single-database OutboxPublisher, ProcessedMessageCleanup and
 *       OutboxMetrics are off.</li>
 * </ul>
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "app.sharding.enabled", havingValue = "true")
public class ShardingConfig {

    @Bean
    @Primary
    ShardRoutingDataSource dataSource(Shards shards, DataSourceProperties properties, Environment environment) {
        List<DataSource> pools = new ArrayList<>();
        Binder binder = Binder.get(environment);
        for (int shard = 0; shard < shards.count(); shard++) {
            HikariDataSource pool = DataSourceBuilder.create().type(HikariDataSource.class).url(shards.urls().get(shard))
                    .username(properties.determineUsername()).password(properties.determinePassword()).build();
            binder.bind("spring.datasource.hikari", Bindable.ofInstance(pool));
            pool.setPoolName("account-shard-" + shard);
            pools.add(pool);
        }
        return new ShardRoutingDataSource(pools);
    }

    @Bean
    FlywayMigrationStrategy migrateEveryShard(ShardRoutingDataSource dataSource) {
        return flyway -> dataSource.shards().forEach(shard ->
                Flyway.configure().configuration(flyway.getConfiguration()).dataSource(shard).load().migrate());
    }

    @Bean
    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    static Advisor shardKeyAdvisor(Shards shards) {
        DefaultPointcutAdvisor advisor = new DefaultPointcutAdvisor(ShardKeyInterceptor.POINTCUT, new ShardKeyInterceptor(shards));
        advisor.setOrder(Ordered.HIGHEST_PRECEDENCE);
        return advisor;
    }

    /** Retry topics of records parked while their shard was unreachable (ShardParking), and their dead-letter topics. */
    @Bean
    KafkaAdmin.NewTopics shardRetryTopics(TopicProperties topics, @Value("${app.kafka.partitions:12}") int partitions) {
        List<NewTopic> retryTopics = new ArrayList<>();
        for (String topic : List.of(topics.accountCommands(), topics.choreography(), topics.accountCredits())) {
            retryTopics.add(TopicBuilder.name(topic + ShardParking.RETRY_SUFFIX).partitions(partitions).replicas(1).build());
            retryTopics.add(TopicBuilder.name(topic + ShardParking.RETRY_SUFFIX + ".DLT").partitions(partitions).replicas(1)
                    .build());
        }
        return new KafkaAdmin.NewTopics(retryTopics.toArray(NewTopic[]::new));
    }

    /** The shard breakers' state and calls as metrics (resilience4j_circuitbreaker_*{name="account-shard-N"}), for alerts. */
    @Bean
    io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics shardBreakerMetrics(
            Shards shards, io.micrometer.core.instrument.MeterRegistry registry) {
        var metrics = io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(
                shards.breakerRegistry());
        metrics.bindTo(registry);
        return metrics;
    }

    @Bean
    ShardedOutboxMetrics shardedOutboxMetrics(Shards shards, JdbcTemplate jdbc) {
        return new ShardedOutboxMetrics(shards, jdbc);
    }

    @Bean
    @ConditionalOnProperty(name = "outbox.publisher.enabled", havingValue = "true", matchIfMissing = true)
    ShardedOutboxPublishers shardedOutboxPublishers(Shards shards, OutboxStore store, KafkaTemplate<String, String> kafka,
                                                    OutboxTracing tracing, PlatformTransactionManager transactionManager,
                                                    JdbcTemplate jdbc,
                                                    @Value("${outbox.publisher.batch-size:100}") int batchSize,
                                                    @Value("${outbox.publisher.max-batches-per-run:50}") int maxBatchesPerRun,
                                                    @Value("${outbox.publisher.ack-timeout:10s}") Duration ackTimeout,
                                                    @Value("${outbox.publisher.lanes:4}") int lanes,
                                                    @Value("${outbox.publisher.retention:7d}") Duration retention,
                                                    @Value("${outbox.publisher.busy-retry:20ms}") Duration busyRetry,
                                                    @Value("${app.processed-messages.retention:8d}") Duration processedRetention,
                                                    @Value("${app.processed-messages.cleanup.batch-size:5000}") int processedBatch,
                                                    @Value("${outbox.publisher.session-lane-lock:false}") boolean sessionLaneLock,
                                                    ObjectProvider<ShardRoutingDataSource> routing) {
        // session lane locks are taken in each shard's own pool (the shard of the publisher's transactions)
        List<DataSource> lockShards = sessionLaneLock ? routing.getObject().shards() : List.of();
        return new ShardedOutboxPublishers(shards, store, kafka, tracing, transactionManager, jdbc,
                new ShardedOutboxPublishers.Settings(batchSize, maxBatchesPerRun, ackTimeout, lanes, retention, busyRetry,
                        processedRetention, processedBatch), lockShards);
    }
}
