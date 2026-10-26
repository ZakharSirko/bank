package ua.edu.transfer.transfers.saga;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.scheduling.TaskScheduler;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Усі @Scheduled-задачі сервісу (сканер таймаутів саги, оновлення лічильника допуску, опитування outbox, погодинні
 * чистки) виконує спільний планувальник Spring. З одним потоком (типово в Spring Boot) довга чистка processed_messages
 * зупиняла б сканер таймаутів і лічильник допуску на весь свій час.
 */
@SpringBootTest(properties = {
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"})
@Testcontainers
class SchedulerIsolationIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    TaskScheduler scheduler;

    @Test
    void aLongScheduledTask_doesNotDelayTheOthers() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch otherRan = new CountDownLatch(1);
        scheduler.schedule(() -> {                                   // «довга чистка»
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, Instant.now());
        scheduler.schedule(otherRan::countDown, Instant.now().plusMillis(100));   // «сканер таймаутів»

        boolean ranWhileTheLongTaskRuns = otherRan.await(2, TimeUnit.SECONDS);
        release.countDown();
        assertThat(ranWhileTheLongTaskRuns).isTrue();
    }
}
