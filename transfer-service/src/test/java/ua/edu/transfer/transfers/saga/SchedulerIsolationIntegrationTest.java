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
 * All @Scheduled tasks of the service (saga timeout scanner, admission counter refresh, outbox polling, hourly cleanups)
 * share Spring's scheduler. With a single thread (the Spring Boot default) a long processed_messages cleanup would stop the
 * timeout scanner and the admission counter for its whole duration.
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
        scheduler.schedule(() -> {                                   // "long cleanup"
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }, Instant.now());
        scheduler.schedule(otherRan::countDown, Instant.now().plusMillis(100));   // "timeout scanner"

        boolean ranWhileTheLongTaskRuns = otherRan.await(2, TimeUnit.SECONDS);
        release.countDown();
        assertThat(ranWhileTheLongTaskRuns).isTrue();
    }
}
