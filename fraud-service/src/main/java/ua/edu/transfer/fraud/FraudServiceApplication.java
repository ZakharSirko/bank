package ua.edu.transfer.fraud;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Clock;

@SpringBootApplication(scanBasePackages = {"ua.edu.transfer.fraud", "ua.edu.transfer.common.security",
        "ua.edu.transfer.common.web", "ua.edu.transfer.common.kafka",
        "ua.edu.transfer.common.messaging", "ua.edu.transfer.common.outbox", "ua.edu.transfer.common.persistence"})
@EnableScheduling
@ConfigurationPropertiesScan
public class FraudServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(FraudServiceApplication.class, args);
    }

    /** A bean of its own so tests can replace the clock (night rule, sliding window). */
    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
