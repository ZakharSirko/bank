package ua.edu.transfer.transfers.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
@EnableConfigurationProperties({SagaProperties.class, TopicProperties.class, RassProperties.class})
public class AppConfig {
}
