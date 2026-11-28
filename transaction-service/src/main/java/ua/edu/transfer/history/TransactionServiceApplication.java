package ua.edu.transfer.history;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = {"ua.edu.transfer.history", "ua.edu.transfer.common.security",
        "ua.edu.transfer.common.web", "ua.edu.transfer.common.kafka"})
public class TransactionServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(TransactionServiceApplication.class, args);
    }
}
