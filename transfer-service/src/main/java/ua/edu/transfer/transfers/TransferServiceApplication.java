package ua.edu.transfer.transfers;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = {"ua.edu.transfer.transfers", "ua.edu.transfer.common.security",
        "ua.edu.transfer.common.web", "ua.edu.transfer.common.kafka",
        "ua.edu.transfer.common.messaging", "ua.edu.transfer.common.outbox", "ua.edu.transfer.common.persistence"})
public class TransferServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(TransferServiceApplication.class, args);
    }
}
