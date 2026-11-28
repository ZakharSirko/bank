package ua.edu.transfer.account;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = {"ua.edu.transfer.account", "ua.edu.transfer.common.security",
        "ua.edu.transfer.common.web", "ua.edu.transfer.common.kafka",
        "ua.edu.transfer.common.messaging", "ua.edu.transfer.common.outbox", "ua.edu.transfer.common.persistence"})
public class AccountServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(AccountServiceApplication.class, args);
    }
}
