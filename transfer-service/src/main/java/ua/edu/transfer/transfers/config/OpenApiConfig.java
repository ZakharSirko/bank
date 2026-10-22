package ua.edu.transfer.transfers.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    OpenAPI transferServiceOpenApi() {
        return new OpenAPI().info(new Info()
                .title("Transfer Service API")
                .description("Приймання переказів та оркестрація саги (резерв, зарахування, компенсація)")
                .version("0.1.0"));
    }
}
