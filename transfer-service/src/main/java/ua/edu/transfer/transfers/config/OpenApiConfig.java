package ua.edu.transfer.transfers.config;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.OAuthFlow;
import io.swagger.v3.oas.models.security.OAuthFlows;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
public class OpenApiConfig {

    /** Дві рівноправні схеми: вхід через Keycloak у Swagger UI або вставлений вручну Bearer-токен. */
    @Bean
    OpenAPI transferServiceOpenApi(@Value("${spring.security.oauth2.resourceserver.jwt.issuer-uri}") String issuer) {
        return new OpenAPI().info(new Info()
                        .title("Transfer Service API")
                        .description("Приймання переказів та оркестрація саги (резерв, зарахування, компенсація). "
                                + "Ролі: CLIENT (власні перекази), OPERATOR / ADMIN (усі перекази, ручна перевірка)")
                        .version("0.1.0"))
                .components(new Components()
                        .addSecuritySchemes("keycloak", new SecurityScheme().type(SecurityScheme.Type.OAUTH2)
                                .flows(new OAuthFlows().authorizationCode(new OAuthFlow()
                                        .authorizationUrl(issuer + "/protocol/openid-connect/auth")
                                        .tokenUrl(issuer + "/protocol/openid-connect/token"))))
                        .addSecuritySchemes("bearer", new SecurityScheme().type(SecurityScheme.Type.HTTP)
                                .scheme("bearer").bearerFormat("JWT")))
                .security(List.of(new SecurityRequirement().addList("keycloak"),
                        new SecurityRequirement().addList("bearer")));
    }
}
