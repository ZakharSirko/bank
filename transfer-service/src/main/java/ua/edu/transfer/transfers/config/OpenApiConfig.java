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

    /** Two equivalent schemes: Keycloak login from Swagger UI, or a Bearer token pasted by hand. */
    @Bean
    OpenAPI transferServiceOpenApi(@Value("${spring.security.oauth2.resourceserver.jwt.issuer-uri}") String issuer) {
        return new OpenAPI().info(new Info()
                        .title("Transfer Service API")
                        .description("Transfer intake and saga orchestration (reservation, credit, compensation). "
                                + "Roles: CLIENT (own transfers), OPERATOR / ADMIN (all transfers, manual review)")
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
