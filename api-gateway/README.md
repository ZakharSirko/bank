# API Gateway

Spring Boot 3.3 · Spring Cloud Gateway 4.1 (2023.0.3) · Resilience4j · Spring Security (resource server + OAuth2 client) · Spring Session (Redis)

Єдина точка входу платформи: маршрутизація до account-, transfer- і transaction-service, перевірка JWT, BFF-логін для браузера
з TokenRelay, CORS, rate limiting, circuit breaker, кореляційний `X-Request-Id`. Деталі й обґрунтування — `../reports/API-GATEWAY-REPORT.md`.

## Запуск
```bash
mvn spring-boot:run                     # порт 8088; сервіси - на 8080/8083/8081, Keycloak - 8180, Redis - 6379
# або в Docker разом із сервісами (з кореня репозиторію):
docker compose --profile apps up -d --build
```

| Адреса | Що |
|---|---|
| `/api/v1/...`, `/api/v2/accounts/...` | API сервісів (шляхи без змін) |
| `/oauth2/authorization/keycloak` | вхід через Keycloak (BFF, cookie `BANK_SESSION`) |
| `POST /logout` | вихід (сесія + Keycloak), потрібен `X-XSRF-TOKEN` |
| `/swagger-ui.html` | Swagger UI з описами всіх сервісів |
| `/actuator/health` | публічно; `/actuator/circuitbreakers`, `/actuator/gateway/routes` - роль ADMIN |

## Тести
```bash
mvn test        # потребує Docker (Testcontainers: redis:7-alpine); сервіси - заглушки на вбудованому HTTP-сервері JDK
```
