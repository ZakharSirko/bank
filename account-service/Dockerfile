# Self-contained image build from sources, run from the repository root because the service depends on ../common:
#   docker build -f account-service/Dockerfile .
# The main docker-compose.yml uses Dockerfile.runtime with a prebuilt jar instead.
FROM maven:3.10.0-eclipse-temurin-27 AS build

WORKDIR /app

COPY common common
COPY account-service account-service

RUN mvn -q -f common/pom.xml install -DskipTests && mvn -q -f account-service/pom.xml package -DskipTests

FROM eclipse-temurin:25-jre

WORKDIR /app

COPY --from=build /app/account-service/target/*.jar app.jar

EXPOSE 8080

ENTRYPOINT ["java", "-jar", "app.jar"]
