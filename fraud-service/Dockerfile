# Image from a prebuilt jar: run `mvn -DskipTests package` in the service folder first (after `mvn -f common/pom.xml install`).
# Built by the root docker-compose.yml (profile apps).
FROM eclipse-temurin:21-jre
WORKDIR /app
RUN useradd --system --uid 10001 app
COPY target/*.jar app.jar
USER app
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
