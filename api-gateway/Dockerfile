# Образ із уже зібраного jar: спершу `mvn -DskipTests package` у теці сервісу.
# Збирається з кореневого docker-compose.yml (профіль apps).
FROM eclipse-temurin:21-jre
WORKDIR /app
RUN useradd --system --uid 10001 app
COPY target/*.jar app.jar
USER app
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
