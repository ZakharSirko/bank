package ua.edu.transfer.systemtests;

import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.Toxic;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.ToxiproxyContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/**
 * Система для тестів відмовостійкості. account-, transfer- і fraud-service - контейнери з готових jar;
 * Kafka, база account-service і Redis доступні сервісам лише через Toxiproxy, тож тест може додати затримку
 * або «обірвати кабель» посеред саги:
 * <pre>
 *   сервіси --toxiproxy:19093--> Kafka (advertised listener PROXIED = toxiproxy:19093, тож увесь трафік іде через проксі)
 *   account-service --toxiproxy:15432--> Postgres (account_db);  transfer/fraud --> Postgres напряму
 *   account-service --toxiproxy:6380--> Redis (кеш)
 * </pre>
 * JWT видає сам тест ({@link Tokens}); transaction-service і gateway тут не потрібні.
 */
final class BankStack implements AutoCloseable {

    final Network network = Network.newNetwork();
    final Tokens tokens;
    final PostgreSQLContainer<?> postgres;
    final GenericContainer<?> kafka;
    final GenericContainer<?> redis;
    final ToxiproxyContainer toxiproxy;
    final GenericContainer<?> account;
    final GenericContainer<?> transfer;
    final GenericContainer<?> fraud;
    Proxy kafkaProxy;
    Proxy accountDbProxy;
    Proxy redisProxy;

    BankStack() throws Exception {
        tokens = new Tokens();
        Testcontainers.exposeHostPorts(tokens.port());

        postgres = new PostgreSQLContainer<>("postgres:16-alpine").withNetwork(network).withNetworkAliases("postgres")
                .withCopyFileToContainer(MountableFile.forClasspathResource("init-dbs.sql"), "/docker-entrypoint-initdb.d/init-dbs.sql")
                // три БД сервісів в одному контейнері: пули сервісів (DB_POOL_SIZE, 40) + з'єднання тесту - як max_connections
                // у compose; fsync=off - як у PostgreSQLContainer за замовчуванням
                .withCommand("postgres", "-c", "fsync=off", "-c", "max_connections=200");
        // Kafka (KRaft) налаштована явно: слухач PROXIED рекламує toxiproxy:19093, тож після bootstrap клієнти теж ідуть
        // через проксі. KafkaContainer.withListener() для цього не годиться: він додає хост слухача («toxiproxy») як
        // мережевий псевдонім самій Kafka, і частина з'єднань ішла в обхід проксі (обрив Kafka їх не зупиняв).
        kafka = new GenericContainer<>(DockerImageName.parse("apache/kafka:4.3.1")).withNetwork(network)
                .withNetworkAliases("kafka")
                .withEnv(Map.ofEntries(
                        Map.entry("KAFKA_NODE_ID", "1"),
                        Map.entry("KAFKA_PROCESS_ROLES", "broker,controller"),
                        Map.entry("KAFKA_LISTENERS", "INTERNAL://:29092,PROXIED://:19093,CONTROLLER://:9093"),
                        Map.entry("KAFKA_ADVERTISED_LISTENERS", "INTERNAL://kafka:29092,PROXIED://toxiproxy:19093"),
                        Map.entry("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "INTERNAL:PLAINTEXT,PROXIED:PLAINTEXT,CONTROLLER:PLAINTEXT"),
                        Map.entry("KAFKA_INTER_BROKER_LISTENER_NAME", "INTERNAL"),
                        Map.entry("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER"),
                        Map.entry("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@kafka:9093"),
                        Map.entry("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1"),
                        Map.entry("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1"),
                        Map.entry("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1"),
                        Map.entry("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")))
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1).withStartupTimeout(Duration.ofMinutes(2)));
        redis = new GenericContainer<>("redis:7-alpine").withNetwork(network).withNetworkAliases("redis").withExposedPorts(6379);
        toxiproxy = new ToxiproxyContainer(DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.5.0"))
                .withNetwork(network).withNetworkAliases("toxiproxy");
        Startables.deepStart(postgres, kafka, redis, toxiproxy).join();

        ToxiproxyClient client = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort());
        kafkaProxy = client.createProxy("kafka", "0.0.0.0:19093", "kafka:19093");
        accountDbProxy = client.createProxy("account-db", "0.0.0.0:15432", "postgres:5432");
        redisProxy = client.createProxy("redis", "0.0.0.0:6380", "redis:6379");

        String jwks = "http://host.testcontainers.internal:" + tokens.port() + "/jwks";
        System.out.println("Toxiproxy proxies: " + client.getProxies().stream()
                .map(px -> px.getName() + " " + px.getListen() + " -> " + px.getUpstream()).toList());
        Map<String, String> common = Map.of(
                // старт сервісу не має залежати від того, чи встигла БД (через проксі) прийняти перше з'єднання
                "SPRING_FLYWAY_CONNECTRETRIES", "30",
                "SERVER_PORT", "8080", "KAFKA_BOOTSTRAP", "toxiproxy:19093",
                "JWT_ISSUER_URI", Tokens.ISSUER, "JWT_JWK_SET_URI", jwks,
                "DB_USER", postgres.getUsername(), "DB_PASSWORD", postgres.getPassword());
        account = service("account-service", common, Map.of(
                "DB_URL", "jdbc:postgresql://toxiproxy:15432/account_db",
                "REDIS_HOST", "toxiproxy", "REDIS_PORT", "6380", "SHOW_SQL", "false",
                // режим зарахувань і бюджет пачок (mvn test -Dsystest.creditsMode=DEFERRED -Dsystest.batchBudget=N)
                "CREDITS_MODE", System.getProperty("systest.creditsMode", "DEFERRED"),
                "BATCH_MAX_DISTINCT_ACCOUNTS", System.getProperty("systest.batchBudget", "8")));
        transfer = service("transfer-service", common, Map.of(
                "DB_URL", "jdbc:postgresql://postgres:5432/transfer_db",
                // коротший крок, більше спроб: збій на кілька секунд має закінчитися повтором, а не ескалацією
                "TRANSFER_SAGA_STEPTIMEOUT", "3s", "TRANSFER_SAGA_MAXATTEMPTS", "6", "TRANSFER_SAGA_MAXBACKOFF", "20s"));
        fraud = service("fraud-service", common, Map.of(
                "DB_URL", "jdbc:postgresql://postgres:5432/fraud_db",
                // тест робить десятки переказів поспіль від одного клієнта: правило частоти тут не перевіряємо
                "FRAUD_VELOCITY_MAX_COUNT", "100000"));
        Startables.deepStart(account, transfer, fraud).join();
    }

    private GenericContainer<?> service(String module, Map<String, String> common, Map<String, String> own) {
        Path jar = Path.of("..", module, "target", module + "-0.1.0.jar");
        if (!Files.exists(jar)) {
            throw new IllegalStateException("Jar not found: " + jar.toAbsolutePath()
                    + ". Build the services first: mvn -DskipTests package in " + module);
        }
        ImageFromDockerfile image = new ImageFromDockerfile("bank-systest-" + module, true)
                .withFileFromPath("app.jar", jar)
                .withDockerfileFromBuilder(b -> b.from("eclipse-temurin:21-jre")
                        .copy("app.jar", "/app/app.jar")
                        .entryPoint("java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar")
                        .build());
        return new GenericContainer<>(image).withNetwork(network).withNetworkAliases(module)
                .withExposedPorts(8080).withEnv(common).withEnv(own)
                // статичне членство в групах Kafka: після kill + start той самий учасник одразу повертає свої партиції
                .withEnv("KAFKA_GROUP_INSTANCE_ID", module)
                .waitingFor(Wait.forHttp("/actuator/health/readiness").forPort(8080)
                        .withStartupTimeout(Duration.ofMinutes(3)));
    }

    String url(GenericContainer<?> service) {
        return "http://" + service.getHost() + ":" + service.getMappedPort(8080);
    }

    Connection db(String name) throws SQLException {
        return DriverManager.getConnection("jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432)
                + "/" + name, postgres.getUsername(), postgres.getPassword());
    }

    /** Прибирає всі toxics і вмикає проксі (між сценаріями). */
    void heal() throws IOException {
        for (Proxy proxy : new Proxy[]{kafkaProxy, accountDbProxy, redisProxy}) {
            proxy.enable();
            for (Toxic toxic : proxy.toxics().getAll()) {
                toxic.remove();
            }
        }
    }

    /** «Падіння» account-service: kill (без коректного завершення) і новий старт того самого контейнера. */
    void crashAndRestartAccountService(Duration downtime) throws Exception {
        crashAndRestartAccountService(downtime, () -> { });
    }

    interface AfterKill {
        void run() throws Exception;
    }

    /** @param afterKill що зробити одразу після kill, до старту (напр. зняти toxics, що сповільнювали сервіс) */
    void crashAndRestartAccountService(Duration downtime, AfterKill afterKill) throws Exception {
        var docker = DockerClientFactory.instance().client();
        docker.killContainerCmd(account.getContainerId()).exec();
        afterKill.run();
        Thread.sleep(downtime.toMillis());
        docker.startContainerCmd(account.getContainerId()).exec();
        // після рестарту Docker може дати інший host-порт, тож готовність перевіряємо зсередини контейнера
        Instant deadline = Instant.now().plus(Duration.ofMinutes(3));
        while (Instant.now().isBefore(deadline)) {
            var state = docker.inspectContainerCmd(account.getContainerId()).exec().getState();
            if (Boolean.TRUE.equals(state.getRunning())) {
                try {
                    var result = account.execInContainer("curl", "-s", "http://localhost:8080/actuator/health/readiness");
                    if (result.getStdout().contains("\"UP\"")) {
                        return;
                    }
                } catch (com.github.dockerjava.api.exception.ConflictException e) {
                    // контейнер зупинився між перевіркою стану й exec: наступна ітерація покаже причину
                }
            } else if (state.getFinishedAt() != null && !state.getFinishedAt().startsWith("0001")
                    && state.getStartedAt() != null && state.getFinishedAt().compareTo(state.getStartedAt()) > 0) {
                String logs = account.getLogs();
                throw new IllegalStateException("account-service exited after restart (code " + state.getExitCodeLong()
                        + "):\n" + logs.substring(Math.max(0, logs.length() - 4000)));
            }
            Thread.sleep(1000);
        }
        throw new IllegalStateException("account-service did not become ready after restart");
    }

    String logs(GenericContainer<?> service) {
        return service.getLogs();
    }

    @Override
    public void close() {
        for (GenericContainer<?> c : new GenericContainer<?>[]{fraud, transfer, account, toxiproxy, redis, kafka, postgres}) {
            if (c != null) {
                c.stop();
            }
        }
        network.close();
        tokens.close();
    }
}
