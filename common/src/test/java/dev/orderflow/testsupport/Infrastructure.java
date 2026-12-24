package dev.orderflow.testsupport;

import java.nio.file.Files;
import java.nio.file.Path;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;

/**
 * Real Postgres and Kafka, started once per test JVM and removed by Testcontainers at the end.
 * Uses the same init.sql as Docker Compose, so tests run with the same restricted logins.
 */
public final class Infrastructure {

    public static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.7-alpine")
            .withDatabaseName("orderflow")
            .withCopyFileToContainer(
                    MountableFile.forHostPath(projectRoot().resolve("infra/postgres/init.sql")),
                    "/docker-entrypoint-initdb.d/init.sql");

    public static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0")
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx384m");

    static {
        POSTGRES.start();
        KAFKA.start();
    }

    private Infrastructure() {
    }

    /** Maven runs tests from the module folder, so walk up to the folder holding compose.yaml. */
    public static Path projectRoot() {
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null && !Files.exists(dir.resolve("compose.yaml"))) {
            dir = dir.getParent();
        }
        if (dir == null) {
            throw new IllegalStateException("compose.yaml not found in any parent folder");
        }
        return dir;
    }
}
