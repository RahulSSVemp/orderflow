package dev.orderflow.e2e;

import dev.orderflow.testsupport.Infrastructure;
import dev.orderflow.testsupport.RedisInfrastructure;
import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

/** Runs a packaged service jar as its own operating system process, so a test can really kill it. */
class ServiceProcess {

    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(90);

    private final String name;
    private final int port;
    private Process process;

    ServiceProcess(String name) {
        this.name = name;
        this.port = freePort();
        Runtime.getRuntime().addShutdownHook(new Thread(this::kill));
    }

    String url() {
        return "http://localhost:" + port;
    }

    void startIfStopped() {
        if (process != null && process.isAlive()) {
            return;
        }
        try {
            start();
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException("Could not start " + name, e);
        }
    }

    private void start() throws IOException, InterruptedException {
        Path jar = Infrastructure.projectRoot().resolve(name + "/target/" + name + ".jar");
        if (!Files.exists(jar)) {
            throw new IllegalStateException(jar + " is missing. Run \"mvn verify\" from the project root.");
        }
        File log = new File("target/" + name + ".log");
        ProcessBuilder builder = new ProcessBuilder(
                System.getProperty("java.home") + "/bin/java", "-Xmx256m", "-jar", jar.toString())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(log));
        builder.environment().putAll(Map.of(
                "SAGA_STEP_TIMEOUT", "2m", // longer than the restarts in these tests take
                "SERVER_PORT", String.valueOf(port),
                "REDIS_HOST", RedisInfrastructure.REDIS.getHost(),
                "REDIS_PORT", String.valueOf(RedisInfrastructure.REDIS.getFirstMappedPort()),
                "DB_URL", Infrastructure.POSTGRES.getJdbcUrl(),
                "KAFKA_BOOTSTRAP_SERVERS", Infrastructure.KAFKA.getBootstrapServers()));
        process = builder.start();
        waitUntilHealthy(log);
    }

    /** Like kill -9: the process gets no chance to finish its work. */
    void kill() {
        if (process != null) {
            process.destroyForcibly().onExit().join();
        }
    }

    private void waitUntilHealthy(File log) throws InterruptedException {
        HttpRequest health = HttpRequest.newBuilder(URI.create(url() + "/actuator/health")).build();
        long deadline = System.nanoTime() + STARTUP_TIMEOUT.toNanos();
        try (HttpClient client = HttpClient.newHttpClient()) {
            while (process.isAlive() && System.nanoTime() < deadline) {
                try {
                    if (client.send(health, HttpResponse.BodyHandlers.discarding()).statusCode() == 200) {
                        return;
                    }
                } catch (IOException e) {
                    // not listening yet
                }
                Thread.sleep(250);
            }
        }
        throw new IllegalStateException(name + " did not start, see " + log.getAbsolutePath());
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
