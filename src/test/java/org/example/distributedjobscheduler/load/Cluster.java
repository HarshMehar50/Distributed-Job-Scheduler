package org.example.distributedjobscheduler.load;

import static org.awaitility.Awaitility.await;

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.example.distributedjobscheduler.DistributedJobSchedulerApplication;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/*
  A Postgres container and scheduler nodes that are real processes, so that they can be killed. The
  nodes' logs are in target/load.
 */
class Cluster implements AutoCloseable {

    record Node(Process process, URI address) {
    }

    private static final Path LOGS = Path.of("target", "load");

    // Testcontainers turns fsync off to make tests faster, which would make the measurements worthless.
    private final PostgreSQLContainer postgres =
            new PostgreSQLContainer("postgres:17-alpine").withCommand("postgres");
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final List<Node> nodes = new ArrayList<>();
    private final JdbcClient jdbc;
    private int started;

    Cluster() {
        postgres.start();
        jdbc = JdbcClient.create(new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
    }

    JdbcClient jdbc() {
        return jdbc;
    }

    Connection connect() throws SQLException {
        return DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    // The nodes that have not been killed or stopped.
    List<Node> nodes() {
        return List.copyOf(nodes);
    }

    // Starts nodes at the same time and waits until all are ready. Settings are like --name=value.
    void start(int count, String... settings) throws IOException {
        List<Node> starting = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            starting.add(launch(settings));
        }
        nodes.addAll(starting);
        for (Node node : starting) {
            await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(200)).until(() -> {
                if (!node.process().isAlive()) {
                    throw new IllegalStateException("A node did not start, see " + LOGS.toAbsolutePath());
                }
                return isReady(node);
            });
        }
    }

    // Ends the process without any warning, like kill -9.
    void kill(Node node) throws InterruptedException {
        nodes.remove(node);
        node.process().destroyForcibly().waitFor();
    }

    void killAll() throws InterruptedException {
        for (Node node : nodes()) {
            kill(node);
        }
    }

    HttpResponse<String> post(Node node, String path, String idempotencyKey, String body)
            throws IOException, InterruptedException {
        return http.send(HttpRequest.newBuilder(node.address().resolve(path))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", idempotencyKey)
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    @Override
    public void close() throws InterruptedException {
        for (Node node : nodes) {
            node.process().destroyForcibly().waitFor(10, TimeUnit.SECONDS);
        }
        postgres.stop();
    }

    private Node launch(String... settings) throws IOException {
        Files.createDirectories(LOGS);
        int number = ++started;
        int port = freePort();
        // Without the test classes, whose configuration does not belong in a real node. It goes in a file
        // because it can be longer than Windows allows for a command.
        String classPath = Arrays.stream(System.getProperty("java.class.path").split(File.pathSeparator))
                .filter(entry -> !Path.of(entry).endsWith("test-classes"))
                .collect(Collectors.joining(File.pathSeparator));
        Path arguments = LOGS.resolve("node-" + number + ".args");
        Files.writeString(arguments, "-cp \"" + classPath.replace("\\", "\\\\") + "\"");

        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx512m",
                "@" + arguments, DistributedJobSchedulerApplication.class.getName(),
                "--server.address=127.0.0.1", "--server.port=" + port,
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword()));
        command.addAll(List.of(settings));
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(LOGS.resolve("node-" + number + ".log").toFile())
                .start();
        // Also ends the nodes if the test run itself is stopped.
        Runtime.getRuntime().addShutdownHook(new Thread(process::destroyForcibly));
        return new Node(process, URI.create("http://127.0.0.1:" + port));
    }

    private boolean isReady(Node node) throws InterruptedException {
        try {
            return http.send(HttpRequest.newBuilder(node.address().resolve("/actuator/health/readiness"))
                    .timeout(Duration.ofSeconds(5)).build(), HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
        } catch (IOException e) {
            return false;
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

}
