package org.example.distributedjobscheduler.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.SystemDefaultDnsResolver;
import org.example.distributedjobscheduler.execution.JobContext;
import org.example.distributedjobscheduler.execution.PermanentFailureException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

@Timeout(30)
class HttpJobHandlerTests {

    private static final String SECRET = "s".repeat(32);

    private record Received(String method, String path, Map<String, List<String>> headers, String body) {
        String header(String name) {
            return headers.entrySet().stream().filter(entry -> entry.getKey().equalsIgnoreCase(name))
                    .map(entry -> String.join(",", entry.getValue())).findFirst().orElse(null);
        }
    }

    private final List<Received> received = new CopyOnWriteArrayList<>();
    private final CountDownLatch answerSent = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch slowCallArrived = new CountDownLatch(1);
    private final JsonMapper json = new JsonMapper();
    private final UUID jobId = UUID.randomUUID();
    private HttpServer server;
    private ExecutorService serverThreads;
    private String base;

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        serverThreads = Executors.newCachedThreadPool();
        server.setExecutor(serverThreads);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().toString();
            received.add(new Received(exchange.getRequestMethod(), path, Map.copyOf(exchange.getRequestHeaders()),
                    new String(exchange.getRequestBody().readAllBytes())));
            try (exchange) {
                if (path.startsWith("/status/")) {
                    exchange.getResponseHeaders().add("Location", "/redirected");
                    exchange.sendResponseHeaders(Integer.parseInt(path.substring(8)), -1);
                } else if (path.equals("/slow")) {
                    slowCallArrived.countDown();
                    release.await();
                } else if (path.equals("/endless")) {
                    exchange.sendResponseHeaders(200, 0);
                    while (release.getCount() > 0) {
                        exchange.getResponseBody().write(new byte[1000]);
                        exchange.getResponseBody().flush();
                    }
                } else if (path.equals("/answer")) {
                    byte[] answer = new byte[30_000];
                    exchange.sendResponseHeaders(200, answer.length);
                    exchange.getResponseBody().write(answer);
                    answerSent.countDown();
                } else {
                    exchange.sendResponseHeaders(204, -1);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        base = "http://localhost:" + server.getAddress().getPort();
    }

    @AfterEach
    void stopServer() {
        release.countDown();
        server.stop(0);
        serverThreads.shutdownNow();
    }

    @Test
    void sendsSignedRequest() throws Exception {
        call(Set.of("localhost"), """
                {"url":"%s/hook?a=1","method":"PUT","headers":{"X-Custom":"yes"},"body":{"text":"caf\u00e9"}}"""
                .formatted(base));

        Received request = received.getFirst();
        assertThat(request.method()).isEqualTo("PUT");
        assertThat(request.path()).isEqualTo("/hook?a=1");
        assertThat(request.header("X-Custom")).isEqualTo("yes");
        assertThat(request.header("Content-Type")).startsWith("application/json");
        assertThat(request.header("X-Scheduler-Job-Id")).isEqualTo(jobId.toString());
        assertThat(request.header("X-Scheduler-Fencing-Token")).isEqualTo("3");
        byte[] body = "{\"text\":\"caf\u00e9\"}".getBytes(StandardCharsets.UTF_8);
        assertThat(request.header("X-Scheduler-Signature")).isEqualTo(RequestSigner.sign(SECRET,
                request.header("X-Scheduler-Timestamp"), jobId.toString(), "3", "PUT", base + "/hook?a=1", body));
    }

    // Calculated with: printf '1\njob\n3\nPOST\nhttps://example.com/\n{}' | openssl dgst -sha256 -hmac sss...
    @Test
    void signatureFollowsTheDocumentedFormat() {
        assertThat(RequestSigner.sign(SECRET, "1", "job", "3", "POST", "https://example.com/", "{}".getBytes()))
                .isEqualTo("v1=fcca3e90b2c9451482e263821d101ee26f0e42bd27f291f5744dc969b39c743c");
    }

    @ParameterizedTest
    @ValueSource(ints = {500, 503, 429, 408})
    void temporaryErrorsAreRetried(int status) {
        assertThatThrownBy(() -> call(Set.of("localhost"), url(base + "/status/" + status)))
                .isInstanceOf(IOException.class).hasMessageContaining("" + status);
        assertThat(received).hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(ints = {302, 307, 400, 401, 404})
    void otherAnswersArePermanentAndRedirectsAreNotFollowed(int status) {
        assertThatThrownBy(() -> call(Set.of("localhost"), url(base + "/status/" + status)))
                .isInstanceOf(PermanentFailureException.class).hasMessageContaining("" + status);
        assertThat(received).hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"localhost", "LOCALHOST", "127.0.0.1", "127.1", "2130706433", "[::1]", "[::ffff:127.0.0.1]", "0.0.0.0"})
    void internalAddressesAreRefused(String host) {
        String target = "http://" + host + ":" + server.getAddress().getPort() + "/";

        assertThatThrownBy(() -> call(Set.of(), url(target))).isInstanceOf(PermanentFailureException.class);
        assertThat(received).isEmpty();
    }

    @Test
    void publicNameLeadingToAnInternalAddressIsRefused() {
        DnsResolver dns = new DnsResolver() {
            @Override
            public InetAddress[] resolve(String host) throws UnknownHostException {
                return new InetAddress[] {InetAddress.getByName("93.184.215.14"), InetAddress.getLoopbackAddress()};
            }

            @Override
            public String resolveCanonicalHostname(String host) {
                return host;
            }
        };

        assertThatThrownBy(() -> call(Set.of(), url("http://evil.example:" + server.getAddress().getPort()), dns))
                .isInstanceOf(PermanentFailureException.class).hasMessageContaining("evil.example is not a public address");
        assertThat(received).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "10.1.2.3", "172.31.0.1", "192.168.0.1", "169.254.169.254", "100.64.0.1", "0.1.2.3", "224.0.0.1",
            "255.255.255.255", "198.18.0.1", "::", "::1", "fe80::1", "fc00::1", "fd00:ec2::254", "ff02::1",
            "64:ff9b::7f00:1", "2002:7f00:1::", "2001:0:1::", "::7f00:1"})
    void nonPublicAddressesAreRecognised(String address) throws Exception {
        assertThat(PublicAddressResolver.isPublic(InetAddress.getByName(address))).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"1.1.1.1", "172.32.0.1", "100.128.0.1", "93.184.215.14", "2606:4700:4700::1111", "2001:4860:4860::8888"})
    void publicAddressesAreRecognised(String address) throws Exception {
        assertThat(PublicAddressResolver.isPublic(InetAddress.getByName(address))).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{}",
            "{\"url\":5}",
            "{\"url\":\"ftp://localhost/\"}",
            "{\"url\":\"file:///etc/passwd\"}",
            "{\"url\":\"/relative\"}",
            "{\"url\":\"http://user:pw@localhost/\"}",
            "{\"url\":\"http://localhost/\",\"method\":\"TRACE\"}",
            "{\"url\":\"http://localhost/\",\"method\":\"GET\",\"body\":{}}",
            "{\"url\":\"http://localhost/\",\"header\":{}}",
            "{\"url\":\"http://localhost/\",\"headers\":{\"Host\":\"other\"}}",
            "{\"url\":\"http://localhost/\",\"headers\":{\"x-scheduler-job-id\":\"1\"}}",
            "{\"url\":\"http://localhost/\",\"headers\":{\"A\":\"b\\r\\nC: d\"}}"})
    void invalidPayloadIsAPermanentFailure(String payload) {
        assertThatThrownBy(() -> call(Set.of("localhost"), payload)).isInstanceOf(PermanentFailureException.class);
        assertThat(received).isEmpty();
    }

    @Test
    void interruptEndsAWaitingCall() throws Exception {
        AtomicReference<Exception> failure = new AtomicReference<>();
        Thread worker = Thread.ofPlatform().start(() -> {
            try {
                call(Set.of("localhost"), url(base + "/slow"));
            } catch (Exception e) {
                failure.set(e);
            }
        });
        assertThat(slowCallArrived.await(10, TimeUnit.SECONDS)).isTrue();

        worker.interrupt();
        worker.join(Duration.ofSeconds(5));

        assertThat(worker.isAlive()).isFalse();
        assertThat(failure.get()).isInstanceOf(InterruptedException.class);
    }

    @Test
    void silentServerTimesOut() {
        assertThatThrownBy(() -> call(Set.of("localhost"), url(base + "/slow"))).isInstanceOf(IOException.class);
    }

    @Test
    void normalAnswerIsReceivedCompletely() throws Exception {
        call(Set.of("localhost"), url(base + "/answer"));

        assertThat(answerSent.await(2, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void endlessAnswerDoesNotBlock() throws Exception {
        call(Set.of("localhost"), url(base + "/endless"));
    }

    private static String url(String url) {
        return "{\"url\":\"" + url + "\"}";
    }

    private void call(Set<String> allowedHosts, String payload) throws Exception {
        call(allowedHosts, payload, SystemDefaultDnsResolver.INSTANCE);
    }

    private void call(Set<String> allowedHosts, String payload, DnsResolver dns) throws Exception {
        HttpProperties properties = new HttpProperties(allowedHosts, SECRET, Duration.ofSeconds(2), Duration.ofSeconds(3));
        try (HttpJobHandler handler = new HttpJobHandler(properties, dns)) {
            try {
                handler.handle(new JobContext(jobId, UUID.randomUUID(), 3, json.readTree(payload)));
            } finally {
                // The call may still be ending on its own thread after an interrupt.
                await().atMost(Duration.ofSeconds(2)).until(() -> handler.openConnections() == 0);
            }
        }
    }

}
