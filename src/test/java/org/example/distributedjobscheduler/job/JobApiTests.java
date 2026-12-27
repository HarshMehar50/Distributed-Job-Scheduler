package org.example.distributedjobscheduler.job;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.example.distributedjobscheduler.IntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
class JobApiTests {

    @Autowired
    MockMvcTester mvc;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    JsonMapper json;

    @BeforeEach
    void clearJobs() {
        jdbc.sql("DELETE FROM jobs").update();
    }

    @Test
    void createsJobDueNow() throws Exception {
        Instant before = Instant.now();

        MvcTestResult result = post("{\"type\":\"email\",\"payload\":{\"to\":\"a\",\"amount\":1.10}}", null);

        assertThat(result).hasStatus(201);
        JsonNode job = body(result);
        assertThat(result).hasHeader("Location", "/jobs/" + job.get("id").asString());
        assertThat(job.get("status").asString()).isEqualTo("PENDING");
        assertThat(job.get("payload").get("to").asString()).isEqualTo("a");
        assertThat(result.getResponse().getContentAsString()).contains("1.10");
        assertThat(Instant.parse(job.get("runAt").asString()))
                .isBetween(before.minus(Duration.ofMinutes(1)), Instant.now().plus(Duration.ofMinutes(1)));
        assertThat(body(get("/jobs/" + job.get("id").asString()))).isEqualTo(job);
    }

    @Test
    void createsJobForSetTimeWithEmptyPayloadByDefault() throws Exception {
        JsonNode job = body(post("{\"type\":\"email\",\"runAt\":\"2030-01-01T10:00:00+05:30\"}", null));

        assertThat(job.get("runAt").asString()).isEqualTo("2030-01-01T04:30:00Z");
        assertThat(job.get("payload").isEmpty()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"type\":\"email\",\"payload\":{\"a\":1,\"b\":2}}",
            "{\"type\":\"email\",\"payload\":{\"a\":1,\"b\":2},\"runAt\":\"2030-01-01T00:00:00.123456789Z\"}"})
    void repeatedRequestReturnsOriginalJob(String request) throws Exception {
        MvcTestResult first = post(request, "key-1");
        MvcTestResult second = post(request.replace("\"a\":1,\"b\":2", "\"b\":2,\"a\":1"), "key-1");

        assertThat(first).hasStatus(201);
        assertThat(second).hasStatus(200);
        assertThat(body(second)).isEqualTo(body(first));
        assertThat(jobCount()).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"type\":\"other\"}",
            "{\"type\":\"email\",\"maxAttempts\":2}",
            "{\"type\":\"email\",\"timeoutSeconds\":2}",
            "{\"type\":\"email\",\"queue\":\"other\"}",
            "{\"type\":\"email\",\"priority\":6}",
            "{\"type\":\"email\",\"payload\":{\"a\":1}}",
            "{\"type\":\"email\",\"runAt\":\"2030-01-01T00:00:00Z\"}"})
    void sameKeyWithDifferentRequestIsRejected(String different) {
        assertThat(post("{\"type\":\"email\"}", "key-1")).hasStatus(201);

        assertThat(post(different, "key-1")).hasStatus(409);
        assertThat(jobCount()).isEqualTo(1);
    }

    @Test
    void droppingRunAtOnRepeatIsRejected() {
        assertThat(post("{\"type\":\"email\",\"runAt\":\"2030-01-01T00:00:00Z\"}", "key-1")).hasStatus(201);

        assertThat(post("{\"type\":\"email\"}", "key-1")).hasStatus(409);
    }

    @Test
    void requestsWithoutKeyCreateSeparateJobs() {
        post("{\"type\":\"email\"}", null);
        post("{\"type\":\"email\"}", null);

        assertThat(jobCount()).isEqualTo(2);
    }

    @Test
    void concurrentRequestsWithSameKeyCreateOneJob() throws Exception {
        int requests = 20;
        CountDownLatch start = new CountDownLatch(1);
        List<Integer> statuses = new ArrayList<>();
        try (var pool = Executors.newFixedThreadPool(requests)) {
            Callable<Integer> submit = () -> {
                start.await();
                return post("{\"type\":\"email\"}", "same").getResponse().getStatus();
            };
            List<Future<Integer>> results = new ArrayList<>();
            for (int i = 0; i < requests; i++) {
                results.add(pool.submit(submit));
            }
            start.countDown();
            for (Future<Integer> result : results) {
                statuses.add(result.get());
            }
        }

        assertThat(statuses).containsOnly(200, 201).containsOnlyOnce(201);
        assertThat(jobCount()).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{}",
            "{\"type\":\"has space\"}",
            "{\"type\":\"email\",\"payload\":[1]}",
            "{\"type\":\"email\",\"payload\":{\"a\":\"\\u0000\"}}",
            "{\"type\":\"email\",\"payload\":{\"a\":1e999999}}",
            "{\"type\":\"email\",\"runAt\":\"tomorrow\"}",
            "{\"type\":\"email\",\"maxAttempts\":0}",
            "{\"type\":\"email\",\"maxAttempts\":101}",
            "{\"type\":\"email\",\"timeoutSeconds\":0}",
            "{\"type\":\"email\",\"priority\":10}",
            "{\"type\":\"email\",\"priority\":-1}",
            "{\"type\":\"email\",\"queue\":\"\"}",
            "{\"type\":\"email\",\"runAt\":\"+999999999-01-01T00:00:00Z\"}",
            "{\"type\":\"email\",\"run_at\":\"2030-01-01T00:00:00Z\"}",
            "not json"})
    void invalidRequestIsRejected(String request) {
        assertThat(post(request, null)).hasStatus(400).hasContentType(MediaType.APPLICATION_PROBLEM_JSON);
        assertThat(jobCount()).isZero();
    }

    @Test
    void invalidIdempotencyKeyIsRejected() {
        assertThat(post("{\"type\":\"email\"}", "x".repeat(256))).hasStatus(400);
        assertThat(post("{\"type\":\"email\"}", "")).hasStatus(400);
    }

    @Test
    void unknownJobIsNotFound() {
        assertThat(get("/jobs/" + UUID.randomUUID())).hasStatus(404);
        assertThat(get("/jobs/not-a-uuid")).hasStatus(400);
    }

    @Test
    void listsNewestFirstInPages() throws Exception {
        List<String> newestFirst = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            newestFirst.addFirst(body(post("{\"type\":\"email\"}", null)).get("id").asString());
        }

        List<String> seen = new ArrayList<>();
        List<Integer> pageSizes = new ArrayList<>();
        String url = "/jobs?limit=2";
        while (url != null) {
            JsonNode page = body(get(url));
            page.get("jobs").forEach(job -> seen.add(job.get("id").asString()));
            pageSizes.add(page.get("jobs").size());
            JsonNode next = page.get("nextBefore");
            url = next.isNull() ? null : "/jobs?limit=2&before=" + next.asString();
        }

        assertThat(seen).isEqualTo(newestFirst);
        assertThat(pageSizes).containsExactly(2, 2, 1);
    }

    @Test
    void filtersByStatusAndType() throws Exception {
        post("{\"type\":\"email\"}", null);
        String report = body(post("{\"type\":\"report\"}", null)).get("id").asString();
        jdbc.sql("UPDATE jobs SET status = 'SUCCEEDED' WHERE type = 'report'").update();

        JsonNode byStatus = body(get("/jobs?status=SUCCEEDED")).get("jobs");
        assertThat(byStatus.size()).isEqualTo(1);
        assertThat(byStatus.get(0).get("id").asString()).isEqualTo(report);
        assertThat(body(get("/jobs?type=email")).get("jobs").size()).isEqualTo(1);
        assertThat(body(get("/jobs?type=email&status=SUCCEEDED")).get("jobs").size()).isZero();
    }

    @Test
    void invalidListParametersAreRejected() {
        assertThat(get("/jobs?limit=0")).hasStatus(400);
        assertThat(get("/jobs?limit=201")).hasStatus(400);
        assertThat(get("/jobs?status=NOPE")).hasStatus(400);
        assertThat(get("/jobs?before=" + UUID.randomUUID())).hasStatus(400);
    }

    private MvcTestResult post(String request, String idempotencyKey) {
        var builder = mvc.post().uri("/jobs").contentType(MediaType.APPLICATION_JSON).content(request);
        if (idempotencyKey != null) {
            builder = builder.header("Idempotency-Key", idempotencyKey);
        }
        return builder.exchange();
    }

    private MvcTestResult get(String uri) {
        return mvc.get().uri(uri).exchange();
    }

    private JsonNode body(MvcTestResult result) throws Exception {
        return json.readTree(result.getResponse().getContentAsString());
    }

    private int jobCount() {
        return jdbc.sql("SELECT count(*) FROM jobs").query(Integer.class).single();
    }

}
