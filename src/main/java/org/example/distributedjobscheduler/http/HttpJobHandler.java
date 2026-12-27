package org.example.distributedjobscheduler.http;

import java.io.IOException;
import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.SystemDefaultDnsResolver;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.impl.routing.DefaultRoutePlanner;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.util.Timeout;
import org.example.distributedjobscheduler.execution.JobContext;
import org.example.distributedjobscheduler.execution.JobHandler;
import org.example.distributedjobscheduler.execution.PermanentFailureException;
import org.example.distributedjobscheduler.http.PublicAddressResolver.BlockedAddressException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/*
  Runs a job by calling a URL. Any 2xx answer means success. Answers that may be temporary (408, 425, 429
  and 5xx) and connection problems are retried, all others are permanent failures.
 */
@Component
class HttpJobHandler implements JobHandler, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(HttpJobHandler.class);
    private static final int MAX_CONNECTIONS = 1000;
    private static final int MAX_SKIPPED_BYTES = 64 * 1024;

    private final HttpProperties properties;
    private final PoolingHttpClientConnectionManager connections;
    private final CloseableHttpClient client;

    @Autowired
    HttpJobHandler(HttpProperties properties) {
        this(properties, SystemDefaultDnsResolver.INSTANCE);
        if (properties.signingSecret().isEmpty()) {
            log.warn("HTTP jobs are sent unsigned, because scheduler.http.signing-secret is not set");
        }
    }

    HttpJobHandler(HttpProperties properties, DnsResolver dns) {
        this.properties = properties;
        Timeout connectTimeout = Timeout.of(properties.connectTimeout());
        Timeout responseTimeout = Timeout.of(properties.responseTimeout());
        connections = PoolingHttpClientConnectionManagerBuilder.create()
                .setDnsResolver(new PublicAddressResolver(dns, properties.allowedHosts()))
                // The number of worker threads is the real limit.
                .setMaxConnTotal(MAX_CONNECTIONS)
                .setMaxConnPerRoute(MAX_CONNECTIONS)
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setConnectTimeout(connectTimeout)
                        .setSocketTimeout(responseTimeout)
                        .build())
                .build();
        client = HttpClients.custom()
                .setConnectionManager(connections)
                // An idle connection that the server has closed meanwhile would cost the job an attempt.
                .setConnectionReuseStrategy((request, response, context) -> false)
                .setDefaultRequestConfig(RequestConfig.custom()
                        .setResponseTimeout(responseTimeout)
                        .setProtocolUpgradeEnabled(false)
                        .build())
                // Always connect directly: a proxy would do its own lookup and get around the address check.
                .setRoutePlanner(new DefaultRoutePlanner(null))
                .setUserAgent("distributed-job-scheduler")
                // The scheduler does the retries. A redirect could lead anywhere, so it is not followed.
                .disableAutomaticRetries()
                .disableRedirectHandling()
                .disableCookieManagement()
                .disableAuthCaching()
                .disableContentCompression()
                .build();
    }

    @Override
    public String type() {
        return "http";
    }

    @Override
    public void handle(JobContext context) throws Exception {
        HttpUriRequestBase request = createRequest(HttpCall.parse(context.payload()), context);
        int status = send(request);
        if (status >= 200 && status < 300) {
            return;
        }
        String message = "The server answered with status " + status;
        if (status == 408 || status == 425 || status == 429 || status >= 500) {
            throw new IOException(message);
        }
        throw new PermanentFailureException(message);
    }

    int openConnections() {
        return connections.getTotalStats().getLeased() + connections.getTotalStats().getAvailable();
    }

    @Override
    public void close() throws IOException {
        client.close();
    }

    private HttpUriRequestBase createRequest(HttpCall call, JobContext context) {
        HttpUriRequestBase request = new HttpUriRequestBase(call.method(), call.url());
        call.headers().forEach(request::setHeader);
        if (call.body().length > 0) {
            boolean ownType = request.containsHeader(HttpHeaders.CONTENT_TYPE);
            request.setEntity(new ByteArrayEntity(call.body(), ownType ? null : ContentType.APPLICATION_JSON));
        }
        String jobId = context.jobId().toString();
        String fencingToken = Long.toString(context.fencingToken());
        request.setHeader("X-Scheduler-Job-Id", jobId);
        request.setHeader("X-Scheduler-Fencing-Token", fencingToken);
        if (!properties.signingSecret().isEmpty()) {
            String timestamp = Long.toString(Instant.now().getEpochSecond());
            request.setHeader("X-Scheduler-Timestamp", timestamp);
            request.setHeader("X-Scheduler-Signature", RequestSigner.sign(properties.signingSecret(), timestamp,
                    jobId, fencingToken, call.method(), call.url().toString(), call.body()));
        }
        return request;
    }

    // Lets the server finish a normal answer, so that it does not see a broken connection.
    private static void skipSmallBody(HttpEntity body) {
        if (body == null || body.getContentLength() < 0 || body.getContentLength() > MAX_SKIPPED_BYTES) {
            return;
        }
        try {
            EntityUtils.consume(body);
        } catch (IOException e) {
            // The status is known already and is all that counts.
        }
    }

    /*
      Interrupting a thread does not stop it from waiting for the network. So another thread does that,
      and this one aborts the request when the job is cancelled or times out.
     */
    private int send(HttpUriRequestBase request) throws Exception {
        FutureTask<Integer> call = new FutureTask<>(() -> {
            ClassicHttpResponse response = client.executeOpen(null, request, null);
            try {
                skipSmallBody(response.getEntity());
            } finally {
                // Drops the connection. Closing the response instead would first read all of its body,
                // which may never end.
                request.abort();
            }
            return response.getCode();
        });
        Thread.ofVirtual().name("http-job").start(call);
        try {
            return call.get();
        } catch (InterruptedException e) {
            request.abort();
            throw e;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof BlockedAddressException blocked) {
                throw new PermanentFailureException(blocked.getMessage(), blocked);
            }
            if (e.getCause() instanceof Exception cause) {
                throw cause;
            }
            throw e;
        }
    }

}
