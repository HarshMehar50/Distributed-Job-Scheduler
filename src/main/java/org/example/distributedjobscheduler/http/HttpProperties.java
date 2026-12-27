package org.example.distributedjobscheduler.http;

import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("scheduler.http")
record HttpProperties(
        @DefaultValue Set<String> allowedHosts,
        @DefaultValue("") String signingSecret,
        @DefaultValue("5s") Duration connectTimeout,
        @DefaultValue("1m") Duration responseTimeout) {

    HttpProperties {
        allowedHosts = allowedHosts.stream().map(host -> host.toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
        if (!signingSecret.isEmpty() && signingSecret.length() < 32) {
            throw new IllegalArgumentException("scheduler.http.signing-secret must have at least 32 characters");
        }
        // The HTTP client takes zero as no limit.
        if (connectTimeout.toMillis() < 1 || responseTimeout.toMillis() < 1) {
            throw new IllegalArgumentException("scheduler.http timeouts must be at least 1ms");
        }
    }

}
