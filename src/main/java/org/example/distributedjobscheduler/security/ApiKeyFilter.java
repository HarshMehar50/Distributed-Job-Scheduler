package org.example.distributedjobscheduler.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/*
  Lets only requests with a valid API key through. Without any configured keys the API is open, which is
  allowed only while it can be reached from this machine alone. Health checks and the files of the
  dashboard never need a key. They contain no data: the dashboard asks for a key and uses the API.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
class ApiKeyFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(ApiKeyFilter.class);
    private static final String SCHEME = "Bearer ";
    // Compared with the raw path as it was sent, so there is no way around this by encoding it differently.
    private static final Set<String> OPEN_PATHS = Set.of("/", "/index.html", "/dashboard.js", "/dashboard.css",
            "/actuator/health", "/actuator/health/liveness", "/actuator/health/readiness");

    private final List<byte[]> keyHashes;

    ApiKeyFilter(ApiProperties properties, Environment environment) {
        keyHashes = properties.keys().values().stream().map(ApiKeyFilter::hash).toList();
        if (keyHashes.isEmpty()) {
            if (!isLoopback(environment.getProperty("server.address", ""))) {
                throw new IllegalStateException("The API can be reached from other machines, so it needs an API key. "
                        + "Set scheduler.api.keys.<name>, or set server.address to 127.0.0.1.");
            }
            log.warn("The API is open to everyone on this machine, because no scheduler.api.keys are set");
        }
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        // Even if a job's data ever ended up in the page as HTML, the browser would not run it.
        response.setHeader("Content-Security-Policy",
                "default-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'");
        response.setHeader("X-Content-Type-Options", "nosniff");
        response.setHeader("Referrer-Policy", "no-referrer");
        if (keyHashes.isEmpty() || isOpen(request) || isValid(request.getHeader(HttpHeaders.AUTHORIZATION))) {
            chain.doFilter(request, response);
            return;
        }
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        response.getWriter().write("""
                {"detail":"A valid API key is required","status":401,"title":"Unauthorized"}""");
    }

    private static boolean isOpen(HttpServletRequest request) {
        return request.getMethod().equals("GET") && OPEN_PATHS.contains(request.getRequestURI());
    }

    private boolean isValid(String authorization) {
        if (authorization == null || !authorization.regionMatches(true, 0, SCHEME, 0, SCHEME.length())) {
            return false;
        }
        byte[] hash = hash(authorization.substring(SCHEME.length()).strip());
        boolean valid = false;
        // Compares with every key in constant time, so the duration says nothing about the keys.
        for (byte[] keyHash : keyHashes) {
            valid |= MessageDigest.isEqual(keyHash, hash);
        }
        return valid;
    }

    private static byte[] hash(String key) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // No address means all network interfaces.
    private static boolean isLoopback(String address) {
        try {
            return !address.isBlank() && InetAddress.getByName(address).isLoopbackAddress();
        } catch (UnknownHostException e) {
            return false;
        }
    }

}
