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
  allowed only while it can be reached from this machine alone.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
class ApiKeyFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(ApiKeyFilter.class);
    private static final String SCHEME = "Bearer ";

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
        if (keyHashes.isEmpty() || isValid(request.getHeader(HttpHeaders.AUTHORIZATION))) {
            chain.doFilter(request, response);
            return;
        }
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        response.getWriter().write("""
                {"detail":"A valid API key is required","status":401,"title":"Unauthorized"}""");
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
