package org.example.distributedjobscheduler.http;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.example.distributedjobscheduler.execution.PermanentFailureException;
import tools.jackson.databind.JsonNode;

// The request described by the payload of an HTTP job.
record HttpCall(String method, URI url, Map<String, String> headers, byte[] body) {

    private static final Set<String> FIELDS = Set.of("url", "method", "headers", "body");
    private static final Set<String> METHODS = Set.of("GET", "POST", "PUT", "PATCH", "DELETE");
    // The HTTP client sets these. Letting a job choose them could confuse servers and proxies.
    private static final Set<String> RESERVED_HEADERS = Set.of(
            "host", "content-length", "transfer-encoding", "connection", "upgrade", "te", "trailer", "expect");

    static HttpCall parse(JsonNode payload) {
        for (String field : payload.propertyNames()) {
            check(FIELDS.contains(field), "Unknown field '" + field + "' in the payload");
        }
        String method = payload.has("method") ? text(payload.get("method"), "method") : "POST";
        check(METHODS.contains(method), "method must be one of " + METHODS);
        JsonNode body = payload.get("body");
        check(body == null || !method.equals("GET"), "A GET request cannot have a body");
        return new HttpCall(method, parseUrl(payload), parseHeaders(payload.get("headers")),
                body == null ? new byte[0] : body.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static URI parseUrl(JsonNode payload) {
        check(payload.has("url"), "url is missing");
        URI url;
        try {
            url = new URI(text(payload.get("url"), "url"));
        } catch (URISyntaxException e) {
            throw new PermanentFailureException("url is invalid", e);
        }
        String scheme = url.getScheme() == null ? "" : url.getScheme().toLowerCase(Locale.ROOT);
        check(scheme.equals("http") || scheme.equals("https"), "url must start with http:// or https://");
        check(url.getHost() != null, "url has no valid host");
        check(url.getRawUserInfo() == null, "url must not contain a user name or password");
        check(url.getRawFragment() == null, "url must not contain a fragment");
        return url;
    }

    private static Map<String, String> parseHeaders(JsonNode headers) {
        Map<String, String> result = new LinkedHashMap<>();
        if (headers == null) {
            return result;
        }
        check(headers.isObject(), "headers must be an object");
        for (Map.Entry<String, JsonNode> header : headers.properties()) {
            String name = header.getKey();
            String value = text(header.getValue(), "Header " + name);
            String lowerCase = name.toLowerCase(Locale.ROOT);
            check(name.matches("[A-Za-z0-9!#$%&'*+.^_`|~-]+"), "A header name is invalid");
            check(!RESERVED_HEADERS.contains(lowerCase) && !lowerCase.startsWith("x-scheduler-"),
                    "Header " + name + " cannot be set");
            // Line breaks would allow adding further headers or requests.
            check(value.chars().allMatch(c -> c >= ' ' && c <= '~'), "Header " + name + " contains invalid characters");
            result.put(name, value);
        }
        return result;
    }

    private static String text(JsonNode node, String name) {
        check(node.isString(), name + " must be a string");
        return node.asString();
    }

    private static void check(boolean valid, String message) {
        if (!valid) {
            throw new PermanentFailureException(message);
        }
    }

}
