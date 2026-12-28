package org.example.distributedjobscheduler.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class ApiKeyFilterTests {

    private static final String KEY = "a".repeat(32);
    private static final String OTHER_KEY = "b".repeat(32);

    @Test
    void validKeysAreLetThrough() throws Exception {
        ApiKeyFilter filter = filter(Map.of("web", KEY, "batch", OTHER_KEY), "0.0.0.0");

        assertThat(status(filter, "Bearer " + KEY)).isEqualTo(200);
        assertThat(status(filter, "bearer " + OTHER_KEY)).isEqualTo(200);
    }

    @Test
    void otherRequestsAreRejected() throws Exception {
        ApiKeyFilter filter = filter(Map.of("web", KEY), "127.0.0.1");

        assertThat(status(filter, null)).isEqualTo(401);
        assertThat(status(filter, "")).isEqualTo(401);
        assertThat(status(filter, "Bearer ")).isEqualTo(401);
        assertThat(status(filter, "Bearer " + OTHER_KEY)).isEqualTo(401);
        assertThat(status(filter, "Bearer " + KEY + "a")).isEqualTo(401);
        assertThat(status(filter, "Basic " + KEY)).isEqualTo(401);
        assertThat(status(filter, KEY)).isEqualTo(401);
    }

    @ParameterizedTest
    @ValueSource(strings = {"127.0.0.1", "::1", "localhost"})
    void localApiMayBeOpen(String address) throws Exception {
        assertThat(status(filter(Map.of(), address), null)).isEqualTo(200);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "0.0.0.0", "::", "192.168.1.5"})
    void reachableApiNeedsAKey(String address) {
        assertThatThrownBy(() -> filter(Map.of(), address))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("needs an API key");
    }

    @Test
    void shortKeysAreRefusedWithoutShowingThem() {
        assertThatThrownBy(() -> new ApiProperties(Map.of("web", "secret")))
                .hasMessageContaining("scheduler.api.keys.web").hasMessageNotContaining("secret");
    }

    private static ApiKeyFilter filter(Map<String, String> keys, String address) {
        return new ApiKeyFilter(new ApiProperties(keys), new MockEnvironment().withProperty("server.address", address));
    }

    @Test
    void onlyHealthChecksAndDashboardFilesNeedNoKey() throws Exception {
        ApiKeyFilter filter = filter(Map.of("web", KEY), "0.0.0.0");

        assertThat(status(filter, null, "GET", "/")).isEqualTo(200);
        assertThat(status(filter, null, "GET", "/dashboard.js")).isEqualTo(200);
        assertThat(status(filter, null, "GET", "/actuator/health/readiness")).isEqualTo(200);
        assertThat(status(filter, null, "GET", "/actuator/prometheus")).isEqualTo(401);
        assertThat(status(filter, null, "GET", "/actuator/health/../prometheus")).isEqualTo(401);
        assertThat(status(filter, null, "GET", "/stats")).isEqualTo(401);
        assertThat(status(filter, null, "POST", "/")).isEqualTo(401);
    }

    private static int status(ApiKeyFilter filter, String authorization) throws Exception {
        return status(filter, authorization, "GET", "/jobs");
    }

    private static int status(ApiKeyFilter filter, String authorization, String method, String path) throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest(method, path);
        if (authorization != null) {
            request.addHeader("Authorization", authorization);
        }
        MockHttpServletResponse response = new MockHttpServletResponse();
        MockFilterChain chain = new MockFilterChain();
        filter.doFilter(request, response, chain);
        // The request must reach the API exactly when it is not rejected.
        assertThat(chain.getRequest() != null).isEqualTo(response.getStatus() == 200);
        return response.getStatus();
    }

}
