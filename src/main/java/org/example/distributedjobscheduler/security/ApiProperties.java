package org.example.distributedjobscheduler.security;

import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

// The API keys by the name of the client that uses them.
@ConfigurationProperties("scheduler.api")
record ApiProperties(@DefaultValue Map<String, String> keys) {

    ApiProperties {
        keys.forEach((name, key) -> {
            if (key.length() < 32) {
                throw new IllegalArgumentException("scheduler.api.keys." + name + " must have at least 32 characters");
            }
        });
    }

}
