package org.example.distributedjobscheduler.execution;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.stereotype.Component;

@Component
class JobHandlerRegistry {

    private final Map<String, JobHandler> handlers = new HashMap<>();

    JobHandlerRegistry(List<JobHandler> handlers) {
        for (JobHandler handler : handlers) {
            JobHandler existing = this.handlers.putIfAbsent(handler.type(), handler);
            if (existing != null) {
                throw new IllegalStateException("Two handlers for job type '%s': %s and %s".formatted(
                        handler.type(), existing.getClass().getName(), handler.getClass().getName()));
            }
        }
    }

    Set<String> types() {
        return Set.copyOf(handlers.keySet());
    }

    JobHandler get(String type) {
        return handlers.get(type);
    }

}
