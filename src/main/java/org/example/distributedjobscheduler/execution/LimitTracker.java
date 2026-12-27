package org.example.distributedjobscheduler.execution;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.example.distributedjobscheduler.limit.ConcurrencyLimit;
import org.example.distributedjobscheduler.limit.LimitScope;

// Keeps track of how many more jobs of each limited queue and type may start during one claim.
class LimitTracker {

    private final Map<LimitScope, Map<String, Integer>> free = Map.of(
            LimitScope.QUEUE, new HashMap<>(), LimitScope.TYPE, new HashMap<>());

    LimitTracker(List<ConcurrencyLimit> limits) {
        for (ConcurrencyLimit limit : limits) {
            free.get(limit.scope()).put(limit.name(), limit.maxRunning() - limit.running());
        }
    }

    // Takes up a place in the queue and type if both have one left.
    boolean tryStart(String queue, String type) {
        Map<String, Integer> queues = free.get(LimitScope.QUEUE);
        Map<String, Integer> types = free.get(LimitScope.TYPE);
        if (queues.getOrDefault(queue, 1) <= 0 || types.getOrDefault(type, 1) <= 0) {
            return false;
        }
        queues.computeIfPresent(queue, (name, left) -> left - 1);
        types.computeIfPresent(type, (name, left) -> left - 1);
        return true;
    }

    // The queues or types that have no place left.
    String[] full(LimitScope scope) {
        return free.get(scope).entrySet().stream()
                .filter(entry -> entry.getValue() <= 0)
                .map(Map.Entry::getKey)
                .toArray(String[]::new);
    }

}
