package org.example.distributedjobscheduler.limit;

// How many jobs of a queue or type may run at once on all nodes together, and how many do right now.
public record ConcurrencyLimit(LimitScope scope, String name, int maxRunning, int running) {
}
