package org.example.distributedjobscheduler.stats;

import java.util.List;

public record Stats(List<QueueStats> queues, long deadJobs) {
}
