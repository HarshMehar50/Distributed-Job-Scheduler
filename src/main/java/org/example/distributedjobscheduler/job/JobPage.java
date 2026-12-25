package org.example.distributedjobscheduler.job;

import java.util.List;
import java.util.UUID;

/** {@code nextBefore} is the {@code before} value for the next page, or null on the last page. */
public record JobPage(List<Job> jobs, UUID nextBefore) {
}
