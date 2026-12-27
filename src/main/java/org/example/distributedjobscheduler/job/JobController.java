package org.example.distributedjobscheduler.job;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;
import java.net.URI;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/jobs")
class JobController {

    private static final Instant MAX_RUN_AT = Instant.parse("9999-12-31T23:59:59Z");

    private final JobRepository jobs;

    JobController(JobRepository jobs) {
        this.jobs = jobs;
    }

    // Returns 201 for a new job, or 200 with the original job when a request is repeated with its key.
    @PostMapping
    ResponseEntity<Job> create(
            @Valid @RequestBody CreateJobRequest request,
            @RequestHeader(name = "Idempotency-Key", required = false)
            @Pattern(regexp = "[!-~]{1,255}", message = "must be 1-255 printable ASCII characters without spaces")
            String idempotencyKey) {
        String payload = request.payload() == null ? "{}" : request.payload().toString();
        NewJob job = new NewJob(request.type(), payload, normalize(request.runAt()),
                request.maxAttempts(), request.timeoutSeconds(), request.queue(), request.priority(), idempotencyKey);

        Optional<Job> created;
        try {
            created = jobs.insert(job);
        } catch (DataIntegrityViolationException e) {
            // Valid JSON that jsonb cannot store, such as a \u0000 character or an enormous number.
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "The payload contains a value that cannot be stored", e);
        }
        if (created.isPresent()) {
            return ResponseEntity.created(URI.create("/jobs/" + created.get().id())).body(created.get());
        }
        return jobs.findByIdenticalRequest(job)
                .map(ResponseEntity::ok)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.CONFLICT,
                        "This Idempotency-Key was already used for a different request"));
    }

    @GetMapping("/{id}")
    Job get(@PathVariable UUID id) {
        return jobs.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No job with id " + id));
    }

    @GetMapping
    JobPage list(
            @RequestParam(required = false) JobStatus status,
            @RequestParam(required = false) @Pattern(regexp = "[A-Za-z0-9._-]{1,100}") String type,
            @RequestParam(required = false) @Pattern(regexp = "[A-Za-z0-9._-]{1,100}") String queue,
            @RequestParam(required = false) UUID scheduleId,
            @RequestParam(required = false) UUID before,
            @RequestParam(defaultValue = "50") @Min(1) @Max(200) int limit) {
        if (before != null && jobs.findById(before).isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "No job with id " + before);
        }
        // One extra row tells us whether there is another page.
        List<Job> found = jobs.list(status, type, queue, scheduleId, before, limit + 1);
        if (found.size() <= limit) {
            return new JobPage(found, null);
        }
        List<Job> page = found.subList(0, limit);
        return new JobPage(page, page.getLast().id());
    }

    /*
      Returns 200 once the job is cancelled, or 202 if it is running: its node is then asked to stop it,
      but it may still finish first.
     */
    @PostMapping("/{id}/cancel")
    ResponseEntity<Job> cancel(@PathVariable UUID id) {
        Job job = jobs.cancel(id).orElseGet(() -> get(id));
        return switch (job.status()) {
            case CANCELLED -> ResponseEntity.ok(job);
            case SUCCEEDED, DEAD -> throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "The job has already ended with status " + job.status());
            case PENDING, RUNNING -> ResponseEntity.accepted().body(job);
        };
    }

    // Puts a dead job back in the queue.
    @PostMapping("/{id}/replay")
    Job replay(@PathVariable UUID id) {
        return jobs.replay(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.CONFLICT,
                "Only DEAD jobs can be replayed, but this one is " + get(id).status()));
    }

    // Postgres stores microseconds, so finer precision is dropped to keep repeated requests comparable.
    private static Instant normalize(Instant runAt) {
        if (runAt == null) {
            return null;
        }
        if (runAt.isBefore(Instant.EPOCH) || runAt.isAfter(MAX_RUN_AT)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "runAt must be between 1970 and 9999");
        }
        return runAt.truncatedTo(ChronoUnit.MICROS);
    }

}
