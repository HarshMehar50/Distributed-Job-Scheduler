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

    /** Returns 201 for a new job, or 200 with the original job when a request is repeated with its key. */
    @PostMapping
    ResponseEntity<Job> create(
            @Valid @RequestBody CreateJobRequest request,
            @RequestHeader(name = "Idempotency-Key", required = false)
            @Pattern(regexp = "[!-~]{1,255}", message = "must be 1-255 printable ASCII characters without spaces")
            String idempotencyKey) {
        String payload = request.payload() == null ? "{}" : request.payload().toString();
        Instant runAt = normalize(request.runAt());

        Optional<Job> created;
        try {
            created = jobs.insert(request.type(), payload, runAt, idempotencyKey);
        } catch (DataIntegrityViolationException e) {
            // Valid JSON that jsonb cannot store, such as a \u0000 character or an enormous number.
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "The payload contains a value that cannot be stored", e);
        }
        if (created.isPresent()) {
            Job job = created.get();
            return ResponseEntity.created(URI.create("/jobs/" + job.id())).body(job);
        }
        return jobs.findByIdenticalRequest(request.type(), payload, runAt, idempotencyKey)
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
            @RequestParam(required = false) UUID before,
            @RequestParam(defaultValue = "50") @Min(1) @Max(200) int limit) {
        if (before != null && jobs.findById(before).isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "No job with id " + before);
        }
        // One extra row tells us whether there is another page.
        List<Job> found = jobs.list(status, type, before, limit + 1);
        if (found.size() <= limit) {
            return new JobPage(found, null);
        }
        List<Job> page = found.subList(0, limit);
        return new JobPage(page, page.getLast().id());
    }

    /** Postgres stores microseconds, so finer precision is dropped to keep repeated requests comparable. */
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
