package org.example.distributedjobscheduler.schedule;

import jakarta.validation.Valid;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/schedules")
class ScheduleController {

    private final ScheduleRepository schedules;

    ScheduleController(ScheduleRepository schedules) {
        this.schedules = schedules;
    }

    @PostMapping
    ResponseEntity<Schedule> create(@Valid @RequestBody CreateScheduleRequest request) {
        String payload = request.payload() == null ? "{}" : request.payload().toString();
        Instant nextRunAt;
        try {
            nextRunAt = new CronTicks(request.cron(), request.timeZone()).after(schedules.now());
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage(), e);
        }
        Schedule schedule;
        try {
            schedule = schedules.insert(request, payload, nextRunAt)
                    .orElseThrow(() -> new ResponseStatusException(HttpStatus.CONFLICT,
                            "There is already a schedule named " + request.name()));
        } catch (DataIntegrityViolationException e) {
            // Valid JSON that jsonb cannot store, such as a null character or an enormous number.
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "The payload contains a value that cannot be stored", e);
        }
        return ResponseEntity.created(URI.create("/schedules/" + schedule.id())).body(schedule);
    }

    @GetMapping
    List<Schedule> list() {
        return schedules.list();
    }

    @GetMapping("/{id}")
    Schedule get(@PathVariable UUID id) {
        return schedules.findById(id).orElseThrow(() -> notFound(id));
    }

    // Jobs that were already created are kept and still run.
    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void delete(@PathVariable UUID id) {
        if (!schedules.delete(id)) {
            throw notFound(id);
        }
    }

    @PostMapping("/{id}/pause")
    Schedule pause(@PathVariable UUID id) {
        schedules.pause(id);
        return get(id);
    }

    // Continues with the next tick from now on. Ticks during the pause do not count as missed.
    @PostMapping("/{id}/resume")
    Schedule resume(@PathVariable UUID id) {
        Schedule schedule = get(id);
        try {
            schedules.resume(id, new CronTicks(schedule.cron(), schedule.timeZone()).after(schedules.now()));
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, e.getMessage(), e);
        }
        return get(id);
    }

    private static ResponseStatusException notFound(UUID id) {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "No schedule with id " + id);
    }

}
