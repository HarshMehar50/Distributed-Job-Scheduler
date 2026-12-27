package org.example.distributedjobscheduler.limit;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/limits")
class LimitController {

    private static final String NAME = "[A-Za-z0-9._-]{1,100}";

    // Zero is allowed and stops new jobs from starting.
    record LimitRequest(@NotNull @Min(0) @Max(100_000) Integer maxRunning) {
    }

    private final LimitRepository limits;

    LimitController(LimitRepository limits) {
        this.limits = limits;
    }

    @GetMapping
    List<ConcurrencyLimit> list() {
        return limits.list();
    }

    // Running jobs are left alone, so lowering a limit takes effect as they finish.
    @PutMapping("/{scope:queues|types}/{name}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void save(@PathVariable String scope, @PathVariable @Pattern(regexp = NAME) String name,
            @Valid @RequestBody LimitRequest request) {
        limits.save(toScope(scope), name, request.maxRunning());
    }

    @DeleteMapping("/{scope:queues|types}/{name}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void delete(@PathVariable String scope, @PathVariable String name) {
        if (!limits.delete(toScope(scope), name)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No limit for " + scope + "/" + name);
        }
    }

    private static LimitScope toScope(String scope) {
        return scope.equals("queues") ? LimitScope.QUEUE : LimitScope.TYPE;
    }

}
