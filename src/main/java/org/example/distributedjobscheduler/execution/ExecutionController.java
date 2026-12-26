package org.example.distributedjobscheduler.execution;

import java.util.List;
import java.util.UUID;
import org.example.distributedjobscheduler.job.JobRepository;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
class ExecutionController {

    private final JobRepository jobs;
    private final ExecutionRepository executions;

    ExecutionController(JobRepository jobs, ExecutionRepository executions) {
        this.jobs = jobs;
        this.executions = executions;
    }

    /** Lists the runs of a job, oldest first. */
    @GetMapping("/jobs/{id}/executions")
    List<JobExecution> list(@PathVariable UUID id) {
        if (jobs.findById(id).isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No job with id " + id);
        }
        return executions.findByJobId(id);
    }

}
