package org.example.distributedjobscheduler.execution;

/*
  Runs all jobs of one type. Register a handler by making it a Spring bean.

  <p>Handlers must be idempotent, because a job can run more than once. They are called from several
  threads at the same time. Throwing an exception fails the attempt, and throwing a
  PermanentFailureException also prevents a retry.
 */
public interface JobHandler {

    /** The job type this handler runs, matching {@code type} in the job API. */
    String type();

    void handle(JobContext context) throws Exception;

}
