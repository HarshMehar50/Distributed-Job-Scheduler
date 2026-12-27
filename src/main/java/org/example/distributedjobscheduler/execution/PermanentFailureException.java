package org.example.distributedjobscheduler.execution;

// Thrown by a handler when trying again cannot help. The job goes straight to the dead-letter state.
public class PermanentFailureException extends RuntimeException {

    public PermanentFailureException(String message) {
        super(message);
    }

    public PermanentFailureException(String message, Throwable cause) {
        super(message, cause);
    }

}
