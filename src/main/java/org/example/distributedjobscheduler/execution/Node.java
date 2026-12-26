package org.example.distributedjobscheduler.execution;

import java.time.Instant;

/** A running copy of the application. */
public record Node(String id, Status status, Instant startedAt, Instant lastHeartbeatAt, Instant stoppedAt) {

    public enum Status {
        ALIVE,
        /** No heartbeat for a whole lease, without a normal stop. */
        DEAD,
        STOPPED
    }

}
