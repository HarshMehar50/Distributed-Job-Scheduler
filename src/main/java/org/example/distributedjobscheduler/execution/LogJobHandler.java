package org.example.distributedjobscheduler.execution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Logs the payload. Useful for trying out the scheduler. */
@Component
class LogJobHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(LogJobHandler.class);

    @Override
    public String type() {
        return "log";
    }

    @Override
    public void handle(JobContext context) {
        log.info("Payload: {}", context.payload());
    }

}
