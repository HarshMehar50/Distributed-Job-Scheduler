package org.example.distributedjobscheduler.execution;

import org.springframework.stereotype.Component;

/** Sleeps for {@code millis} from the payload. Useful for trying out long jobs and crash recovery. */
@Component
class SleepJobHandler implements JobHandler {

    @Override
    public String type() {
        return "sleep";
    }

    @Override
    public void handle(JobContext context) throws InterruptedException {
        Thread.sleep(context.payload().required("millis").asLong());
    }

}
