package org.example.distributedjobscheduler.stats;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class StatsController {

    private final StatsRepository stats;

    StatsController(StatsRepository stats) {
        this.stats = stats;
    }

    @GetMapping("/stats")
    Stats get() {
        return stats.load();
    }

}
