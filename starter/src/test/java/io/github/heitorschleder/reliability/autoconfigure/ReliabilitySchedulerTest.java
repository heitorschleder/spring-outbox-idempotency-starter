package io.github.heitorschleder.reliability.autoconfigure;

import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ReliabilitySchedulerTest {

    @Test
    void jobKeepsRunningAfterAnError() {
        AtomicInteger runs = new AtomicInteger();
        var scheduler = new ReliabilityScheduler(List.of(new ReliabilityScheduler.Job("flaky", Duration.ofMillis(20), () -> {
            runs.incrementAndGet();
            throw new NoClassDefFoundError("optional/Dependency");
        })));
        scheduler.start();
        try {
            await().atMost(Duration.ofSeconds(5)).until(() -> runs.get() >= 3);
        } finally {
            scheduler.stop();
        }
    }
}
