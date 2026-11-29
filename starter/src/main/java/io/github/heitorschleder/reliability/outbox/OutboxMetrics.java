package io.github.heitorschleder.reliability.outbox;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Outbox health. A growing {@code reliability.outbox.pending} or {@code reliability.outbox.oldest.age} means the
 * broker is unreachable or the relay is stuck; writes keep working meanwhile. The gauges query the database when
 * the registry is scraped, not on every message.
 */
public class OutboxMetrics implements OutboxRelay.Observer {

    private final Counter published;
    private final Counter failed;

    public OutboxMetrics(MeterRegistry registry, Outbox outbox) {
        Gauge.builder("reliability.outbox.pending", outbox, o -> o.backlog().pending())
                .description("Outbox messages not yet sent")
                .register(registry);
        Gauge.builder("reliability.outbox.oldest.age", outbox, o -> o.backlog().oldestAge().toMillis() / 1000.0)
                .description("Age of the oldest unsent outbox message")
                .baseUnit("seconds")
                .register(registry);
        this.published = Counter.builder("reliability.outbox.sent").tag("result", "published").register(registry);
        this.failed = Counter.builder("reliability.outbox.sent").tag("result", "failed").register(registry);
    }

    @Override
    public void published(PendingMessage message) {
        published.increment();
    }

    @Override
    public void failed(PendingMessage message, Exception cause) {
        failed.increment();
    }
}
