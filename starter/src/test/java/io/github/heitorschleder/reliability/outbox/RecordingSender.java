package io.github.heitorschleder.reliability.outbox;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;

/** Test sender: records what it sends and fails once for messages matching {@code failOnce}. */
class RecordingSender implements OutboxSender {

    final List<PendingMessage> sent = new CopyOnWriteArrayList<>();
    private volatile Predicate<PendingMessage> failOnce = m -> false;
    private volatile long delayMillis;

    RecordingSender failOnceWhen(Predicate<PendingMessage> predicate) {
        this.failOnce = predicate;
        return this;
    }

    RecordingSender delay(long millis) {
        this.delayMillis = millis;
        return this;
    }

    List<String> sentTypes() {
        return sent.stream().map(PendingMessage::type).toList();
    }

    @Override
    public void send(PendingMessage message) throws Exception {
        if (delayMillis > 0) {
            Thread.sleep(delayMillis);
        }
        if (failOnce.test(message)) {
            failOnce = m -> false;
            throw new java.io.IOException("broker unreachable");
        }
        sent.add(message);
    }
}
