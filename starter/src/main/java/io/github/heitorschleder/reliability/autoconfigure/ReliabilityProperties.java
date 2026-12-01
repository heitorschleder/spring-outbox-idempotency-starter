package io.github.heitorschleder.reliability.autoconfigure;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.sql.init.DatabaseInitializationMode;

/** Settings under {@code reliability.*}. */
@ConfigurationProperties("reliability")
public class ReliabilityProperties {

    private final Jdbc jdbc = new Jdbc();
    private final IdempotencySettings idempotency = new IdempotencySettings();
    private final OutboxSettings outbox = new OutboxSettings();
    private final InboxSettings inbox = new InboxSettings();
    private final Cleanup cleanup = new Cleanup();

    public Jdbc getJdbc() {
        return jdbc;
    }

    public IdempotencySettings getIdempotency() {
        return idempotency;
    }

    public OutboxSettings getOutbox() {
        return outbox;
    }

    public InboxSettings getInbox() {
        return inbox;
    }

    public Cleanup getCleanup() {
        return cleanup;
    }

    public static class Jdbc {
        /**
         * Whether the starter creates its tables at startup. Prefer copying schema-postgresql.sql into your
         * own migrations and leaving this at NEVER.
         */
        private DatabaseInitializationMode initializeSchema = DatabaseInitializationMode.NEVER;

        public DatabaseInitializationMode getInitializeSchema() {
            return initializeSchema;
        }

        public void setInitializeSchema(DatabaseInitializationMode initializeSchema) {
            this.initializeSchema = initializeSchema;
        }
    }

    public static class IdempotencySettings {
        /**
         * Age after which the cleanup deletes a stored response; a deleted key is treated as new. Not checked on
         * read. Unset (the default): responses are kept forever.
         */
        private Duration retention;

        /** Longest accepted Idempotency-Key. */
        private int maxKeyLength = 255;

        private final Web web = new Web();

        public Duration getRetention() {
            return retention;
        }

        public void setRetention(Duration retention) {
            this.retention = retention;
        }

        public int getMaxKeyLength() {
            return maxKeyLength;
        }

        public void setMaxKeyLength(int maxKeyLength) {
            this.maxKeyLength = maxKeyLength;
        }

        public Web getWeb() {
            return web;
        }

        public static class Web {
            /** Whether idempotency errors are turned into RFC 9457 problem responses in servlet apps. */
            private boolean problemDetails = true;

            public boolean isProblemDetails() {
                return problemDetails;
            }

            public void setProblemDetails(boolean problemDetails) {
                this.problemDetails = problemDetails;
            }
        }
    }

    public static class OutboxSettings {
        /**
         * How long published messages are kept. Unpublished messages are never deleted. Unset (the default):
         * published messages are kept forever.
         */
        private Duration retention;

        private final Relay relay = new Relay();

        private final Tracing tracing = new Tracing();

        private final Kafka kafka = new Kafka();

        public Tracing getTracing() {
            return tracing;
        }

        public Kafka getKafka() {
            return kafka;
        }

        public Duration getRetention() {
            return retention;
        }

        public void setRetention(Duration retention) {
            this.retention = retention;
        }

        public Relay getRelay() {
            return relay;
        }

        public static class Kafka {
            /** Kafka header carrying the message id consumers dedupe on. */
            private String messageIdHeader = "message-id";

            /** Kafka header carrying the message type. */
            private String messageTypeHeader = "message-type";

            public String getMessageIdHeader() {
                return messageIdHeader;
            }

            public void setMessageIdHeader(String messageIdHeader) {
                this.messageIdHeader = messageIdHeader;
            }

            public String getMessageTypeHeader() {
                return messageTypeHeader;
            }

            public void setMessageTypeHeader(String messageTypeHeader) {
                this.messageTypeHeader = messageTypeHeader;
            }
        }

        public static class Tracing {
            /**
             * Whether each message stores the caller's W3C traceparent and is sent inside a span continuing it.
             * Takes effect when Micrometer Tracing provides a Tracer and a Propagator.
             */
            private boolean enabled = true;

            public boolean isEnabled() {
                return enabled;
            }

            public void setEnabled(boolean enabled) {
                this.enabled = enabled;
            }
        }

        public static class Relay {
            /** Whether this instance publishes outbox messages. */
            private boolean enabled = true;

            /** Pause between two drains of the outbox. */
            private Duration interval = Duration.ofMillis(500);

            /** Messages locked and sent per transaction. */
            private int batchSize = 100;

            /**
             * How long one send waits for the broker's acknowledgement. Does not cover the producer's own blocking
             * ({@code max.block.ms}); keep that lower.
             */
            private Duration sendTimeout = Duration.ofSeconds(10);

            public boolean isEnabled() {
                return enabled;
            }

            public void setEnabled(boolean enabled) {
                this.enabled = enabled;
            }

            public Duration getInterval() {
                return interval;
            }

            public void setInterval(Duration interval) {
                this.interval = interval;
            }

            public int getBatchSize() {
                return batchSize;
            }

            public void setBatchSize(int batchSize) {
                this.batchSize = batchSize;
            }

            public Duration getSendTimeout() {
                return sendTimeout;
            }

            public void setSendTimeout(Duration sendTimeout) {
                this.sendTimeout = sendTimeout;
            }
        }
    }

    public static class InboxSettings {
        /**
         * Age after which the cleanup forgets a processed message id; a later redelivery is processed again. Unset
         * (the default): ids are kept forever.
         */
        private Duration retention;

        public Duration getRetention() {
            return retention;
        }

        public void setRetention(Duration retention) {
            this.retention = retention;
        }
    }

    public static class Cleanup {
        /** Whether expired rows are deleted on a schedule. Only tables with a retention are cleaned. */
        private boolean enabled = true;

        /** Pause between two cleanup runs. */
        private Duration interval = Duration.ofHours(1);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getInterval() {
            return interval;
        }

        public void setInterval(Duration interval) {
            this.interval = interval;
        }
    }
}
