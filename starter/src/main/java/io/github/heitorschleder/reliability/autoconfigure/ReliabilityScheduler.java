package io.github.heitorschleder.reliability.autoconfigure;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Runs the relay and the cleanup on one daemon thread owned by the starter, so the application does not need
 * {@code @EnableScheduling}. A failed run is logged and the next one happens on schedule.
 */
public class ReliabilityScheduler implements SmartLifecycle {

    /** A job run with a fixed delay between the end of one run and the start of the next. */
    public record Job(String name, Duration interval, Runnable task) {}

    private static final Logger log = LoggerFactory.getLogger(ReliabilityScheduler.class);

    private final List<Job> jobs;
    private volatile ScheduledExecutorService executor;

    public ReliabilityScheduler(List<Job> jobs) {
        this.jobs = List.copyOf(jobs);
    }

    /** Names of the scheduled jobs, in registration order. */
    public List<String> jobNames() {
        return jobs.stream().map(Job::name).toList();
    }

    @Override
    public synchronized void start() {
        if (executor != null || jobs.isEmpty()) {
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "reliability-scheduler");
            thread.setDaemon(true);
            return thread;
        });
        for (Job job : jobs) {
            long millis = job.interval().toMillis();
            executor.scheduleWithFixedDelay(() -> run(job), millis, millis, TimeUnit.MILLISECONDS);
        }
    }

    private static void run(Job job) {
        try {
            job.task().run();
        } catch (VirtualMachineError e) {
            throw e;
        } catch (Throwable e) {
            // An exception escaping a periodic task would cancel it silently and for good.
            log.warn("{} failed; retrying in {}", job.name(), job.interval(), e);
        }
    }

    @Override
    public synchronized void stop() {
        if (executor == null) {
            return;
        }
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                log.warn("reliability scheduler did not stop within 10s");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        executor = null;
    }

    @Override
    public boolean isRunning() {
        return executor != null;
    }
}
