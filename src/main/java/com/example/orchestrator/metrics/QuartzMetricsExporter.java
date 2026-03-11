package com.example.orchestrator.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * QuartzMetricsExporter – registers Micrometer gauges for Quartz scheduler state.
 *
 * <h2>Purpose</h2>
 * <p>Complements the event-driven metrics in {@link com.example.orchestrator.listeners.GlobalJobListener}
 * (counters, timers) with point-in-time snapshot gauges exposed via
 * {@code /actuator/prometheus}.
 *
 * <h2>Exported metrics</h2>
 * <ul>
 *   <li>{@code quartz.scheduler.running_jobs} – currently executing jobs on this node</li>
 *   <li>{@code quartz.scheduler.thread_pool_size} – configured worker thread count</li>
 *   <li>{@code quartz.scheduler.jobs_executed_total} – cumulative jobs executed since startup</li>
 * </ul>
 *
 * <h2>Micrometer Gauge pattern</h2>
 * <p>A {@link Gauge} represents a value that can go up or down (unlike a Counter
 * which only increases).  Gauges are sampled at scrape time; the lambda passed to
 * {@link Gauge.Builder#register(MeterRegistry)} is called each time Prometheus
 * (or any other registry) polls for the value.
 */
@Slf4j
@Component
public class QuartzMetricsExporter {

    @Autowired
    private Scheduler scheduler;

    @Autowired
    private MeterRegistry meterRegistry;

    // AtomicInteger wrappers so Micrometer can hold a stable reference
    // while the lambda fetches fresh values at each scrape.
    private final AtomicInteger runningJobsGauge   = new AtomicInteger(0);
    private final AtomicInteger threadPoolGauge    = new AtomicInteger(0);
    private final AtomicInteger jobsExecutedGauge  = new AtomicInteger(0);

    /**
     * Registers Gauge metrics once during startup.  The lambdas are called
     * at each Prometheus scrape to produce the current value.
     */
    @PostConstruct
    public void registerMetrics() {
        Gauge.builder("quartz.scheduler.running_jobs",
                        () -> safeGetRunningJobs())
                .description("Number of currently executing Quartz jobs on this node")
                .register(meterRegistry);

        Gauge.builder("quartz.scheduler.thread_pool_size",
                        () -> safeGetThreadPoolSize())
                .description("Configured Quartz thread pool size")
                .register(meterRegistry);

        Gauge.builder("quartz.scheduler.jobs_executed_total",
                        () -> safeGetJobsExecuted())
                .description("Total number of jobs executed since scheduler start")
                .register(meterRegistry);

        log.info("QuartzMetricsExporter: registered Quartz Micrometer gauges");
    }

    private double safeGetRunningJobs() {
        try {
            return scheduler.getCurrentlyExecutingJobs().size();
        } catch (SchedulerException e) {
            log.debug("Could not read running jobs gauge: {}", e.getMessage());
            return 0;
        }
    }

    private double safeGetThreadPoolSize() {
        try {
            return scheduler.getMetaData().getThreadPoolSize();
        } catch (SchedulerException e) {
            log.debug("Could not read thread pool size gauge: {}", e.getMessage());
            return 0;
        }
    }

    private double safeGetJobsExecuted() {
        try {
            return scheduler.getMetaData().getNumberOfJobsExecuted();
        } catch (SchedulerException e) {
            log.debug("Could not read jobs executed gauge: {}", e.getMessage());
            return 0;
        }
    }
}
