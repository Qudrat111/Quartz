package com.example.orchestrator.listeners;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.quartz.JobKey;
import org.quartz.JobListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

/**
 * GlobalJobListener – observes every job execution in the scheduler.
 *
 * <h2>Observer Pattern</h2>
 * <p>This class implements the Observer (or Event Listener) design pattern.
 * The {@link org.quartz.Scheduler} is the Subject; this listener is an Observer
 * that reacts to job lifecycle events without modifying the job classes themselves.
 *
 * <p>Being registered as a <em>global</em> listener (via
 * {@link org.springframework.scheduling.quartz.SchedulerFactoryBean#setGlobalJobListeners(JobListener...)})
 * means it automatically receives events from ALL jobs – including jobs registered
 * dynamically at runtime after startup.
 *
 * <h2>Responsibilities</h2>
 * <ul>
 *   <li>Timing: records start time and computes wall-clock duration.</li>
 *   <li>Auditing: writes a row to {@code JOB_EXECUTION_AUDIT} after every execution.</li>
 *   <li>Metrics: increments Prometheus counters and timers.</li>
 *   <li>DLQ: when a job fails (exception != null), writes to {@code JOB_DEAD_LETTER_QUEUE}.</li>
 * </ul>
 */
@Slf4j
@Component
public class GlobalJobListener implements JobListener {

    private static final String LISTENER_NAME = "GlobalJobListener";
    private static final String START_TIME_KEY = "LISTENER_START_TIME";

    // Thread-safe map: jobKey string → start time
    private final ConcurrentHashMap<String, Instant> startTimes = new ConcurrentHashMap<>();

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private MeterRegistry meterRegistry;

    @Override
    public String getName() {
        return LISTENER_NAME;
    }

    /**
     * Called by Quartz just before a job's {@code execute()} method is invoked.
     *
     * <p>We record the start time so we can compute duration in {@link #jobWasExecuted}.
     * We also increment a Prometheus counter so operators can track total job executions
     * per job name.
     */
    @Override
    public void jobToBeExecuted(JobExecutionContext context) {
        JobKey key = context.getJobDetail().getKey();
        Instant start = Instant.now();
        startTimes.put(key.toString(), start);

        log.info("[JOB STARTING] {}/{} | trigger={} | recovering={}",
                key.getGroup(), key.getName(),
                context.getTrigger().getKey().getName(),
                context.isRecovering());

        // Prometheus counter: quartz_job_started_total{job_name="...", job_group="..."}
        Counter.builder("quartz.job.started")
                .tag("job_name", key.getName())
                .tag("job_group", key.getGroup())
                .description("Total number of job executions started")
                .register(meterRegistry)
                .increment();
    }

    /**
     * Called when a {@link org.quartz.TriggerListener} vetoes the job execution.
     *
     * <p>This happens when {@link GlobalTriggerListener#vetoJobExecution()} returns
     * {@code true} (e.g. during maintenance mode).  The job's {@code execute()} is
     * never called; this callback gives us a chance to log the veto and update metrics.
     */
    @Override
    public void jobExecutionVetoed(JobExecutionContext context) {
        JobKey key = context.getJobDetail().getKey();
        log.warn("[JOB VETOED] {}/{} – execution vetoed by TriggerListener (likely maintenance mode)",
                key.getGroup(), key.getName());

        Counter.builder("quartz.job.vetoed")
                .tag("job_name", key.getName())
                .tag("job_group", key.getGroup())
                .description("Total number of job executions vetoed")
                .register(meterRegistry)
                .increment();

        startTimes.remove(key.toString());
    }

    /**
     * Called by Quartz after a job's {@code execute()} method returns
     * (whether successfully or with an exception).
     *
     * <p>This is the primary hook for:
     * <ul>
     *   <li>Computing execution duration</li>
     *   <li>Writing the audit record to {@code JOB_EXECUTION_AUDIT}</li>
     *   <li>Recording a Prometheus timer sample</li>
     *   <li>Writing a DLQ entry on failure</li>
     * </ul>
     *
     * @param jobException null if the job succeeded; non-null if {@code execute()}
     *                     threw a {@link JobExecutionException}
     */
    @Override
    public void jobWasExecuted(JobExecutionContext context, JobExecutionException jobException) {
        JobKey key = context.getJobDetail().getKey();
        Instant start = startTimes.remove(key.toString());
        long runTimeMs = start != null
                ? Duration.between(start, Instant.now()).toMillis()
                : context.getJobRunTime();

        boolean success  = jobException == null;
        String  status   = success ? "SUCCESS" : "FAILED";
        String  errorMsg = success ? null : jobException.getMessage();
        int     retryCount = context.getJobDetail().getJobDataMap().containsKey("currentRetry")
                ? context.getJobDetail().getJobDataMap().getInt("currentRetry")
                : 0;

        log.info("[JOB {}] {}/{} | duration={}ms | retries={}",
                status, key.getGroup(), key.getName(), runTimeMs, retryCount);

        // Write to audit table
        writeAuditRecord(key, runTimeMs, status, errorMsg, retryCount, context);

        // Record Prometheus timer
        Timer.builder("quartz.job.execution.duration")
                .tag("job_name", key.getName())
                .tag("job_group", key.getGroup())
                .tag("status", status)
                .description("Job execution duration in milliseconds")
                .register(meterRegistry)
                .record(Duration.ofMillis(runTimeMs));

        // Write to DLQ on failure (when retries are exhausted)
        if (!success) {
            writeDlqEntry(key, context, jobException, retryCount);
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Private helpers
    // ─────────────────────────────────────────────────────────────────────────

    private void writeAuditRecord(JobKey key, long runTimeMs, String status,
                                   String errorMsg, int retryCount,
                                   JobExecutionContext context) {
        try {
            String instanceId = context.getScheduler().getSchedulerInstanceId();
            jdbcTemplate.update(
                    "INSERT INTO JOB_EXECUTION_AUDIT " +
                    "(job_name, job_group, instance_id, fire_time, run_time_ms, status, error_message, retry_count) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    key.getName(), key.getGroup(), instanceId,
                    Timestamp.from(context.getFireTime().toInstant()),
                    runTimeMs, status, errorMsg, retryCount
            );
        } catch (Exception e) {
            log.error("Failed to write audit record for {}/{}: {}", key.getGroup(), key.getName(), e.getMessage(), e);
        }
    }

    private void writeDlqEntry(JobKey key, JobExecutionContext context,
                                JobExecutionException jobException, int retryCount) {
        try {
            // Serialise JobDataMap to JSON (simplified; use Jackson in production)
            String jobDataJson = context.getJobDetail().getJobDataMap().entrySet().stream()
                    .map(e -> "\"" + e.getKey() + "\":\"" + e.getValue() + "\"")
                    .collect(java.util.stream.Collectors.joining(",", "{", "}"));

            String stackTrace = getStackTrace(jobException);

            jdbcTemplate.update(
                    "INSERT INTO JOB_DEAD_LETTER_QUEUE " +
                    "(job_name, job_group, job_data, error_message, stack_trace, retry_count) " +
                    "VALUES (?, ?, ?::jsonb, ?, ?, ?)",
                    key.getName(), key.getGroup(), jobDataJson,
                    jobException.getMessage(), stackTrace, retryCount
            );
            log.warn("Wrote DLQ entry for failed job {}/{}", key.getGroup(), key.getName());
        } catch (Exception e) {
            log.error("Failed to write DLQ entry for {}/{}: {}", key.getGroup(), key.getName(), e.getMessage(), e);
        }
    }

    private String getStackTrace(Exception e) {
        java.io.StringWriter sw = new java.io.StringWriter();
        e.printStackTrace(new java.io.PrintWriter(sw));
        return sw.toString();
    }
}
