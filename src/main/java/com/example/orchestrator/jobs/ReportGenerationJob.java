package com.example.orchestrator.jobs;

import lombok.extern.slf4j.Slf4j;
import org.quartz.DisallowConcurrentExecution;
import org.quartz.Job;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.quartz.PersistJobDataAfterExecution;

import java.time.Instant;

/**
 * ReportGenerationJob – generates business reports on a weekday morning schedule.
 *
 * <h2>Quartz annotations explained</h2>
 *
 * <h3>{@link DisallowConcurrentExecution}</h3>
 * <p>Tells Quartz to <em>not</em> start a new execution of this job while a
 * previous execution is still running.  Quartz achieves this by inserting a
 * row-level lock in the database (via {@code IS_NONCONCURRENT=TRUE} in
 * {@code QRTZ_JOB_DETAILS}) before the job starts and releasing it after.
 * This is critical for report generation: generating two simultaneous reports
 * would produce duplicate output files and corrupt run-count state.
 *
 * <p>Without this annotation, Quartz would happily start a new execution at
 * the next scheduled time even if the previous run is still in progress.
 *
 * <h3>{@link PersistJobDataAfterExecution}</h3>
 * <p>After the job's {@code execute()} method returns, Quartz serialises the
 * (possibly modified) {@link JobDataMap} back to the {@code QRTZ_JOB_DETAILS}
 * row ({@code IS_UPDATE_DATA=TRUE}).  This enables stateful jobs: the next
 * execution inherits whatever the previous run wrote into the map.
 *
 * <p>Here we use it to maintain a cumulative {@code runCount} and record the
 * last successful run time.
 *
 * <p><b>IMPORTANT</b>: Always combine {@code @PersistJobDataAfterExecution} with
 * {@code @DisallowConcurrentExecution}; without the latter, concurrent executions
 * would write conflicting JobDataMap values back to the DB.
 */
@Slf4j
@DisallowConcurrentExecution
@PersistJobDataAfterExecution
public class ReportGenerationJob implements Job {

    @Override
    public void execute(JobExecutionContext context) throws JobExecutionException {
        JobDataMap data = context.getJobDetail().getJobDataMap();

        String reportType = data.getString("reportType");
        String format     = data.getString("format");
        long   runCount   = data.getLong("runCount");

        /*
         * context.isRecovering() – Quartz sets this to TRUE when a node crashed
         * mid-execution and another node is re-executing this job as part of
         * cluster recovery.  The job was registered with requestRecovery(true),
         * which is the prerequisite.
         *
         * Use this flag to:
         *   - Skip side effects that already completed before the crash
         *   - Log/alert that this is a recovery execution
         *   - Avoid re-sending already-sent notifications
         */
        if (context.isRecovering()) {
            log.warn("ReportGenerationJob is executing as RECOVERY run. " +
                     "Previous execution may have been interrupted. reportType={}", reportType);
        }

        log.info("Starting report generation: type={}, format={}, runCount={}", reportType, format, runCount);

        try {
            // Simulate report generation work
            generateReport(reportType, format);

            // Update persistent state in JobDataMap.
            // These values will be saved to QRTZ_JOB_DETAILS after execute() returns
            // because of @PersistJobDataAfterExecution.
            runCount++;
            data.put("runCount", runCount);
            data.put("lastRunStatus", "SUCCESS");
            data.put("lastRunTime", Instant.now().toString());

            log.info("Report generation completed. Total runs: {}", runCount);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            /*
             * JobExecutionException.setRefireImmediately(true):
             * Instructs Quartz to immediately re-queue this job for execution
             * without waiting for the next scheduled fire time.  Use when the
             * failure is likely transient (e.g. network blip, lock timeout).
             *
             * Contrast with:
             *   setUnscheduleAllTriggers(true)  – remove ALL triggers for this job
             *   setUnscheduleFiringTrigger(true) – remove only the trigger that fired this execution
             */
            JobExecutionException ex = new JobExecutionException(e);
            ex.setRefireImmediately(true);
            throw ex;
        }
    }

    private void generateReport(String reportType, String format) throws InterruptedException {
        // Simulate report generation (100ms per execution)
        log.debug("Generating {} report in {} format...", reportType, format);
        Thread.sleep(100);
    }
}
