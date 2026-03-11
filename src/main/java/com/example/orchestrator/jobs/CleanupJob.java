package com.example.orchestrator.jobs;

import lombok.extern.slf4j.Slf4j;
import org.quartz.Job;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;

import java.time.LocalDate;

/**
 * CleanupJob – purges old records based on a configurable retention policy.
 *
 * <h2>Quartz Calendar exclusion (trigger-level concept)</h2>
 * <p>This job's trigger is associated with the {@code "businessHolidays"} calendar
 * (see {@link com.example.orchestrator.config.SchedulerStartupRunner#registerCleanupJob()}).
 * The calendar exclusion is a <em>trigger-level</em> feature, NOT a job-level one.
 *
 * <p>This means:
 * <ul>
 *   <li>The CleanupJob class itself knows nothing about holidays.</li>
 *   <li>Quartz evaluates the calendar before firing the trigger; if the fire time
 *       falls on an excluded date, Quartz advances the next fire time past the
 *       exclusion and reschedules without invoking the job at all.</li>
 *   <li>The same job class could have a second trigger that is <em>not</em>
 *       calendar-constrained (e.g. an emergency cleanup via the REST API).</li>
 * </ul>
 *
 * <p>This separation of concerns is a key Quartz design principle: job classes
 * are scheduling-policy-agnostic.
 */
@Slf4j
public class CleanupJob implements Job {

    @Override
    public void execute(JobExecutionContext context) throws JobExecutionException {
        JobDataMap data = context.getMergedJobDataMap();
        int retentionDays = data.getInt("retentionDays");

        LocalDate cutoffDate = LocalDate.now().minusDays(retentionDays);

        log.info("CleanupJob started: retentionDays={}, cutoffDate={}", retentionDays, cutoffDate);

        try {
            int deleted = performCleanup(cutoffDate);
            log.info("CleanupJob completed: deleted {} records older than {}", deleted, cutoffDate);

        } catch (Exception e) {
            log.error("CleanupJob failed: {}", e.getMessage(), e);
            throw new JobExecutionException("Cleanup failed", e);
        }
    }

    private int performCleanup(LocalDate cutoffDate) {
        // Simulate database cleanup operation
        log.debug("Executing cleanup for records older than {}", cutoffDate);
        int simulatedDeleteCount = (int) (Math.random() * 1000);
        log.debug("Cleanup simulation: would delete {} records", simulatedDeleteCount);
        return simulatedDeleteCount;
    }
}
