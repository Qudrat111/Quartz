package com.example.orchestrator.jobs;

import lombok.extern.slf4j.Slf4j;
import org.quartz.DisallowConcurrentExecution;
import org.quartz.Job;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.quartz.PersistJobDataAfterExecution;

import java.util.Random;

/**
 * DataSyncJob – synchronises data from an external API on a recurring schedule.
 *
 * <h2>Retry pattern using JobDataMap</h2>
 * <p>Quartz does not have a built-in, configurable retry mechanism per se.
 * The standard patterns are:
 * <ol>
 *   <li><b>setRefireImmediately(true)</b> (used here): throws a
 *       {@link JobExecutionException} that tells Quartz to re-queue the job
 *       <em>immediately</em> in the thread pool.  Combined with
 *       {@code @PersistJobDataAfterExecution}, you can track {@code currentRetry}
 *       in the JobDataMap to enforce a maximum retry count.</li>
 *   <li><b>Exponential back-off via SimpleTrigger</b>: reschedule with a new
 *       trigger that fires after an increasing delay.</li>
 *   <li><b>Dead-Letter Queue (DLQ)</b>: when retries are exhausted, write the
 *       failure to {@code JOB_DEAD_LETTER_QUEUE} for manual intervention.
 *       See {@link com.example.orchestrator.service.RetryAndDLQService}.</li>
 * </ol>
 *
 * <h2>Simulated failure</h2>
 * <p>This job has a 30 % random failure rate to demonstrate the retry machinery.
 */
@Slf4j
@DisallowConcurrentExecution
@PersistJobDataAfterExecution
public class DataSyncJob implements Job {

    private static final Random RANDOM = new Random();

    @Override
    public void execute(JobExecutionContext context) throws JobExecutionException {
        JobDataMap data = context.getJobDetail().getJobDataMap();

        String apiEndpoint  = data.getString("apiEndpoint");
        int    maxRetries   = data.getInt("maxRetries");
        int    currentRetry = data.getInt("currentRetry");

        log.info("DataSyncJob started: endpoint={}, retry={}/{}", apiEndpoint, currentRetry, maxRetries);

        try {
            syncData(apiEndpoint);

            // Success: reset retry counter for next scheduled execution
            data.put("currentRetry", 0);
            data.put("lastSyncStatus", "SUCCESS");
            log.info("Data sync succeeded. Retry counter reset.");

        } catch (Exception e) {
            currentRetry++;
            data.put("currentRetry", currentRetry);
            data.put("lastSyncStatus", "FAILED");

            if (currentRetry <= maxRetries) {
                log.warn("Data sync failed (attempt {}/{}): {}. Refire immediately.",
                        currentRetry, maxRetries, e.getMessage());

                /*
                 * setRefireImmediately(true):
                 * Quartz will re-submit this job to the thread pool right away
                 * (as soon as a thread is available).  The job's next scheduled
                 * fire time is NOT advanced; the current execution is effectively
                 * retried inline.
                 *
                 * setUnscheduleAllTriggers(true):
                 * All triggers for this job are removed from the scheduler.
                 * Use only for permanent failures where you never want the job
                 * to run again automatically.
                 *
                 * setUnscheduleFiringTrigger(true):
                 * Only the trigger that fired this execution is removed.
                 * Useful when this job has multiple triggers and only the
                 * failing trigger should be disabled.
                 */
                JobExecutionException ex = new JobExecutionException(e);
                ex.setRefireImmediately(true);
                throw ex;
            } else {
                // Exhausted retries – reset counter and let GlobalJobListener
                // write the failure to JOB_DEAD_LETTER_QUEUE
                data.put("currentRetry", 0);
                log.error("DataSyncJob exhausted all {} retries. DLQ listener will handle.", maxRetries);
                throw new JobExecutionException(e);
            }
        }
    }

    private void syncData(String endpoint) {
        // Simulate 30% failure rate to demonstrate retry behaviour
        if (RANDOM.nextDouble() < 0.3) {
            throw new RuntimeException("Simulated API failure for endpoint: " + endpoint);
        }
        log.debug("Sync complete for endpoint: {}", endpoint);
    }
}
