package com.example.orchestrator.jobs;

import lombok.extern.slf4j.Slf4j;
import org.quartz.Job;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;

import java.time.Instant;

/**
 * ChainedStepOneJob – first step of a two-step job chain.
 *
 * <h2>Job Chaining in Quartz</h2>
 * <p>Quartz has no native concept of "pipelines" or "DAGs".  Job chaining must
 * be implemented by the application.  Three common approaches:
 *
 * <ol>
 *   <li><b>Programmatic trigger (used here)</b>: At the end of {@code execute()},
 *       call {@code scheduler.triggerJob(nextJobKey, chainData)}.  This fires
 *       Step2 as soon as Step1 finishes.  The advantage is simplicity; the
 *       disadvantage is coupling – Step1 must know Step2's identity.
 *       Storing the next job name in the JobDataMap ({@code nextJob}/{@code nextGroup})
 *       reduces hard-coding.</li>
 *
 *   <li><b>JobListener approach</b>: Register a listener that, in
 *       {@code jobWasExecuted()}, checks if the completed job is Step1 and then
 *       calls {@code scheduler.triggerJob(step2Key)}.  This is more decoupled:
 *       the chain topology lives in the listener, not in the job class.</li>
 *
 *   <li><b>External orchestrator</b>: For complex DAGs with fan-out, fan-in,
 *       conditional branching, or error compensation, use a dedicated workflow
 *       engine (Spring Batch, Temporal, Apache Airflow) instead of Quartz alone.</li>
 * </ol>
 *
 * <h2>Passing data between jobs</h2>
 * <p>Step1 creates a new {@link JobDataMap} with results and passes it to
 * {@code scheduler.triggerJob(key, data)}.  Quartz merges this map with Step2's
 * persisted JobDataMap for that execution only ({@code getMergedJobDataMap()}).
 */
@Slf4j
public class ChainedStepOneJob implements Job {

    @Override
    public void execute(JobExecutionContext context) throws JobExecutionException {
        JobDataMap data = context.getMergedJobDataMap();

        String nextJobName  = data.getString("nextJob");
        String nextJobGroup = data.getString("nextGroup");

        log.info("ChainedStepOneJob started. Will trigger '{}/{}' after completion.",
                nextJobGroup, nextJobName);

        try {
            // Simulate Step 1 work
            String result = performStepOne();
            log.info("ChainedStepOneJob completed with result: {}", result);

            // Build data to pass to Step 2
            JobDataMap chainData = new JobDataMap();
            chainData.put("step1Result", result);
            chainData.put("step1CompletedAt", Instant.now().toString());

            // Trigger Step 2 with chain data – this is the "programmatic trigger" pattern
            Scheduler scheduler = context.getScheduler();
            scheduler.triggerJob(JobKey.jobKey(nextJobName, nextJobGroup), chainData);

            log.info("Successfully triggered next job in chain: '{}/{}'", nextJobGroup, nextJobName);

        } catch (SchedulerException e) {
            log.error("Failed to trigger next job in chain: {}", e.getMessage(), e);
            throw new JobExecutionException("Chain trigger failed", e);
        }
    }

    private String performStepOne() {
        log.debug("Executing step one processing...");
        return "STEP1_RESULT_" + System.currentTimeMillis();
    }
}
