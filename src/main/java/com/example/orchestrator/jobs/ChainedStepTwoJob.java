package com.example.orchestrator.jobs;

import lombok.extern.slf4j.Slf4j;
import org.quartz.Job;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;

/**
 * ChainedStepTwoJob – second step of the job chain; receives data from Step 1.
 *
 * <h2>Chain data flow</h2>
 * <p>When {@link ChainedStepOneJob} calls
 * {@code scheduler.triggerJob(step2Key, chainData)}, Quartz stores the provided
 * {@link JobDataMap} in {@code QRTZ_FIRED_TRIGGERS} for this specific execution.
 * Inside {@code execute()}, calling {@code context.getMergedJobDataMap()} returns
 * a <em>merged</em> view:
 * <ol>
 *   <li>Step2's own persisted JobDataMap (from {@code QRTZ_JOB_DETAILS})</li>
 *   <li>The trigger-time data passed by Step1 (higher priority, overrides #1)</li>
 * </ol>
 *
 * <p>This allows each execution to receive fresh context from its predecessor
 * while still having access to its own configured defaults.
 */
@Slf4j
public class ChainedStepTwoJob implements Job {

    @Override
    public void execute(JobExecutionContext context) throws JobExecutionException {
        // getMergedJobDataMap() combines this job's stored data with data passed
        // by Step1 via scheduler.triggerJob(key, chainData)
        JobDataMap data = context.getMergedJobDataMap();

        String step1Result      = data.getString("step1Result");
        String step1CompletedAt = data.getString("step1CompletedAt");

        log.info("ChainedStepTwoJob started. Received from Step1: result='{}', completedAt='{}'",
                step1Result, step1CompletedAt);

        try {
            performStepTwo(step1Result);
            log.info("ChainedStepTwoJob completed successfully.");

        } catch (Exception e) {
            log.error("ChainedStepTwoJob failed: {}", e.getMessage(), e);
            throw new JobExecutionException("Step two failed", e);
        }
    }

    private void performStepTwo(String step1Result) {
        log.debug("Processing step two with input from step one: {}", step1Result);
        // Simulate processing
    }
}
