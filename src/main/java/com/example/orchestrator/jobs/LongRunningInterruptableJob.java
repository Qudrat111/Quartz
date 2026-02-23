package com.example.orchestrator.jobs;

import lombok.extern.slf4j.Slf4j;
import org.quartz.DisallowConcurrentExecution;
import org.quartz.InterruptableJob;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.quartz.PersistJobDataAfterExecution;
import org.quartz.UnableToInterruptJobException;

/**
 * LongRunningInterruptableJob – demonstrates cooperative cancellation of a
 * long-running Quartz job.
 *
 * <h2>Why InterruptableJob?</h2>
 * <p>Quartz worker threads are not daemon threads; you cannot safely call
 * {@link Thread#interrupt()} on them directly from outside the thread.  The
 * {@link InterruptableJob} interface provides a clean contract:
 * <ul>
 *   <li>The <em>calling</em> thread (e.g. a REST endpoint or scheduler shutdown)
 *       calls {@link org.quartz.Scheduler#interrupt(org.quartz.JobKey)}, which
 *       Quartz routes to this job's {@link #interrupt()} method.</li>
 *   <li>{@link #interrupt()} runs in the calling thread – it sets a volatile flag.</li>
 *   <li>The {@link #execute(JobExecutionContext)} loop, running in a worker thread,
 *       checks the flag on each iteration and exits gracefully.</li>
 * </ul>
 *
 * <h2>Thread safety</h2>
 * <p>{@code volatile} guarantees that writes to {@code interrupted} in one thread
 * are immediately visible to other threads without requiring synchronisation.
 * A simple boolean would be subject to CPU cache visibility issues.
 *
 * <p>{@code @DisallowConcurrentExecution} is essential here: if two instances of
 * this job ran concurrently, each would have its own {@code interrupted} flag,
 * making it impossible to interrupt a specific execution.
 *
 * <h2>When to use InterruptableJob</h2>
 * <ul>
 *   <li>Jobs that perform long-running loops (batch processing, large imports)</li>
 *   <li>Jobs that must support graceful shutdown (e.g. on pod termination)</li>
 *   <li>Jobs whose execution can be cancelled by an operator via the management API</li>
 * </ul>
 */
@Slf4j
@DisallowConcurrentExecution
@PersistJobDataAfterExecution
public class LongRunningInterruptableJob implements InterruptableJob {

    /**
     * volatile: the JVM guarantees all threads see the most recent write.
     * Without volatile, the execute() loop might read a stale cached value.
     * This field is written by interrupt() (caller thread) and read by
     * execute() (worker thread) – a classic cross-thread visibility scenario.
     */
    private volatile boolean interrupted = false;

    private static final int TOTAL_STEPS = 100;

    @Override
    public void execute(JobExecutionContext context) throws JobExecutionException {
        JobDataMap data = context.getJobDetail().getJobDataMap();
        int startStep = data.containsKey("lastCompletedStep")
                ? data.getInt("lastCompletedStep") + 1
                : 0;

        log.info("LongRunningInterruptableJob starting from step {}/{}", startStep, TOTAL_STEPS);

        int step = startStep;
        try {
            for (; step < TOTAL_STEPS; step++) {
                // Cooperative cancellation check – exit the loop if interrupted
                if (interrupted) {
                    log.warn("LongRunningInterruptableJob interrupted at step {}/{}. " +
                             "Saving progress for potential resume.", step, TOTAL_STEPS);
                    // Persist the last completed step so a future run can resume
                    data.put("lastCompletedStep", step - 1);
                    return;
                }

                processStep(step);
            }

            // Completed all steps – reset for next run
            data.put("lastCompletedStep", 0);
            data.put("completedAt", java.time.Instant.now().toString());
            log.info("LongRunningInterruptableJob completed all {} steps.", TOTAL_STEPS);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            data.put("lastCompletedStep", step);
            throw new JobExecutionException("Job interrupted during step " + step, e);
        }
    }

    /**
     * Called by Quartz from a different thread when
     * {@link org.quartz.Scheduler#interrupt(org.quartz.JobKey)} is invoked.
     *
     * <p>This method must be non-blocking and return quickly – it merely sets the
     * volatile flag that the execute() loop checks on its next iteration.
     */
    @Override
    public void interrupt() throws UnableToInterruptJobException {
        log.info("LongRunningInterruptableJob.interrupt() called – setting interrupted flag.");
        this.interrupted = true;
    }

    private void processStep(int step) throws InterruptedException {
        log.trace("Processing step {}/{}", step + 1, TOTAL_STEPS);
        Thread.sleep(50); // Simulate work: 50ms × 100 steps = ~5 seconds total
    }
}
