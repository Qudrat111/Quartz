package com.example.orchestrator.listeners;

import lombok.extern.slf4j.Slf4j;
import org.quartz.JobExecutionContext;
import org.quartz.Trigger;
import org.quartz.TriggerListener;
import org.springframework.stereotype.Component;

/**
 * GlobalTriggerListener – intercepts trigger events and supports a maintenance
 * mode that vetoes all job executions cluster-wide.
 *
 * <h2>Veto capability</h2>
 * <p>The most powerful feature of {@link TriggerListener} is
 * {@link #vetoJobExecution(Trigger, JobExecutionContext)}: returning {@code true}
 * tells Quartz to skip the job execution entirely.  The trigger still fires (it
 * still counts as a misfire prevention), but the job's {@code execute()} method
 * is never called.
 *
 * <p>Use cases for the veto pattern:
 * <ul>
 *   <li><b>Maintenance windows</b> (implemented here): block all jobs during
 *       scheduled maintenance without having to pause and resume every trigger.</li>
 *   <li><b>Circuit breakers</b>: stop firing jobs if a downstream dependency
 *       (database, API) is known to be unavailable.</li>
 *   <li><b>Rate limiting</b>: veto executions if a certain throughput threshold
 *       has already been reached.</li>
 * </ul>
 *
 * <h2>Maintenance mode design</h2>
 * <p>{@code maintenanceMode} is a {@code volatile boolean} so that changes made
 * by a REST endpoint (running in the Tomcat thread pool) are immediately visible
 * to the Quartz worker threads that call {@code vetoJobExecution()}.
 *
 * <p><b>Cluster note</b>: this volatile flag is in-memory and node-local.
 * For cluster-wide maintenance mode, use a shared state (DB flag, Redis key, or
 * a Quartz scheduler.standby() call).
 */
@Slf4j
@Component
public class GlobalTriggerListener implements TriggerListener {

    private static final String LISTENER_NAME = "GlobalTriggerListener";

    /**
     * volatile: writes from the REST controller thread are visible to all
     * Quartz worker threads without synchronisation overhead.
     */
    private volatile boolean maintenanceMode = false;

    @Override
    public String getName() {
        return LISTENER_NAME;
    }

    /**
     * Called by Quartz when a trigger fires and is about to cause a job to execute.
     * If we return {@code true}, the job is vetoed; {@code jobExecutionVetoed()} is
     * called on all {@link org.quartz.JobListener}s instead of {@code execute()}.
     */
    @Override
    public boolean vetoJobExecution(Trigger trigger, JobExecutionContext context) {
        if (maintenanceMode) {
            log.warn("[TRIGGER VETOED] Maintenance mode is active. Skipping execution of job '{}/{}' " +
                     "triggered by '{}'",
                    context.getJobDetail().getKey().getGroup(),
                    context.getJobDetail().getKey().getName(),
                    trigger.getKey().getName());
            return true; // veto: do NOT execute the job
        }
        return false; // allow execution
    }

    /**
     * Called when a trigger has misfired (fire time was missed by more than
     * {@code misfireThreshold} ms and the scheduler was not running).
     *
     * <p>This is purely informational – Quartz has already decided how to handle
     * the misfire based on the trigger's {@code MISFIRE_INSTR} setting.  Use this
     * callback for alerting and monitoring.
     */
    @Override
    public void triggerMisfired(Trigger trigger) {
        log.warn("[TRIGGER MISFIRED] Trigger '{}/{}' for job '{}/{}' misfired. " +
                 "Next fire time: {}. Misfire instruction: {}",
                trigger.getKey().getGroup(), trigger.getKey().getName(),
                trigger.getJobKey().getGroup(), trigger.getJobKey().getName(),
                trigger.getNextFireTime(),
                trigger.getMisfireInstruction());
    }

    @Override
    public void triggerFired(Trigger trigger, JobExecutionContext context) {
        log.debug("[TRIGGER FIRED] '{}/{}' → job '{}/{}'",
                trigger.getKey().getGroup(), trigger.getKey().getName(),
                context.getJobDetail().getKey().getGroup(),
                context.getJobDetail().getKey().getName());
    }

    @Override
    public void triggerComplete(Trigger trigger, JobExecutionContext context,
                                 Trigger.CompletedExecutionInstruction triggerInstructionCode) {
        log.debug("[TRIGGER COMPLETE] '{}/{}' with instruction={}",
                trigger.getKey().getGroup(), trigger.getKey().getName(),
                triggerInstructionCode);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Maintenance mode API – called from SchedulerController
    // ─────────────────────────────────────────────────────────────────────────

    public void enableMaintenanceMode() {
        this.maintenanceMode = true;
        log.warn("MAINTENANCE MODE ENABLED – all job executions will be vetoed");
    }

    public void disableMaintenanceMode() {
        this.maintenanceMode = false;
        log.info("MAINTENANCE MODE DISABLED – job executions resumed");
    }

    public boolean isMaintenanceMode() {
        return maintenanceMode;
    }
}
