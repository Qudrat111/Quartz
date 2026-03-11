package com.example.orchestrator.listeners;

import lombok.extern.slf4j.Slf4j;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.SchedulerException;
import org.quartz.SchedulerListener;
import org.quartz.Trigger;
import org.quartz.TriggerKey;
import org.springframework.stereotype.Component;

/**
 * SchedulerLifecycleListener – logs all scheduler-level lifecycle events.
 *
 * <h2>Purpose</h2>
 * <p>{@link SchedulerListener} provides callbacks for events that affect the
 * scheduler as a whole, rather than individual jobs or triggers:
 * <ul>
 *   <li>Jobs being added, deleted, or updated in the store</li>
 *   <li>Triggers being scheduled, unscheduled, paused, or resumed</li>
 *   <li>Scheduler starting, going to standby, or shutting down</li>
 *   <li>Scheduler errors (e.g. DB connectivity issues)</li>
 * </ul>
 *
 * <p>This listener is invaluable for:
 * <ul>
 *   <li>Operational audit trails (who scheduled/deleted what and when)</li>
 *   <li>Alerting on scheduler errors or unexpected state changes</li>
 *   <li>Debugging cluster coordination issues</li>
 * </ul>
 */
@Slf4j
@Component
public class SchedulerLifecycleListener implements SchedulerListener {

    @Override
    public void jobScheduled(Trigger trigger) {
        log.info("[SCHEDULER] Job scheduled: job='{}/{}', trigger='{}/{}', nextFire={}",
                trigger.getJobKey().getGroup(), trigger.getJobKey().getName(),
                trigger.getKey().getGroup(), trigger.getKey().getName(),
                trigger.getNextFireTime());
    }

    @Override
    public void jobUnscheduled(TriggerKey triggerKey) {
        log.info("[SCHEDULER] Trigger unscheduled: '{}/{}'",
                triggerKey.getGroup(), triggerKey.getName());
    }

    @Override
    public void triggerFinalized(Trigger trigger) {
        // Called when a trigger reaches its final fire time and is removed.
        // E.g. a SimpleTrigger with a fixed repeat count fires its last time.
        log.info("[SCHEDULER] Trigger finalized (no more firings): '{}/{}'",
                trigger.getKey().getGroup(), trigger.getKey().getName());
    }

    @Override
    public void triggerPaused(TriggerKey triggerKey) {
        log.info("[SCHEDULER] Trigger paused: '{}/{}'",
                triggerKey.getGroup(), triggerKey.getName());
    }

    @Override
    public void triggersPaused(String triggerGroup) {
        log.info("[SCHEDULER] All triggers in group '{}' paused", triggerGroup);
    }

    @Override
    public void triggerResumed(TriggerKey triggerKey) {
        log.info("[SCHEDULER] Trigger resumed: '{}/{}'",
                triggerKey.getGroup(), triggerKey.getName());
    }

    @Override
    public void triggersResumed(String triggerGroup) {
        log.info("[SCHEDULER] All triggers in group '{}' resumed", triggerGroup);
    }

    @Override
    public void jobAdded(JobDetail jobDetail) {
        JobKey key = jobDetail.getKey();
        log.info("[SCHEDULER] Job added to store: '{}/{}', durable={}, nonconcurrent={}, requestsRecovery={}",
                key.getGroup(), key.getName(),
                jobDetail.isDurable(),
                jobDetail.isConcurrentExectionDisallowed(),
                jobDetail.requestsRecovery());
    }

    @Override
    public void jobDeleted(JobKey jobKey) {
        log.info("[SCHEDULER] Job deleted from store: '{}/{}'",
                jobKey.getGroup(), jobKey.getName());
    }

    @Override
    public void jobPaused(JobKey jobKey) {
        log.info("[SCHEDULER] Job paused: '{}/{}'",
                jobKey.getGroup(), jobKey.getName());
    }

    @Override
    public void jobsPaused(String jobGroup) {
        log.info("[SCHEDULER] All jobs in group '{}' paused", jobGroup);
    }

    @Override
    public void jobResumed(JobKey jobKey) {
        log.info("[SCHEDULER] Job resumed: '{}/{}'",
                jobKey.getGroup(), jobKey.getName());
    }

    @Override
    public void jobsResumed(String jobGroup) {
        log.info("[SCHEDULER] All jobs in group '{}' resumed", jobGroup);
    }

    /**
     * Called when the scheduler encounters an error – e.g. a database connectivity
     * problem, a failed trigger acquisition, or a serialisation error.
     *
     * <p>This is a critical callback for production: it should trigger an alert
     * (PagerDuty, Slack, etc.) because scheduler errors can cause jobs to stop
     * firing silently.
     */
    @Override
    public void schedulerError(String msg, SchedulerException cause) {
        log.error("[SCHEDULER ERROR] {} – cause: {}", msg, cause.getMessage(), cause);
    }

    @Override
    public void schedulerInStandbyMode() {
        log.info("[SCHEDULER] Entered standby mode – triggers will NOT fire until resumed");
    }

    @Override
    public void schedulerStarted() {
        log.info("[SCHEDULER] Scheduler started and is now executing triggers");
    }

    @Override
    public void schedulerStarting() {
        log.info("[SCHEDULER] Scheduler is starting...");
    }

    @Override
    public void schedulerShutdown() {
        log.info("[SCHEDULER] Scheduler has shut down");
    }

    @Override
    public void schedulerShuttingdown() {
        log.info("[SCHEDULER] Scheduler shutdown in progress...");
    }

    @Override
    public void schedulingDataCleared() {
        log.warn("[SCHEDULER] All scheduling data has been cleared from the store");
    }
}
