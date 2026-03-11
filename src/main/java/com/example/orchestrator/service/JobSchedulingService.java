package com.example.orchestrator.service;

import com.example.orchestrator.dto.JobRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.quartz.CronScheduleBuilder;
import org.quartz.JobBuilder;
import org.quartz.JobDataMap;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.SimpleScheduleBuilder;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;
import org.quartz.TriggerKey;
import org.springframework.stereotype.Service;

import java.util.Map;

/**
 * JobSchedulingService – write-side service for managing jobs and triggers.
 *
 * <p>Wraps the Quartz {@link Scheduler} API with a domain-oriented interface.
 * All mutating operations (schedule, pause, delete, etc.) go through this service.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class JobSchedulingService {

    private final Scheduler scheduler;

    /**
     * Schedule a new job from a REST request.
     *
     * <p>Supports either a cron expression (→ CronTrigger) or a fixed interval
     * in seconds (→ SimpleTrigger).  The job class must be on the classpath and
     * implement {@link org.quartz.Job}.
     *
     * @param request DTO with job name, class, trigger config, and initial data
     * @throws SchedulerException if the class is not found or scheduling fails
     */
    @SuppressWarnings("unchecked")
    public void scheduleJob(JobRequest request) throws SchedulerException {
        try {
            Class<? extends org.quartz.Job> jobClass =
                    (Class<? extends org.quartz.Job>) Class.forName(request.getJobClass());

            JobDetail jobDetail = JobBuilder.newJob(jobClass)
                    .withIdentity(request.getJobName(), request.getJobGroup())
                    .withDescription(request.getDescription())
                    .storeDurably(true)
                    .usingJobData(buildJobDataMap(request.getJobData()))
                    .build();

            Trigger trigger = buildTrigger(request, jobDetail);
            scheduler.scheduleJob(jobDetail, trigger);

            log.info("Scheduled job '{}/{}' via API", request.getJobGroup(), request.getJobName());
        } catch (ClassNotFoundException e) {
            throw new SchedulerException("Job class not found: " + request.getJobClass(), e);
        }
    }

    /**
     * Reschedule an existing job with a new cron expression.
     *
     * <p>Quartz Concept: {@code rescheduleJob()} replaces a trigger in-place.
     * The job's persisted JobDataMap and execution history are preserved.
     * Only the firing schedule changes.
     */
    public void rescheduleJob(String jobName, String group, String newCronExpression)
            throws SchedulerException {
        TriggerKey triggerKey = TriggerKey.triggerKey(jobName + "Trigger", group);
        Trigger newTrigger = TriggerBuilder.newTrigger()
                .withIdentity(triggerKey)
                .forJob(JobKey.jobKey(jobName, group))
                .withSchedule(CronScheduleBuilder.cronSchedule(newCronExpression))
                .build();
        scheduler.rescheduleJob(triggerKey, newTrigger);
        log.info("Rescheduled job '{}/{}' with cron '{}'", group, jobName, newCronExpression);
    }

    /**
     * Pause a job – its triggers remain in the store with state PAUSED.
     * No executions occur until {@link #resumeJob(String, String)} is called.
     */
    public void pauseJob(String jobName, String group) throws SchedulerException {
        scheduler.pauseJob(JobKey.jobKey(jobName, group));
        log.info("Paused job '{}/{}'", group, jobName);
    }

    /**
     * Resume a previously paused job.
     * Any misfires that occurred while paused are handled according to the
     * trigger's misfire instruction.
     */
    public void resumeJob(String jobName, String group) throws SchedulerException {
        scheduler.resumeJob(JobKey.jobKey(jobName, group));
        log.info("Resumed job '{}/{}'", group, jobName);
    }

    /**
     * Delete a job and all its triggers from the store.
     * The job will no longer appear in any monitoring queries.
     */
    public void deleteJob(String jobName, String group) throws SchedulerException {
        scheduler.deleteJob(JobKey.jobKey(jobName, group));
        log.info("Deleted job '{}/{}'", group, jobName);
    }

    /**
     * Trigger a job immediately, outside its normal schedule.
     *
     * <p>This creates a transient "ad-hoc" trigger that fires once and is removed.
     * The provided data is merged with the job's persisted JobDataMap for this
     * execution only ({@code getMergedJobDataMap()}).
     *
     * <p>Useful for:
     * <ul>
     *   <li>Manual re-runs by operators</li>
     *   <li>Event-driven on-demand jobs (e.g. emailJob)</li>
     *   <li>Testing without waiting for the scheduled time</li>
     * </ul>
     */
    public void triggerJobNow(String jobName, String group, Map<String, String> data)
            throws SchedulerException {
        JobDataMap jobDataMap = buildJobDataMap(data);
        scheduler.triggerJob(JobKey.jobKey(jobName, group), jobDataMap);
        log.info("Triggered job '{}/{}' immediately via API", group, jobName);
    }

    /**
     * Interrupt a currently executing job.
     *
     * <p>Only works for jobs implementing {@link org.quartz.InterruptableJob}.
     * Quartz routes the interrupt signal to the job's {@code interrupt()} method
     * without forcibly killing the thread.
     */
    public void interruptJob(String jobName, String group) throws SchedulerException {
        scheduler.interrupt(JobKey.jobKey(jobName, group));
        log.info("Interrupt signal sent to job '{}/{}'", group, jobName);
    }

    /** Pause all triggers in the scheduler (all groups). */
    public void pauseAll() throws SchedulerException {
        scheduler.pauseAll();
        log.info("All triggers paused");
    }

    /** Resume all previously paused triggers. */
    public void resumeAll() throws SchedulerException {
        scheduler.resumeAll();
        log.info("All triggers resumed");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Private helpers
    // ─────────────────────────────────────────────────────────────────────────

    private Trigger buildTrigger(JobRequest request, JobDetail jobDetail) {
        TriggerBuilder<Trigger> builder = TriggerBuilder.newTrigger()
                .withIdentity(request.getJobName() + "Trigger", request.getJobGroup())
                .forJob(jobDetail);

        if (request.getCronExpression() != null) {
            builder.withSchedule(CronScheduleBuilder.cronSchedule(request.getCronExpression()));
        } else if (request.getIntervalInSeconds() != null) {
            SimpleScheduleBuilder schedule = SimpleScheduleBuilder.simpleSchedule()
                    .withIntervalInSeconds(request.getIntervalInSeconds());
            if (request.getRepeatCount() != null && request.getRepeatCount() == -1) {
                schedule.repeatForever();
            } else if (request.getRepeatCount() != null) {
                schedule.withRepeatCount(request.getRepeatCount());
            }
            builder.withSchedule(schedule);
        }

        return builder.build();
    }

    private JobDataMap buildJobDataMap(Map<String, String> data) {
        JobDataMap map = new JobDataMap();
        if (data != null) {
            map.putAll(data);
        }
        return map;
    }
}
