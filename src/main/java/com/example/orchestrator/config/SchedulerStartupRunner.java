package com.example.orchestrator.config;

import com.example.orchestrator.jobs.ChainedStepOneJob;
import com.example.orchestrator.jobs.ChainedStepTwoJob;
import com.example.orchestrator.jobs.CleanupJob;
import com.example.orchestrator.jobs.DataSyncJob;
import com.example.orchestrator.jobs.EmailNotificationJob;
import com.example.orchestrator.jobs.ReportGenerationJob;
import org.quartz.impl.calendar.HolidayCalendar;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.quartz.CronScheduleBuilder;
import org.quartz.JobBuilder;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.SimpleScheduleBuilder;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;
import org.quartz.TriggerKey;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.TimeZone;

/**
 * SchedulerStartupRunner – registers all application jobs and their triggers
 * on application startup via the {@link CommandLineRunner} hook.
 *
 * <h2>Why CommandLineRunner and not @PostConstruct?</h2>
 * <p>{@link CommandLineRunner} runs <em>after</em> the full Spring context is
 * refreshed, including the {@link Scheduler}.  Using {@code @PostConstruct}
 * could run before the scheduler is fully initialised.
 *
 * <h2>Pattern: scheduleIfNotExists</h2>
 * <p>Every job registration goes through the private helper
 * {@link #scheduleIfNotExists(Scheduler, JobDetail, Trigger)}.  This prevents
 * duplicate trigger registration across restarts; existing persisted triggers
 * in the DB are left untouched.
 *
 * <h2>Quartz concepts demonstrated per job</h2>
 * <ul>
 *   <li><b>Report Job</b> – CronTrigger, misfire policy FireAndProceed,
 *       requestRecovery, storeDurably, JobDataMap initialisation</li>
 *   <li><b>DataSync Job</b> – SimpleTrigger with repeat forever, misfire
 *       policy NextWithRemainingCount</li>
 *   <li><b>Cleanup Job</b> – CronTrigger + Calendar exclusion</li>
 *   <li><b>Email Job</b> – Durable, no trigger (on-demand / command pattern)</li>
 *   <li><b>Chained Jobs</b> – Step1 fires Step2 programmatically (job chaining)</li>
 * </ul>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SchedulerStartupRunner implements CommandLineRunner {

    private final Scheduler scheduler;
    private final HolidayCalendar businessHolidayCalendar;

    @Override
    public void run(String... args) throws Exception {
        log.info("Registering scheduled jobs...");

        registerCalendars();
        registerReportJob();
        registerDataSyncJob();
        registerCleanupJob();
        registerEmailJob();
        registerChainedJobs();

        log.info("All jobs registered successfully.");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Calendar registration
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Registers the business holiday calendar with the scheduler so that
     * triggers can reference it by name.  Quartz persists the calendar as a
     * serialised object in QRTZ_CALENDARS.
     *
     * <p>The second parameter {@code replace=true} updates the calendar in the
     * DB if it already exists (e.g. after adding a new holiday to the code).
     * The third parameter {@code updateTriggers=true} recalculates NEXT_FIRE_TIME
     * for all triggers that reference this calendar.
     */
    private void registerCalendars() throws SchedulerException {
        scheduler.addCalendar("businessHolidays", businessHolidayCalendar, true, true);
        log.info("Registered businessHolidays calendar");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Job registrations
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Report Generation Job
     *
     * <p><b>Quartz concepts demonstrated:</b>
     * <ul>
     *   <li>{@link org.quartz.CronTrigger} – fire at 08:00 Mon–Fri.</li>
     *   <li>{@code withMisfireHandlingInstructionFireAndProceed()} – if the scheduler
     *       was down during the scheduled time, fire once immediately on recovery
     *       then return to normal schedule.  Use this for "we need to run at least
     *       once per scheduled cycle" semantics.</li>
     *   <li>{@code requestRecovery(true)} – if this node dies while the job is
     *       executing, another node will re-fire it on recovery.</li>
     *   <li>{@code storeDurably(true)} – keep the job even if all triggers are removed.</li>
     *   <li>JobDataMap – passes {@code reportType} and {@code format} to the job.</li>
     * </ul>
     */
    private void registerReportJob() throws SchedulerException {
        JobDetail job = JobBuilder.newJob(ReportGenerationJob.class)
                .withIdentity("reportJob", "reporting")
                .withDescription("Generates daily business reports")
                // requestRecovery: re-execute on cluster failover
                .requestRecovery(true)
                // storeDurably: persist job even with no associated trigger
                .storeDurably(true)
                .usingJobData("reportType", "DAILY_SUMMARY")
                .usingJobData("format", "PDF")
                .usingJobData("runCount", 0L)
                .build();

        Trigger trigger = TriggerBuilder.newTrigger()
                .withIdentity("reportTrigger", "reporting")
                .forJob(job)
                .withDescription("Fires weekdays at 08:00")
                .withSchedule(CronScheduleBuilder
                        .cronSchedule("0 0 8 ? * MON-FRI")
                        .inTimeZone(TimeZone.getTimeZone("America/New_York"))
                        // FireAndProceed: fire once for a misfired trigger, then
                        // continue the normal cron schedule
                        .withMisfireHandlingInstructionFireAndProceed())
                .build();

        scheduleIfNotExists(scheduler, job, trigger);
    }

    /**
     * Data Sync Job
     *
     * <p><b>Quartz concepts demonstrated:</b>
     * <ul>
     *   <li>{@link org.quartz.SimpleTrigger} – repeat every 5 minutes indefinitely.</li>
     *   <li>{@code withMisfireHandlingInstructionNextWithRemainingCount()} – skip the
     *       misfired executions and count only the remaining repeats.  Ideal for
     *       "keep running periodically, but don't pile up missed runs" semantics.</li>
     *   <li>Retry state in JobDataMap – the job increments {@code currentRetry}
     *       and compares it to {@code maxRetries}.</li>
     * </ul>
     */
    private void registerDataSyncJob() throws SchedulerException {
        JobDetail job = JobBuilder.newJob(DataSyncJob.class)
                .withIdentity("dataSyncJob", "integration")
                .withDescription("Syncs data from external API")
                .requestRecovery(true)
                .storeDurably(true)
                .usingJobData("apiEndpoint", "https://api.example.com/sync")
                .usingJobData("maxRetries", 3)
                .usingJobData("currentRetry", 0)
                .build();

        Trigger trigger = TriggerBuilder.newTrigger()
                .withIdentity("dataSyncTrigger", "integration")
                .forJob(job)
                .withDescription("Fires every 5 minutes, repeat forever")
                .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                        .withIntervalInMinutes(5)
                        .repeatForever()
                        // NextWithRemainingCount: skip missed executions, decrement
                        // remaining count, continue normal interval
                        .withMisfireHandlingInstructionNextWithRemainingCount())
                .build();

        scheduleIfNotExists(scheduler, job, trigger);
    }

    /**
     * Cleanup Job
     *
     * <p><b>Quartz concepts demonstrated:</b>
     * <ul>
     *   <li>{@link org.quartz.CronTrigger} – run at 02:00 every night.</li>
     *   <li>{@code modifiedByCalendar("businessHolidays")} – the trigger will
     *       automatically skip execution on excluded dates.  The calendar acts as
     *       a blackout layer on top of the cron schedule.  Note: the calendar is
     *       associated with the <em>trigger</em>, not the job; a single job can
     *       have multiple triggers with different calendars.</li>
     * </ul>
     */
    private void registerCleanupJob() throws SchedulerException {
        JobDetail job = JobBuilder.newJob(CleanupJob.class)
                .withIdentity("cleanupJob", "maintenance")
                .withDescription("Purges old data based on retention policy")
                .storeDurably(true)
                .usingJobData("retentionDays", 90)
                .build();

        Trigger trigger = TriggerBuilder.newTrigger()
                .withIdentity("cleanupTrigger", "maintenance")
                .forJob(job)
                .withDescription("Fires at 02:00 daily, skipping holidays")
                .withSchedule(CronScheduleBuilder
                        .dailyAtHourAndMinute(2, 0)
                        .withMisfireHandlingInstructionDoNothing())
                // Associate the holiday calendar – Quartz skips the trigger on
                // excluded dates and advances to the next valid fire time
                .modifiedByCalendar("businessHolidays")
                .build();

        scheduleIfNotExists(scheduler, job, trigger);
    }

    /**
     * Email Notification Job – durable, on-demand only.
     *
     * <p><b>Quartz concepts demonstrated:</b>
     * <ul>
     *   <li>{@code storeDurably(true)} with NO trigger – the job lives in the DB
     *       but is never fired automatically.  It can only be triggered via
     *       {@link Scheduler#triggerJob(JobKey)} from application code or the REST API.</li>
     *   <li>This is the "command pattern": external events decide when to run the job.</li>
     * </ul>
     */
    private void registerEmailJob() throws SchedulerException {
        if (!scheduler.checkExists(JobKey.jobKey("emailJob", "notifications"))) {
            JobDetail job = JobBuilder.newJob(EmailNotificationJob.class)
                    .withIdentity("emailJob", "notifications")
                    .withDescription("Sends email notifications on-demand")
                    // Durable = persisted even without a trigger; required for on-demand jobs
                    .storeDurably(true)
                    .usingJobData("to", "admin@example.com")
                    .usingJobData("subject", "Scheduled Notification")
                    .usingJobData("body", "Default notification body")
                    .build();

            // No trigger – only add the JobDetail to the store
            scheduler.addJob(job, false);
            log.info("Registered durable emailJob (no trigger, on-demand only)");
        }
    }

    /**
     * Chained Jobs – Step1 → Step2
     *
     * <p><b>Three approaches to job chaining in Quartz:</b>
     * <ol>
     *   <li><b>Programmatic trigger (used here)</b>: Step1 calls
     *       {@code scheduler.triggerJob(step2Key, data)} at the end of its
     *       {@code execute()} method.  Simple but creates coupling between jobs.</li>
     *   <li><b>JobListener</b>: In {@code jobWasExecuted()}, check if the finished
     *       job is Step1 and then trigger Step2.  Decoupled, but the listener
     *       must know the chain topology.</li>
     *   <li><b>External orchestrator</b>: Use a higher-level workflow engine
     *       (e.g. Spring Batch, Temporal) for complex multi-step DAGs.</li>
     * </ol>
     *
     * <p>Step2 is stored as a durable job (no trigger); it is only fired by Step1.
     */
    private void registerChainedJobs() throws SchedulerException {
        // Step 2 – durable, triggered programmatically by Step 1
        if (!scheduler.checkExists(JobKey.jobKey("chainedStep2Job", "chained"))) {
            JobDetail step2 = JobBuilder.newJob(ChainedStepTwoJob.class)
                    .withIdentity("chainedStep2Job", "chained")
                    .withDescription("Step 2 of chained pipeline (triggered by Step 1)")
                    .storeDurably(true)
                    .build();
            scheduler.addJob(step2, false);
        }

        // Step 1 – cron trigger at 06:00; it will fire Step 2 after completing
        JobDetail step1 = JobBuilder.newJob(ChainedStepOneJob.class)
                .withIdentity("chainedStep1Job", "chained")
                .withDescription("Step 1 of chained pipeline (triggers Step 2)")
                .storeDurably(true)
                .usingJobData("nextJob", "chainedStep2Job")
                .usingJobData("nextGroup", "chained")
                .build();

        Trigger step1Trigger = TriggerBuilder.newTrigger()
                .withIdentity("chainedStep1Trigger", "chained")
                .forJob(step1)
                .withDescription("Fires daily at 06:00")
                .withSchedule(CronScheduleBuilder.dailyAtHourAndMinute(6, 0)
                        .withMisfireHandlingInstructionFireAndProceed())
                .build();

        scheduleIfNotExists(scheduler, step1, step1Trigger);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Helper
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Schedules a job+trigger pair only if that trigger does not already exist
     * in the database.  This makes startup idempotent: re-deploying the app
     * will not create duplicate triggers or reset accumulated JobDataMap state.
     *
     * <p>Quartz Concept: triggers are the primary scheduling artefact; a job can
     * have multiple triggers.  We key the existence check on the trigger, not
     * the job, because the same job could legitimately have different triggers
     * registered at different times.
     */
    private void scheduleIfNotExists(Scheduler scheduler, JobDetail job, Trigger trigger)
            throws SchedulerException {
        TriggerKey triggerKey = trigger.getKey();
        if (!scheduler.checkExists(triggerKey)) {
            scheduler.scheduleJob(job, trigger);
            log.info("Scheduled job '{}' with trigger '{}'",
                    job.getKey().getName(), triggerKey.getName());
        } else {
            log.info("Trigger '{}' already exists – skipping registration", triggerKey.getName());
        }
    }
}
