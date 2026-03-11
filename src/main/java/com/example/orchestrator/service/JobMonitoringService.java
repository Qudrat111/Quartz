package com.example.orchestrator.service;

import com.example.orchestrator.dto.JobStatusResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.quartz.CronTrigger;
import org.quartz.JobDetail;
import org.quartz.JobExecutionContext;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.SchedulerMetaData;
import org.quartz.Trigger;
import org.quartz.impl.matchers.GroupMatcher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * JobMonitoringService – read-only queries for job state and execution history.
 *
 * <p>Queries the live Quartz scheduler state (in-memory + DB) and the
 * {@code JOB_EXECUTION_AUDIT} table for historical data.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class JobMonitoringService {

    private final Scheduler scheduler;
    private final JdbcTemplate jdbcTemplate;

    /**
     * Returns a snapshot of every job registered in the scheduler, with its
     * associated trigger state and next fire time.
     *
     * <p>Implementation note: iterates over all job groups and jobs within each
     * group.  For each job we find its first trigger (a job may have many) to
     * report the representative scheduling info.
     */
    public List<JobStatusResponse> getAllJobs() throws SchedulerException {
        List<JobStatusResponse> results = new ArrayList<>();

        for (String group : scheduler.getJobGroupNames()) {
            Set<JobKey> jobKeys = scheduler.getJobKeys(GroupMatcher.groupEquals(group));

            for (JobKey jobKey : jobKeys) {
                JobDetail detail = scheduler.getJobDetail(jobKey);
                if (detail == null) continue;

                List<? extends Trigger> triggers = scheduler.getTriggersOfJob(jobKey);

                JobStatusResponse response = buildResponse(detail, triggers);
                results.add(response);
            }
        }

        return results;
    }

    /**
     * Returns all jobs that are currently executing on any node in the cluster.
     *
     * <p>Uses {@link Scheduler#getCurrentlyExecutingJobs()} which queries
     * {@code QRTZ_FIRED_TRIGGERS} for entries in the EXECUTING state.
     * In a cluster, this returns only jobs executing on THIS node; use the
     * audit table for cluster-wide "currently running" queries.
     */
    public List<JobStatusResponse> getRunningJobs() throws SchedulerException {
        List<JobExecutionContext> executing = scheduler.getCurrentlyExecutingJobs();
        List<JobStatusResponse> results = new ArrayList<>();

        for (JobExecutionContext ctx : executing) {
            JobDetail detail = ctx.getJobDetail();
            List<Trigger> triggers = List.of(ctx.getTrigger());
            JobStatusResponse response = buildResponse(detail, triggers);
            response.setCurrentlyExecuting(true);
            results.add(response);
        }

        return results;
    }

    /**
     * Retrieves execution history for a specific job from the audit table.
     *
     * <p>Returns the 50 most recent executions, ordered by fire time descending.
     */
    public List<Map<String, Object>> getJobHistory(String jobName, String group) {
        return jdbcTemplate.queryForList(
                "SELECT id, job_name, job_group, instance_id, fire_time, run_time_ms, " +
                "status, error_message, retry_count, created_at " +
                "FROM JOB_EXECUTION_AUDIT " +
                "WHERE job_name = ? AND job_group = ? " +
                "ORDER BY fire_time DESC LIMIT 50",
                jobName, group
        );
    }

    /**
     * Returns scheduler metadata: version, cluster info, node instance ID, uptime,
     * thread pool info, and job/trigger counts.
     *
     * <p>{@link SchedulerMetaData} is Quartz's built-in summary of the scheduler's
     * current configuration and runtime state.
     */
    public Map<String, Object> getSchedulerMetadata() throws SchedulerException {
        SchedulerMetaData meta = scheduler.getMetaData();
        Map<String, Object> result = new HashMap<>();

        result.put("schedulerName",         meta.getSchedulerName());
        result.put("schedulerInstanceId",   meta.getSchedulerInstanceId());
        result.put("schedulerClass",        meta.getSchedulerClass().getName());
        result.put("runningSince",          meta.getRunningSince());
        result.put("numberOfJobsExecuted",  meta.getNumberOfJobsExecuted());
        result.put("inStandbyMode",         meta.isInStandbyMode());
        result.put("shutdown",              meta.isShutdown());
        result.put("jobStoreClass",         meta.getJobStoreClass().getName());
        result.put("jobStoreClustered",     meta.isJobStoreClustered());
        result.put("jobStoreSupportsPersistence", meta.isJobStoreSupportsPersistence());
        result.put("threadPoolClass",       meta.getThreadPoolClass().getName());
        result.put("threadPoolSize",        meta.getThreadPoolSize());
        result.put("quartzVersion",         meta.getVersion());

        return result;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Private helpers
    // ─────────────────────────────────────────────────────────────────────────

    private JobStatusResponse buildResponse(JobDetail detail, List<? extends Trigger> triggers)
            throws SchedulerException {
        JobStatusResponse response = new JobStatusResponse();
        JobKey key = detail.getKey();

        response.setJobName(key.getName());
        response.setJobGroup(key.getGroup());
        response.setJobClass(detail.getJobClass().getName());
        response.setDescription(detail.getDescription());
        response.setDurable(detail.isDurable());
        response.setNonconcurrent(detail.isConcurrentExectionDisallowed());
        response.setRequestsRecovery(detail.requestsRecovery());
        response.setJobDataMap(new HashMap<>(detail.getJobDataMap()));

        if (!triggers.isEmpty()) {
            Trigger t = triggers.get(0);
            response.setTriggerName(t.getKey().getName());
            response.setTriggerGroup(t.getKey().getGroup());
            response.setNextFireTime(t.getNextFireTime());
            response.setPreviousFireTime(t.getPreviousFireTime());
            response.setStartTime(t.getStartTime());
            response.setTriggerType(t instanceof CronTrigger ? "CRON" : "SIMPLE");

            if (t instanceof CronTrigger cronTrigger) {
                response.setCronExpression(cronTrigger.getCronExpression());
            }

            Trigger.TriggerState state = scheduler.getTriggerState(t.getKey());
            response.setTriggerState(state.name());
        } else {
            response.setTriggerState("NONE");
        }

        return response;
    }
}
