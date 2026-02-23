package com.example.orchestrator.dto;

import java.util.Date;
import java.util.List;
import java.util.Map;

/**
 * JobStatusResponse – read model for job status queries.
 *
 * <p>Aggregates information from multiple Quartz tables
 * ({@code QRTZ_JOB_DETAILS}, {@code QRTZ_TRIGGERS}, {@code QRTZ_FIRED_TRIGGERS})
 * into a single response object suitable for the REST API.
 */
public class JobStatusResponse {

    private String jobName;
    private String jobGroup;
    private String jobClass;
    private String description;
    private boolean durable;
    private boolean nonconcurrent;
    private boolean requestsRecovery;

    /** Current trigger state: WAITING, PAUSED, BLOCKED, ERROR, NONE, etc. */
    private String triggerState;

    private String triggerName;
    private String triggerGroup;
    private String triggerType;
    private String cronExpression;

    private Date   nextFireTime;
    private Date   previousFireTime;
    private Date   startTime;

    /** Snapshot of the job's persisted JobDataMap. */
    private Map<String, Object> jobDataMap;

    /** Whether this job is currently executing on any cluster node. */
    private boolean currentlyExecuting;

    /** List of audit records if history was requested. */
    private List<Map<String, Object>> executionHistory;

    // ── Constructors ───────────────────────────────────────────────────────────

    public JobStatusResponse() {}

    // ── Getters and Setters ────────────────────────────────────────────────────

    public String getJobName() { return jobName; }
    public void setJobName(String jobName) { this.jobName = jobName; }

    public String getJobGroup() { return jobGroup; }
    public void setJobGroup(String jobGroup) { this.jobGroup = jobGroup; }

    public String getJobClass() { return jobClass; }
    public void setJobClass(String jobClass) { this.jobClass = jobClass; }

    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }

    public boolean isDurable() { return durable; }
    public void setDurable(boolean durable) { this.durable = durable; }

    public boolean isNonconcurrent() { return nonconcurrent; }
    public void setNonconcurrent(boolean nonconcurrent) { this.nonconcurrent = nonconcurrent; }

    public boolean isRequestsRecovery() { return requestsRecovery; }
    public void setRequestsRecovery(boolean requestsRecovery) { this.requestsRecovery = requestsRecovery; }

    public String getTriggerState() { return triggerState; }
    public void setTriggerState(String triggerState) { this.triggerState = triggerState; }

    public String getTriggerName() { return triggerName; }
    public void setTriggerName(String triggerName) { this.triggerName = triggerName; }

    public String getTriggerGroup() { return triggerGroup; }
    public void setTriggerGroup(String triggerGroup) { this.triggerGroup = triggerGroup; }

    public String getTriggerType() { return triggerType; }
    public void setTriggerType(String triggerType) { this.triggerType = triggerType; }

    public String getCronExpression() { return cronExpression; }
    public void setCronExpression(String cronExpression) { this.cronExpression = cronExpression; }

    public Date getNextFireTime() { return nextFireTime; }
    public void setNextFireTime(Date nextFireTime) { this.nextFireTime = nextFireTime; }

    public Date getPreviousFireTime() { return previousFireTime; }
    public void setPreviousFireTime(Date previousFireTime) { this.previousFireTime = previousFireTime; }

    public Date getStartTime() { return startTime; }
    public void setStartTime(Date startTime) { this.startTime = startTime; }

    public Map<String, Object> getJobDataMap() { return jobDataMap; }
    public void setJobDataMap(Map<String, Object> jobDataMap) { this.jobDataMap = jobDataMap; }

    public boolean isCurrentlyExecuting() { return currentlyExecuting; }
    public void setCurrentlyExecuting(boolean currentlyExecuting) { this.currentlyExecuting = currentlyExecuting; }

    public List<Map<String, Object>> getExecutionHistory() { return executionHistory; }
    public void setExecutionHistory(List<Map<String, Object>> executionHistory) { this.executionHistory = executionHistory; }
}
