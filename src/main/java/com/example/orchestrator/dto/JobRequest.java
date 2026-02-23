package com.example.orchestrator.dto;

import java.util.Map;

/**
 * JobRequest – DTO for scheduling a new job via the REST API.
 *
 * <p>Contains everything needed to create a {@link org.quartz.JobDetail} +
 * {@link org.quartz.Trigger} pair at runtime.  Either {@code cronExpression}
 * or {@code intervalInSeconds} must be provided (but not both).
 */
public class JobRequest {

    /** Unique job name within the group. */
    private String jobName;

    /** Logical group for the job (e.g. "reporting", "integration"). */
    private String jobGroup;

    /** Fully-qualified class name implementing {@link org.quartz.Job}. */
    private String jobClass;

    /** Human-readable description stored in {@code QRTZ_JOB_DETAILS}. */
    private String description;

    /**
     * Cron expression for a {@link org.quartz.CronTrigger}.
     * Mutually exclusive with {@code intervalInSeconds}.
     * Example: {@code "0 0 8 ? * MON-FRI"} (8 AM weekdays).
     */
    private String cronExpression;

    /**
     * Fixed interval in seconds for a {@link org.quartz.SimpleTrigger}.
     * Mutually exclusive with {@code cronExpression}.
     */
    private Integer intervalInSeconds;

    /**
     * Number of times the trigger should repeat.
     * {@code -1} = repeat forever (only valid with SimpleTrigger).
     */
    private Integer repeatCount;

    /**
     * Initial key-value pairs stored in the job's {@link org.quartz.JobDataMap}.
     * Values must be serialisable (String preferred for DB storage).
     */
    private Map<String, String> jobData;

    // ── Constructors ───────────────────────────────────────────────────────────

    public JobRequest() {}

    public JobRequest(String jobName, String jobGroup, String jobClass,
                      String description, String cronExpression,
                      Integer intervalInSeconds, Integer repeatCount,
                      Map<String, String> jobData) {
        this.jobName = jobName;
        this.jobGroup = jobGroup;
        this.jobClass = jobClass;
        this.description = description;
        this.cronExpression = cronExpression;
        this.intervalInSeconds = intervalInSeconds;
        this.repeatCount = repeatCount;
        this.jobData = jobData;
    }

    // ── Getters and Setters ────────────────────────────────────────────────────

    public String getJobName() { return jobName; }
    public void setJobName(String jobName) { this.jobName = jobName; }

    public String getJobGroup() { return jobGroup; }
    public void setJobGroup(String jobGroup) { this.jobGroup = jobGroup; }

    public String getJobClass() { return jobClass; }
    public void setJobClass(String jobClass) { this.jobClass = jobClass; }

    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }

    public String getCronExpression() { return cronExpression; }
    public void setCronExpression(String cronExpression) { this.cronExpression = cronExpression; }

    public Integer getIntervalInSeconds() { return intervalInSeconds; }
    public void setIntervalInSeconds(Integer intervalInSeconds) { this.intervalInSeconds = intervalInSeconds; }

    public Integer getRepeatCount() { return repeatCount; }
    public void setRepeatCount(Integer repeatCount) { this.repeatCount = repeatCount; }

    public Map<String, String> getJobData() { return jobData; }
    public void setJobData(Map<String, String> jobData) { this.jobData = jobData; }
}
