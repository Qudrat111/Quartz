package com.example.orchestrator.controller;

import com.example.orchestrator.dto.JobRequest;
import com.example.orchestrator.dto.JobStatusResponse;
import com.example.orchestrator.listeners.GlobalTriggerListener;
import com.example.orchestrator.service.JobMonitoringService;
import com.example.orchestrator.service.JobSchedulingService;
import com.example.orchestrator.service.RetryAndDLQService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.quartz.SchedulerException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * SchedulerController – REST API for managing and monitoring the Quartz scheduler.
 *
 * <p>Provides endpoints for the full job lifecycle:
 * schedule → trigger → pause → resume → delete → interrupt
 *
 * <p>Also exposes maintenance mode control, DLQ management, and monitoring endpoints.
 */
@Slf4j
@RestController
@RequestMapping("/api/scheduler")
@RequiredArgsConstructor
public class SchedulerController {

    private final JobSchedulingService schedulingService;
    private final JobMonitoringService monitoringService;
    private final RetryAndDLQService   dlqService;
    private final GlobalTriggerListener triggerListener;

    // ─────────────────────────────────────────────────────────────────────────
    // Job CRUD
    // ─────────────────────────────────────────────────────────────────────────

    /** Schedule a new job from a JSON request body. */
    @PostMapping("/jobs")
    public ResponseEntity<String> scheduleJob(@RequestBody JobRequest request) throws SchedulerException {
        schedulingService.scheduleJob(request);
        return ResponseEntity.ok("Job scheduled: " + request.getJobGroup() + "/" + request.getJobName());
    }

    /** Reschedule an existing job with a new cron expression. */
    @PutMapping("/jobs/{group}/{name}/reschedule")
    public ResponseEntity<String> rescheduleJob(
            @PathVariable String group,
            @PathVariable String name,
            @RequestParam String cronExpression) throws SchedulerException {
        schedulingService.rescheduleJob(name, group, cronExpression);
        return ResponseEntity.ok("Job rescheduled: " + group + "/" + name);
    }

    /** Trigger a job immediately (outside its normal schedule). */
    @PostMapping("/jobs/{group}/{name}/trigger")
    public ResponseEntity<String> triggerNow(
            @PathVariable String group,
            @PathVariable String name,
            @RequestBody(required = false) Map<String, String> data) throws SchedulerException {
        schedulingService.triggerJobNow(name, group, data);
        return ResponseEntity.ok("Job triggered: " + group + "/" + name);
    }

    /** Pause a job (its trigger stays in PAUSED state). */
    @PostMapping("/jobs/{group}/{name}/pause")
    public ResponseEntity<String> pauseJob(
            @PathVariable String group,
            @PathVariable String name) throws SchedulerException {
        schedulingService.pauseJob(name, group);
        return ResponseEntity.ok("Job paused: " + group + "/" + name);
    }

    /** Resume a previously paused job. */
    @PostMapping("/jobs/{group}/{name}/resume")
    public ResponseEntity<String> resumeJob(
            @PathVariable String group,
            @PathVariable String name) throws SchedulerException {
        schedulingService.resumeJob(name, group);
        return ResponseEntity.ok("Job resumed: " + group + "/" + name);
    }

    /** Delete a job and all its triggers permanently. */
    @DeleteMapping("/jobs/{group}/{name}")
    public ResponseEntity<String> deleteJob(
            @PathVariable String group,
            @PathVariable String name) throws SchedulerException {
        schedulingService.deleteJob(name, group);
        return ResponseEntity.ok("Job deleted: " + group + "/" + name);
    }

    /** Send an interrupt signal to a currently executing InterruptableJob. */
    @PostMapping("/jobs/{group}/{name}/interrupt")
    public ResponseEntity<String> interruptJob(
            @PathVariable String group,
            @PathVariable String name) throws SchedulerException {
        schedulingService.interruptJob(name, group);
        return ResponseEntity.ok("Interrupt signal sent to: " + group + "/" + name);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Monitoring
    // ─────────────────────────────────────────────────────────────────────────

    /** List all scheduled jobs with their trigger states and next fire times. */
    @GetMapping("/jobs")
    public ResponseEntity<List<JobStatusResponse>> getAllJobs() throws SchedulerException {
        return ResponseEntity.ok(monitoringService.getAllJobs());
    }

    /** List jobs that are currently executing. */
    @GetMapping("/jobs/running")
    public ResponseEntity<List<JobStatusResponse>> getRunningJobs() throws SchedulerException {
        return ResponseEntity.ok(monitoringService.getRunningJobs());
    }

    /** Get execution history for a specific job from the audit table. */
    @GetMapping("/jobs/{group}/{name}/history")
    public ResponseEntity<List<Map<String, Object>>> getJobHistory(
            @PathVariable String group,
            @PathVariable String name) {
        return ResponseEntity.ok(monitoringService.getJobHistory(name, group));
    }

    /** Get scheduler metadata: version, cluster info, uptime, thread pool. */
    @GetMapping("/scheduler/metadata")
    public ResponseEntity<Map<String, Object>> getSchedulerMetadata() throws SchedulerException {
        return ResponseEntity.ok(monitoringService.getSchedulerMetadata());
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Bulk operations
    // ─────────────────────────────────────────────────────────────────────────

    /** Pause all triggers in the scheduler. */
    @PostMapping("/scheduler/pause-all")
    public ResponseEntity<String> pauseAll() throws SchedulerException {
        schedulingService.pauseAll();
        return ResponseEntity.ok("All triggers paused");
    }

    /** Resume all paused triggers. */
    @PostMapping("/scheduler/resume-all")
    public ResponseEntity<String> resumeAll() throws SchedulerException {
        schedulingService.resumeAll();
        return ResponseEntity.ok("All triggers resumed");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Maintenance mode
    // ─────────────────────────────────────────────────────────────────────────

    /** Enable maintenance mode – all job executions will be vetoed. */
    @PostMapping("/maintenance/enable")
    public ResponseEntity<String> enableMaintenance() {
        triggerListener.enableMaintenanceMode();
        return ResponseEntity.ok("Maintenance mode enabled");
    }

    /** Disable maintenance mode – job executions resume normally. */
    @PostMapping("/maintenance/disable")
    public ResponseEntity<String> disableMaintenance() {
        triggerListener.disableMaintenanceMode();
        return ResponseEntity.ok("Maintenance mode disabled");
    }

    /** Check current maintenance mode status. */
    @GetMapping("/maintenance/status")
    public ResponseEntity<Map<String, Boolean>> maintenanceStatus() {
        return ResponseEntity.ok(Map.of("maintenanceMode", triggerListener.isMaintenanceMode()));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Dead-Letter Queue
    // ─────────────────────────────────────────────────────────────────────────

    /** List all unresolved DLQ entries. */
    @GetMapping("/dlq")
    public ResponseEntity<List<Map<String, Object>>> getDLQ() {
        return ResponseEntity.ok(dlqService.getDLQEntries());
    }

    /** Retry a failed job from the DLQ. */
    @PostMapping("/dlq/{id}/retry")
    public ResponseEntity<String> retryDLQ(@PathVariable Long id) throws SchedulerException {
        dlqService.retryDLQEntry(id);
        return ResponseEntity.ok("DLQ entry " + id + " retried");
    }

    /** Mark a DLQ entry as resolved. */
    @PostMapping("/dlq/{id}/resolve")
    public ResponseEntity<String> resolveDLQ(@PathVariable Long id) {
        dlqService.resolveDLQEntry(id);
        return ResponseEntity.ok("DLQ entry " + id + " resolved");
    }
}
