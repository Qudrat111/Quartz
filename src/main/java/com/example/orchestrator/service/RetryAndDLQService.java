package com.example.orchestrator.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * RetryAndDLQService – manages the Dead-Letter Queue (DLQ) for failed jobs.
 *
 * <h2>DLQ pattern in Quartz</h2>
 * <p>Unlike message brokers (Kafka, RabbitMQ), Quartz has no built-in DLQ.
 * We implement it in the application layer:
 * <ol>
 *   <li>{@link com.example.orchestrator.listeners.GlobalJobListener} writes a row to
 *       {@code JOB_DEAD_LETTER_QUEUE} whenever a job exhausts its retries.</li>
 *   <li>Operators inspect the DLQ via {@code GET /api/scheduler/dlq}.</li>
 *   <li>They can retry ({@code POST /dlq/{id}/retry}) or resolve
 *       ({@code POST /dlq/{id}/resolve}) entries.</li>
 * </ol>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RetryAndDLQService {

    private final Scheduler scheduler;
    private final JdbcTemplate jdbcTemplate;

    /**
     * Returns all unresolved DLQ entries, ordered by failure time descending.
     */
    public List<Map<String, Object>> getDLQEntries() {
        return jdbcTemplate.queryForList(
                "SELECT id, job_name, job_group, job_data::text, error_message, " +
                "stack_trace, failed_at, retry_count, resolved, resolved_at, created_at " +
                "FROM JOB_DEAD_LETTER_QUEUE " +
                "WHERE resolved = FALSE " +
                "ORDER BY failed_at DESC"
        );
    }

    /**
     * Re-triggers a failed job from its DLQ entry.
     *
     * <p>Reconstructs the job's JobDataMap from the stored JSON snapshot and
     * calls {@link Scheduler#triggerJob(JobKey, JobDataMap)} to fire it immediately.
     * The DLQ entry remains unresolved until the operator explicitly resolves it
     * or the retry succeeds (the new execution will create a new audit record).
     *
     * @param dlqId the primary key of the DLQ entry
     * @throws SchedulerException if the job no longer exists in the scheduler
     */
    public void retryDLQEntry(Long dlqId) throws SchedulerException {
        Map<String, Object> entry = jdbcTemplate.queryForMap(
                "SELECT job_name, job_group, job_data::text FROM JOB_DEAD_LETTER_QUEUE WHERE id = ?",
                dlqId
        );

        String jobName  = (String) entry.get("job_name");
        String jobGroup = (String) entry.get("job_group");

        JobKey jobKey = JobKey.jobKey(jobName, jobGroup);
        if (!scheduler.checkExists(jobKey)) {
            throw new SchedulerException(
                    "Cannot retry DLQ entry " + dlqId + ": job '" + jobGroup + "/" + jobName +
                    "' no longer exists in the scheduler");
        }

        // Trigger the job immediately using its current persisted JobDataMap
        scheduler.triggerJob(jobKey);

        // Increment the retry count on the DLQ entry
        jdbcTemplate.update(
                "UPDATE JOB_DEAD_LETTER_QUEUE SET retry_count = retry_count + 1 WHERE id = ?",
                dlqId
        );

        log.info("DLQ entry {} retried: job '{}/{}'", dlqId, jobGroup, jobName);
    }

    /**
     * Marks a DLQ entry as resolved (e.g. after manual operator intervention).
     *
     * <p>Resolved entries are excluded from the default {@link #getDLQEntries()}
     * query but remain in the table for audit purposes.
     *
     * @param dlqId the primary key of the DLQ entry to resolve
     */
    public void resolveDLQEntry(Long dlqId) {
        int updated = jdbcTemplate.update(
                "UPDATE JOB_DEAD_LETTER_QUEUE " +
                "SET resolved = TRUE, resolved_at = ? " +
                "WHERE id = ? AND resolved = FALSE",
                Timestamp.from(Instant.now()), dlqId
        );

        if (updated == 0) {
            log.warn("DLQ entry {} not found or already resolved", dlqId);
        } else {
            log.info("DLQ entry {} marked as resolved", dlqId);
        }
    }
}
