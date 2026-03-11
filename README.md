# Enterprise Task Orchestrator

A production-grade reference implementation of **Quartz Scheduler + Spring Boot 3.3**, demonstrating every major Quartz concept with detailed explanations.

---

## 🎯 Learning Objectives

After studying this project you will understand:

| Concept | Where to look |
|---|---|
| JDBC Job Store & clustering | `application.yml`, `V1__quartz_tables.sql` |
| Spring DI in Jobs (`@Autowired`) | `AutoWiringSpringBeanJobFactory` |
| `@DisallowConcurrentExecution` | `ReportGenerationJob`, `DataSyncJob` |
| `@PersistJobDataAfterExecution` | `ReportGenerationJob`, `DataSyncJob` |
| Crash recovery (`requestRecovery`) | `SchedulerStartupRunner#registerReportJob` |
| Misfire policies | All trigger registrations in `SchedulerStartupRunner` |
| Quartz Calendars (date exclusion) | `BusinessCalendarConfig`, `CleanupJob` trigger |
| Job chaining patterns | `ChainedStepOneJob`, `ChainedStepTwoJob` |
| `InterruptableJob` | `LongRunningInterruptableJob` |
| Global listeners (Observer pattern) | `GlobalJobListener`, `GlobalTriggerListener` |
| Execution veto / maintenance mode | `GlobalTriggerListener#vetoJobExecution` |
| Misfire detection | `GlobalTriggerListener#triggerMisfired` |
| Scheduler lifecycle events | `SchedulerLifecycleListener` |
| Dead-Letter Queue (DLQ) pattern | `GlobalJobListener`, `RetryAndDLQService` |
| Job retry logic | `DataSyncJob` |
| Prometheus metrics | `QuartzMetricsExporter`, `GlobalJobListener` |
| Durable / on-demand jobs | `EmailNotificationJob` |

---

## 🏗️ Project Structure

```
├── pom.xml                                    # Spring Boot 3.3, Java 17
├── docker-compose.yml                         # PostgreSQL 16
├── README.md
└── src/
    ├── main/
    │   ├── java/com/example/orchestrator/
    │   │   ├── OrchestratorApplication.java
    │   │   ├── config/
    │   │   │   ├── AutoWiringSpringBeanJobFactory.java  # @Autowired in Jobs
    │   │   │   ├── QuartzConfig.java                    # SchedulerFactoryBeanCustomizer
    │   │   │   └── SchedulerStartupRunner.java          # Job registration on startup
    │   │   ├── jobs/
    │   │   │   ├── ReportGenerationJob.java             # @DisallowConcurrent + @PersistData
    │   │   │   ├── DataSyncJob.java                     # Retry pattern + DLQ
    │   │   │   ├── EmailNotificationJob.java            # Durable on-demand job
    │   │   │   ├── CleanupJob.java                      # Calendar exclusion
    │   │   │   ├── ChainedStepOneJob.java               # Job chaining
    │   │   │   ├── ChainedStepTwoJob.java               # Receives chain data
    │   │   │   └── LongRunningInterruptableJob.java     # InterruptableJob
    │   │   ├── listeners/
    │   │   │   ├── GlobalJobListener.java               # Audit + metrics + DLQ
    │   │   │   ├── GlobalTriggerListener.java           # Veto + maintenance mode
    │   │   │   └── SchedulerLifecycleListener.java      # Scheduler events
    │   │   ├── service/
    │   │   │   ├── JobSchedulingService.java            # CRUD operations
    │   │   │   ├── JobMonitoringService.java            # Read-only monitoring
    │   │   │   └── RetryAndDLQService.java              # DLQ management
    │   │   ├── controller/
    │   │   │   └── SchedulerController.java             # REST API
    │   │   ├── dto/
    │   │   │   ├── JobRequest.java
    │   │   │   └── JobStatusResponse.java
    │   │   ├── calendar/
    │   │   │   └── BusinessCalendarConfig.java          # HolidayCalendar bean
    │   │   ├── metrics/
    │   │   │   └── QuartzMetricsExporter.java           # Micrometer gauges
    │   │   └── exception/
    │   │       └── SchedulerExceptionHandler.java       # RFC 7807 error responses
    │   └── resources/
    │       ├── application.yml                          # Full config with comments
    │       └── db/migration/
    │           └── V1__quartz_tables.sql                # Quartz + audit + DLQ tables
    └── test/
        ├── java/com/example/orchestrator/
        │   └── OrchestratorApplicationTests.java
        └── resources/
            └── application.yml                          # Test overrides (H2, in-memory Quartz)
```

---

## 🚀 Quick Start

### 1. Start PostgreSQL

```bash
docker-compose up -d
```

### 2. Run the application

```bash
./mvnw spring-boot:run
```

Flyway will automatically apply `V1__quartz_tables.sql` on startup.

### 3. Verify

```bash
# List all scheduled jobs
curl http://localhost:8080/api/scheduler/jobs | jq .

# Scheduler metadata (cluster info, uptime)
curl http://localhost:8080/api/scheduler/scheduler/metadata | jq .

# Prometheus metrics
curl http://localhost:8080/actuator/prometheus | grep quartz
```

---

## 📡 REST API Reference

### Job Management

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/scheduler/jobs` | Schedule a new job |
| `PUT` | `/api/scheduler/jobs/{group}/{name}/reschedule` | Change cron expression |
| `POST` | `/api/scheduler/jobs/{group}/{name}/trigger` | Trigger immediately |
| `POST` | `/api/scheduler/jobs/{group}/{name}/pause` | Pause job |
| `POST` | `/api/scheduler/jobs/{group}/{name}/resume` | Resume paused job |
| `DELETE` | `/api/scheduler/jobs/{group}/{name}` | Delete job |
| `POST` | `/api/scheduler/jobs/{group}/{name}/interrupt` | Interrupt running job |

### Monitoring

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/scheduler/jobs` | All jobs with trigger states |
| `GET` | `/api/scheduler/jobs/running` | Currently executing jobs |
| `GET` | `/api/scheduler/jobs/{group}/{name}/history` | Execution history |
| `GET` | `/api/scheduler/scheduler/metadata` | Cluster/version info |

### Bulk + Maintenance

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/scheduler/scheduler/pause-all` | Pause all triggers |
| `POST` | `/api/scheduler/scheduler/resume-all` | Resume all triggers |
| `POST` | `/api/scheduler/maintenance/enable` | Enable maintenance mode (veto all jobs) |
| `POST` | `/api/scheduler/maintenance/disable` | Disable maintenance mode |
| `GET` | `/api/scheduler/maintenance/status` | Check maintenance mode |

### Dead-Letter Queue

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/scheduler/dlq` | List unresolved failures |
| `POST` | `/api/scheduler/dlq/{id}/retry` | Re-trigger failed job |
| `POST` | `/api/scheduler/dlq/{id}/resolve` | Mark as resolved |

---

## 🔧 Example: Schedule a New Job via API

```bash
curl -X POST http://localhost:8080/api/scheduler/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "jobName": "myCustomJob",
    "jobGroup": "custom",
    "jobClass": "com.example.orchestrator.jobs.CleanupJob",
    "description": "Custom cleanup every hour",
    "cronExpression": "0 0 * * * ?",
    "jobData": {
      "retentionDays": "30"
    }
  }'
```

---

## 📊 Quartz Database Tables

| Table | Purpose |
|-------|---------|
| `QRTZ_JOB_DETAILS` | Job definitions (class, datamap, flags) |
| `QRTZ_TRIGGERS` | Trigger metadata (state, next fire time, misfire) |
| `QRTZ_CRON_TRIGGERS` | Cron expressions |
| `QRTZ_SIMPLE_TRIGGERS` | Interval/repeat triggers |
| `QRTZ_CALENDARS` | Named calendar exclusion objects |
| `QRTZ_FIRED_TRIGGERS` | Currently executing triggers (crash recovery source) |
| `QRTZ_SCHEDULER_STATE` | Cluster node heartbeats |
| `QRTZ_LOCKS` | Pessimistic row locks for cluster coordination |
| `JOB_EXECUTION_AUDIT` | Custom: immutable execution history |
| `JOB_DEAD_LETTER_QUEUE` | Custom: failed jobs awaiting manual intervention |

---

## 🔑 Key Quartz Concepts Explained

### Misfire Policies
A **misfire** occurs when a trigger's scheduled fire time passes while the scheduler is down or overloaded.

| Policy | Constant | Behaviour |
|--------|----------|-----------|
| `FireAndProceed` | `MISFIRE_INSTRUCTION_FIRE_AND_PROCEED` | Fire once immediately, then resume normal schedule |
| `DoNothing` | `MISFIRE_INSTRUCTION_DO_NOTHING` | Skip missed executions entirely |
| `NextWithRemainingCount` | `MISFIRE_INSTRUCTION_RESCHEDULE_NEXT_WITH_REMAINING_COUNT` | Skip missed, count remaining repeats |

### `JobExecutionException` Flags
| Flag | Effect |
|------|--------|
| `setRefireImmediately(true)` | Re-queue this job in the thread pool right away |
| `setUnscheduleAllTriggers(true)` | Remove ALL triggers for this job |
| `setUnscheduleFiringTrigger(true)` | Remove only the trigger that fired this execution |

### Clustering
Quartz clustering requires:
1. All nodes share the same database
2. Same `instanceName` in `application.yml`
3. `isClustered: true`
4. `acquireTriggersWithinLock: true`

Each node maintains a heartbeat row in `QRTZ_SCHEDULER_STATE`. If a node's `LAST_CHECKIN_TIME` becomes stale (> 2.5 × `clusterCheckinInterval`), another node triggers crash recovery for any jobs that were executing on the dead node and had `requestsRecovery=true`.

---

## 🧪 Running Tests

```bash
./mvnw test
```

Tests use H2 in-memory database and Quartz's RAM job store — no Docker required.

---

## 📈 Metrics

Access Prometheus metrics at `http://localhost:8080/actuator/prometheus`.

Custom metrics exposed:
- `quartz_job_started_total{job_name, job_group}` – counter
- `quartz_job_vetoed_total{job_name, job_group}` – counter
- `quartz_job_execution_duration_seconds{job_name, job_group, status}` – timer
- `quartz_scheduler_running_jobs` – gauge
- `quartz_scheduler_thread_pool_size` – gauge
- `quartz_scheduler_jobs_executed_total` – gauge
