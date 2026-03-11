-- =============================================================================
-- V1__quartz_tables.sql
-- Flyway migration: creates ALL standard Quartz 2.x JDBC tables for PostgreSQL
-- plus custom application tables for auditing and dead-letter queue.
--
-- Quartz JDBC Job Store overview:
--   Quartz persists scheduler state (jobs, triggers, calendars, locks) to a
--   relational database so that:
--     1. State survives application restarts.
--     2. Multiple nodes can share work in a cluster.
--     3. Misfired triggers can be recovered automatically.
--
-- Table prefix: QRTZ_  (configurable via org.quartz.jobStore.tablePrefix)
-- =============================================================================

-- -----------------------------------------------------------------------------
-- QRTZ_JOB_DETAILS
-- Stores the definition of every registered Job.
--
-- Key columns:
--   SCHED_NAME        – scheduler instance name (must match instanceName in config)
--   JOB_NAME/GROUP    – unique key for the job
--   JOB_CLASS_NAME    – fully-qualified class Quartz will instantiate
--   IS_DURABLE        – if TRUE, job is kept even when it has no triggers;
--                       enables on-demand / chained job patterns
--   IS_NONCONCURRENT  – set by @DisallowConcurrentExecution; Quartz uses a DB
--                       lock to prevent two nodes from running the same job at once
--   IS_UPDATE_DATA    – set by @PersistJobDataAfterExecution; Quartz writes the
--                       mutated JobDataMap back to this row after each execution
--   REQUESTS_RECOVERY – if TRUE and a node crashes mid-execution, another node
--                       will re-fire the job when it detects the failure
--   JOB_DATA          – serialised JobDataMap (BYTEA); contains runtime config
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_JOB_DETAILS (
    SCHED_NAME        VARCHAR(120) NOT NULL,
    JOB_NAME          VARCHAR(200) NOT NULL,
    JOB_GROUP         VARCHAR(200) NOT NULL,
    DESCRIPTION       VARCHAR(250),
    JOB_CLASS_NAME    VARCHAR(250) NOT NULL,
    IS_DURABLE        BOOLEAN      NOT NULL,
    IS_NONCONCURRENT  BOOLEAN      NOT NULL,
    IS_UPDATE_DATA    BOOLEAN      NOT NULL,
    REQUESTS_RECOVERY BOOLEAN      NOT NULL,
    JOB_DATA          BYTEA,
    CONSTRAINT PK_QRTZ_JOB_DETAILS PRIMARY KEY (SCHED_NAME, JOB_NAME, JOB_GROUP)
);

-- -----------------------------------------------------------------------------
-- QRTZ_TRIGGERS
-- Parent table for ALL trigger types (simple, cron, calendar interval, etc.).
-- Type-specific data is stored in the child tables below.
--
-- Key columns:
--   TRIGGER_STATE     – WAITING, ACQUIRED, EXECUTING, BLOCKED, PAUSED, ERROR,
--                       COMPLETE.  Quartz uses this as a state machine.
--   MISFIRE_INSTR     – policy when trigger fires late (value depends on type):
--                         CronTrigger:   -1=smart policy, 0=do nothing, 1=fire now
--                         SimpleTrigger: -1=smart, 0=do nothing, 1=fire now,
--                                        2=next with existing count, etc.
--   NEXT_FIRE_TIME    – epoch ms of next scheduled execution
--   PREV_FIRE_TIME    – epoch ms of previous execution
--   PRIORITY          – thread-pool priority (default 5); higher = fired first
--   CALENDAR_NAME     – optional linked Calendar (e.g. holiday calendar) that
--                       can exclude certain fire times
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_TRIGGERS (
    SCHED_NAME     VARCHAR(120) NOT NULL,
    TRIGGER_NAME   VARCHAR(200) NOT NULL,
    TRIGGER_GROUP  VARCHAR(200) NOT NULL,
    JOB_NAME       VARCHAR(200) NOT NULL,
    JOB_GROUP      VARCHAR(200) NOT NULL,
    DESCRIPTION    VARCHAR(250),
    NEXT_FIRE_TIME BIGINT,
    PREV_FIRE_TIME BIGINT,
    PRIORITY       INTEGER,
    TRIGGER_STATE  VARCHAR(16)  NOT NULL,
    TRIGGER_TYPE   VARCHAR(8)   NOT NULL,
    START_TIME     BIGINT       NOT NULL,
    END_TIME       BIGINT,
    CALENDAR_NAME  VARCHAR(200),
    MISFIRE_INSTR  SMALLINT,
    JOB_DATA       BYTEA,
    CONSTRAINT PK_QRTZ_TRIGGERS PRIMARY KEY (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP),
    CONSTRAINT FK_QRTZ_TRIGGERS_JOB_DETAILS
        FOREIGN KEY (SCHED_NAME, JOB_NAME, JOB_GROUP)
        REFERENCES QRTZ_JOB_DETAILS (SCHED_NAME, JOB_NAME, JOB_GROUP)
);

-- -----------------------------------------------------------------------------
-- QRTZ_SIMPLE_TRIGGERS
-- Extends QRTZ_TRIGGERS for SimpleTrigger (fixed interval / repeat count).
--
-- Key columns:
--   REPEAT_COUNT  – -1 = repeat forever; 0 = fire once; n = fire n+1 times
--   REPEAT_INTERVAL – interval between firings in ms
--   TIMES_TRIGGERED – number of times this trigger has already fired; used with
--                     repeat count to know when the trigger is "complete"
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_SIMPLE_TRIGGERS (
    SCHED_NAME       VARCHAR(120) NOT NULL,
    TRIGGER_NAME     VARCHAR(200) NOT NULL,
    TRIGGER_GROUP    VARCHAR(200) NOT NULL,
    REPEAT_COUNT     BIGINT       NOT NULL,
    REPEAT_INTERVAL  BIGINT       NOT NULL,
    TIMES_TRIGGERED  BIGINT       NOT NULL,
    CONSTRAINT PK_QRTZ_SIMPLE_TRIGGERS PRIMARY KEY (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP),
    CONSTRAINT FK_QRTZ_SIMPLE_TRIGGERS
        FOREIGN KEY (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP)
        REFERENCES QRTZ_TRIGGERS (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP)
);

-- -----------------------------------------------------------------------------
-- QRTZ_CRON_TRIGGERS
-- Extends QRTZ_TRIGGERS for CronTrigger (cron expression-based scheduling).
--
-- Key columns:
--   CRON_EXPRESSION – standard cron expression (seconds field included)
--   TIME_ZONE_ID    – timezone for cron evaluation; critical for DST-safe scheduling
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_CRON_TRIGGERS (
    SCHED_NAME      VARCHAR(120) NOT NULL,
    TRIGGER_NAME    VARCHAR(200) NOT NULL,
    TRIGGER_GROUP   VARCHAR(200) NOT NULL,
    CRON_EXPRESSION VARCHAR(120) NOT NULL,
    TIME_ZONE_ID    VARCHAR(80),
    CONSTRAINT PK_QRTZ_CRON_TRIGGERS PRIMARY KEY (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP),
    CONSTRAINT FK_QRTZ_CRON_TRIGGERS
        FOREIGN KEY (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP)
        REFERENCES QRTZ_TRIGGERS (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP)
);

-- -----------------------------------------------------------------------------
-- QRTZ_SIMPROP_TRIGGERS
-- Extends QRTZ_TRIGGERS for CalendarIntervalTrigger and DailyTimeIntervalTrigger.
-- These triggers repeat at calendar-based intervals (e.g. every 1 month) rather
-- than fixed ms intervals, making them DST-aware.
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_SIMPROP_TRIGGERS (
    SCHED_NAME    VARCHAR(120) NOT NULL,
    TRIGGER_NAME  VARCHAR(200) NOT NULL,
    TRIGGER_GROUP VARCHAR(200) NOT NULL,
    STR_PROP_1    VARCHAR(512),
    STR_PROP_2    VARCHAR(512),
    STR_PROP_3    VARCHAR(512),
    INT_PROP_1    INTEGER,
    INT_PROP_2    INTEGER,
    LONG_PROP_1   BIGINT,
    LONG_PROP_2   BIGINT,
    DEC_PROP_1    NUMERIC(13,4),
    DEC_PROP_2    NUMERIC(13,4),
    BOOL_PROP_1   BOOLEAN,
    BOOL_PROP_2   BOOLEAN,
    CONSTRAINT PK_QRTZ_SIMPROP_TRIGGERS PRIMARY KEY (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP),
    CONSTRAINT FK_QRTZ_SIMPROP_TRIGGERS
        FOREIGN KEY (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP)
        REFERENCES QRTZ_TRIGGERS (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP)
);

-- -----------------------------------------------------------------------------
-- QRTZ_BLOB_TRIGGERS
-- Fallback table for trigger types that don't have a dedicated child table.
-- The entire trigger is serialised as a BLOB.  Avoid in production as it makes
-- the trigger opaque to DB queries.
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_BLOB_TRIGGERS (
    SCHED_NAME    VARCHAR(120) NOT NULL,
    TRIGGER_NAME  VARCHAR(200) NOT NULL,
    TRIGGER_GROUP VARCHAR(200) NOT NULL,
    BLOB_DATA     BYTEA,
    CONSTRAINT PK_QRTZ_BLOB_TRIGGERS PRIMARY KEY (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP),
    CONSTRAINT FK_QRTZ_BLOB_TRIGGERS
        FOREIGN KEY (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP)
        REFERENCES QRTZ_TRIGGERS (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP)
);

-- -----------------------------------------------------------------------------
-- QRTZ_CALENDARS
-- Stores named Calendar objects (e.g. HolidayCalendar, CronCalendar).
-- Calendars are referenced by triggers to exclude specific dates/times.
-- The CALENDAR blob contains the serialised Java Calendar object.
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_CALENDARS (
    SCHED_NAME    VARCHAR(120) NOT NULL,
    CALENDAR_NAME VARCHAR(200) NOT NULL,
    CALENDAR      BYTEA        NOT NULL,
    CONSTRAINT PK_QRTZ_CALENDARS PRIMARY KEY (SCHED_NAME, CALENDAR_NAME)
);

-- -----------------------------------------------------------------------------
-- QRTZ_PAUSED_TRIGGER_GRPS
-- Records which trigger groups are currently paused.
-- Quartz checks this table before firing a trigger; if the group is here, the
-- trigger stays in PAUSED state even after its NEXT_FIRE_TIME passes.
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_PAUSED_TRIGGER_GRPS (
    SCHED_NAME    VARCHAR(120) NOT NULL,
    TRIGGER_GROUP VARCHAR(200) NOT NULL,
    CONSTRAINT PK_QRTZ_PAUSED_TRIGGER_GRPS PRIMARY KEY (SCHED_NAME, TRIGGER_GROUP)
);

-- -----------------------------------------------------------------------------
-- QRTZ_FIRED_TRIGGERS
-- Records every trigger currently in the "ACQUIRED" or "EXECUTING" state.
-- This is the source of truth for crash recovery:
--   - When a node restarts or another node takes over, it checks this table for
--     triggers that were EXECUTING on the dead node and re-fires REQUESTS_RECOVERY jobs.
--
-- Key columns:
--   INSTANCE_NAME – the scheduler instanceId that acquired this trigger
--   FIRED_TIME    – epoch ms when the trigger was acquired
--   SCHED_TIME    – epoch ms when it was scheduled to fire (before acquisition)
--   IS_NONCONCURRENT / REQUESTS_RECOVERY – copied from QRTZ_JOB_DETAILS
--                    for quick access during recovery without a join
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_FIRED_TRIGGERS (
    SCHED_NAME        VARCHAR(120) NOT NULL,
    ENTRY_ID          VARCHAR(95)  NOT NULL,
    TRIGGER_NAME      VARCHAR(200) NOT NULL,
    TRIGGER_GROUP     VARCHAR(200) NOT NULL,
    INSTANCE_NAME     VARCHAR(200) NOT NULL,
    FIRED_TIME        BIGINT       NOT NULL,
    SCHED_TIME        BIGINT       NOT NULL,
    PRIORITY          INTEGER      NOT NULL,
    STATE             VARCHAR(16)  NOT NULL,
    JOB_NAME          VARCHAR(200),
    JOB_GROUP         VARCHAR(200),
    IS_NONCONCURRENT  BOOLEAN,
    REQUESTS_RECOVERY BOOLEAN,
    CONSTRAINT PK_QRTZ_FIRED_TRIGGERS PRIMARY KEY (SCHED_NAME, ENTRY_ID)
);

-- -----------------------------------------------------------------------------
-- QRTZ_SCHEDULER_STATE
-- Cluster heartbeat table.  Each cluster node inserts/updates one row here.
--
-- Key columns:
--   INSTANCE_NAME    – unique node identity (AUTO = hostname + timestamp)
--   LAST_CHECKIN_TIME – epoch ms of last heartbeat update; used by other nodes
--                       to detect if this node has died (no update for > 2.5x
--                       clusterCheckinInterval → node is presumed dead)
--   CHECKIN_INTERVAL  – this node's configured clusterCheckinInterval; used by
--                       the detecting node to calculate the staleness threshold
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_SCHEDULER_STATE (
    SCHED_NAME        VARCHAR(120) NOT NULL,
    INSTANCE_NAME     VARCHAR(200) NOT NULL,
    LAST_CHECKIN_TIME BIGINT       NOT NULL,
    CHECKIN_INTERVAL  BIGINT       NOT NULL,
    CONSTRAINT PK_QRTZ_SCHEDULER_STATE PRIMARY KEY (SCHED_NAME, INSTANCE_NAME)
);

-- -----------------------------------------------------------------------------
-- QRTZ_LOCKS
-- Pessimistic row-level locks used to coordinate cluster nodes.
-- Quartz acquires SELECT FOR UPDATE on the relevant row before modifying shared
-- state (acquiring triggers, recovering misfires, etc.).
--
-- Standard lock names:
--   TRIGGER_ACCESS  – acquired when a node picks up triggers to fire
--   STATE_ACCESS    – acquired when updating QRTZ_SCHEDULER_STATE
--
-- LOCK_NAME is the key – Quartz issues SELECT … FOR UPDATE WHERE LOCK_NAME = ?
-- -----------------------------------------------------------------------------
CREATE TABLE QRTZ_LOCKS (
    SCHED_NAME VARCHAR(120) NOT NULL,
    LOCK_NAME  VARCHAR(40)  NOT NULL,
    CONSTRAINT PK_QRTZ_LOCKS PRIMARY KEY (SCHED_NAME, LOCK_NAME)
);

-- Seed the required lock rows
INSERT INTO QRTZ_LOCKS (SCHED_NAME, LOCK_NAME) VALUES ('EnterpriseOrchestrator', 'STATE_ACCESS');
INSERT INTO QRTZ_LOCKS (SCHED_NAME, LOCK_NAME) VALUES ('EnterpriseOrchestrator', 'TRIGGER_ACCESS');
INSERT INTO QRTZ_LOCKS (SCHED_NAME, LOCK_NAME) VALUES ('EnterpriseOrchestrator', 'JOB_ACCESS');
INSERT INTO QRTZ_LOCKS (SCHED_NAME, LOCK_NAME) VALUES ('EnterpriseOrchestrator', 'CALENDAR_ACCESS');
INSERT INTO QRTZ_LOCKS (SCHED_NAME, LOCK_NAME) VALUES ('EnterpriseOrchestrator', 'MISFIRE_ACCESS');

-- -----------------------------------------------------------------------------
-- Indexes on Quartz tables for query performance
-- -----------------------------------------------------------------------------
CREATE INDEX IDX_QRTZ_J_REQ_RECOVERY ON QRTZ_JOB_DETAILS (SCHED_NAME, REQUESTS_RECOVERY);
CREATE INDEX IDX_QRTZ_J_GRP          ON QRTZ_JOB_DETAILS (SCHED_NAME, JOB_GROUP);
CREATE INDEX IDX_QRTZ_T_J            ON QRTZ_TRIGGERS (SCHED_NAME, JOB_NAME, JOB_GROUP);
CREATE INDEX IDX_QRTZ_T_JG           ON QRTZ_TRIGGERS (SCHED_NAME, JOB_GROUP);
CREATE INDEX IDX_QRTZ_T_C            ON QRTZ_TRIGGERS (SCHED_NAME, CALENDAR_NAME);
CREATE INDEX IDX_QRTZ_T_G            ON QRTZ_TRIGGERS (SCHED_NAME, TRIGGER_GROUP);
CREATE INDEX IDX_QRTZ_T_STATE        ON QRTZ_TRIGGERS (SCHED_NAME, TRIGGER_STATE);
CREATE INDEX IDX_QRTZ_T_N_STATE      ON QRTZ_TRIGGERS (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP, TRIGGER_STATE);
CREATE INDEX IDX_QRTZ_T_N_G_STATE    ON QRTZ_TRIGGERS (SCHED_NAME, JOB_NAME, JOB_GROUP, TRIGGER_GROUP, TRIGGER_STATE);
CREATE INDEX IDX_QRTZ_T_NEXT_FIRE_TIME ON QRTZ_TRIGGERS (SCHED_NAME, NEXT_FIRE_TIME);
CREATE INDEX IDX_QRTZ_T_NFT_ST       ON QRTZ_TRIGGERS (SCHED_NAME, TRIGGER_STATE, NEXT_FIRE_TIME);
CREATE INDEX IDX_QRTZ_T_NFT_MISFIRE  ON QRTZ_TRIGGERS (SCHED_NAME, MISFIRE_INSTR, NEXT_FIRE_TIME);
CREATE INDEX IDX_QRTZ_T_NFT_ST_MISFIRE ON QRTZ_TRIGGERS (SCHED_NAME, MISFIRE_INSTR, NEXT_FIRE_TIME, TRIGGER_STATE);
CREATE INDEX IDX_QRTZ_T_NFT_ST_MISFIRE_GRP ON QRTZ_TRIGGERS (SCHED_NAME, MISFIRE_INSTR, NEXT_FIRE_TIME, TRIGGER_GROUP, TRIGGER_STATE);
CREATE INDEX IDX_QRTZ_FT_TRIG        ON QRTZ_FIRED_TRIGGERS (SCHED_NAME, TRIGGER_NAME, TRIGGER_GROUP);
CREATE INDEX IDX_QRTZ_FT_INST_JOB    ON QRTZ_FIRED_TRIGGERS (SCHED_NAME, INSTANCE_NAME, JOB_NAME, JOB_GROUP);
CREATE INDEX IDX_QRTZ_FT_JG          ON QRTZ_FIRED_TRIGGERS (SCHED_NAME, JOB_GROUP);
CREATE INDEX IDX_QRTZ_FT_J_G         ON QRTZ_FIRED_TRIGGERS (SCHED_NAME, JOB_NAME, JOB_GROUP);
CREATE INDEX IDX_QRTZ_FT_TG          ON QRTZ_FIRED_TRIGGERS (SCHED_NAME, TRIGGER_GROUP);
CREATE INDEX IDX_QRTZ_FT_TGRP        ON QRTZ_FIRED_TRIGGERS (SCHED_NAME, TRIGGER_GROUP);
CREATE INDEX IDX_QRTZ_FT_INST        ON QRTZ_FIRED_TRIGGERS (SCHED_NAME, INSTANCE_NAME);

-- =============================================================================
-- Custom Application Tables
-- =============================================================================

-- -----------------------------------------------------------------------------
-- JOB_EXECUTION_AUDIT
-- Immutable audit log written by GlobalJobListener after every job execution.
-- Provides a queryable history of job runs without touching Quartz internals.
--
-- Key columns:
--   instance_id   – which cluster node executed this job (from Scheduler.getMetaData)
--   fire_time     – actual time the job started executing (not scheduled time)
--   run_time_ms   – wall-clock execution duration in milliseconds
--   status        – SUCCESS | FAILED | VETOED
--   retry_count   – number of automatic retries attempted (from JobDataMap)
-- -----------------------------------------------------------------------------
CREATE TABLE JOB_EXECUTION_AUDIT (
    id            BIGSERIAL    PRIMARY KEY,
    job_name      VARCHAR(200) NOT NULL,
    job_group     VARCHAR(200) NOT NULL,
    instance_id   VARCHAR(200),
    fire_time     TIMESTAMP    NOT NULL,
    run_time_ms   BIGINT,
    status        VARCHAR(20)  NOT NULL,
    error_message TEXT,
    retry_count   INTEGER      DEFAULT 0,
    created_at    TIMESTAMP    NOT NULL DEFAULT NOW()
);

CREATE INDEX IDX_AUDIT_JOB     ON JOB_EXECUTION_AUDIT (job_name, job_group);
CREATE INDEX IDX_AUDIT_STATUS  ON JOB_EXECUTION_AUDIT (status);
CREATE INDEX IDX_AUDIT_FIRE    ON JOB_EXECUTION_AUDIT (fire_time DESC);

-- -----------------------------------------------------------------------------
-- JOB_DEAD_LETTER_QUEUE
-- When a job exhausts all retries, GlobalJobListener writes the failure here.
-- An operator can inspect, manually retry, or resolve entries via the REST API.
--
-- Key columns:
--   job_data      – JSONB snapshot of the JobDataMap at the time of failure;
--                   used by RetryAndDLQService to reconstruct the job for retry
--   stack_trace   – full Java stack trace for root-cause analysis
--   retry_count   – how many times the job was automatically retried before DLQ
--   resolved      – FALSE until an operator calls /dlq/{id}/resolve
--   resolved_at   – timestamp of manual resolution
-- -----------------------------------------------------------------------------
CREATE TABLE JOB_DEAD_LETTER_QUEUE (
    id            BIGSERIAL    PRIMARY KEY,
    job_name      VARCHAR(200) NOT NULL,
    job_group     VARCHAR(200) NOT NULL,
    job_data      JSONB,
    error_message TEXT,
    stack_trace   TEXT,
    failed_at     TIMESTAMP    NOT NULL DEFAULT NOW(),
    retry_count   INTEGER      DEFAULT 0,
    resolved      BOOLEAN      NOT NULL DEFAULT FALSE,
    resolved_at   TIMESTAMP,
    created_at    TIMESTAMP    NOT NULL DEFAULT NOW()
);

CREATE INDEX IDX_DLQ_JOB      ON JOB_DEAD_LETTER_QUEUE (job_name, job_group);
CREATE INDEX IDX_DLQ_RESOLVED ON JOB_DEAD_LETTER_QUEUE (resolved);
