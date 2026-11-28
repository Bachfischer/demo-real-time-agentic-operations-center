-- Output table: remediation_decisions, the fan-in table both section 4 agents write to.
--
-- SINGLE SOURCE OF TRUTH for the remediation_decisions schema. The platform team's
-- Terraform (platform-team/modules/developer/statements.tf) creates this table up
-- front. Two agents write it, in the two INSERT statements of lab 4.3, one per use case (the
-- release agent on web-gateway's error rates, the health agent on every payments anomaly),
-- which is why it is an explicit table and not the result of one CREATE TABLE AS. ops-sim,
-- ops-wall and `uv run evaluate` read it. (D-050, D-065, D-067, D-072)
--
-- One decisions table per use case, shaped by its input (D-073): the two section 4 agents
-- share this one because both decide on a service window and answer in the same shape. The
-- ticket responder (lab 5.3) writes ticket_decisions, which D-073 split off this table after
-- D-068 had put it here, and the security agent (lab 6.4) writes patch_decisions (D-070).
--
-- Deliberately small (D-034): what happened, who answered, what to do. Everything the
-- agent was told is already in `service_health` (or, for ERROR_RATE_HIGH, in
-- `service_error_rate`) for the same (service_name, window_end), so the dashboard and
-- `uv run evaluate` join it there instead of storing it twice. Only a ROLLBACK carries a
-- target.
--
-- `trigger` and `action` are quoted because they are reserved words in Flink SQL.
--
-- Append-only and read-uncommitted, like the source tables. Delete cleanup (not
-- compaction) with 24h matches them and is what lets `uv run reset` and
-- `uv run reset-all` empty the topic with delete-records. One bucket keeps the
-- order. IF NOT EXISTS never changes an existing table: a changed DDL needs a
-- DROP TABLE first. D-073 changed it, so the stacks built before it drop this table before
-- the apply that recreates it (platform-team/README.md).

CREATE TABLE IF NOT EXISTS `remediation_decisions` (
  `window_end` TIMESTAMP(3) NOT NULL COMMENT 'End of the window (service_health or service_error_rate) the decision was made on',
  `service_name` STRING NOT NULL,
  `agent_name` STRING NOT NULL COMMENT 'release_agent or health_agent',
  `trigger` STRING NOT NULL COMMENT 'LATENCY_HIGH, ERROR_RATE_HIGH, TRAFFIC_HIGH or TRAFFIC_LOW',
  `action` STRING NOT NULL COMMENT 'ROLLBACK, INVESTIGATE_UPSTREAM, OBSERVE, or INVALID',
  `target` STRING COMMENT 'Version for a ROLLBACK from the release agent or the health agent, otherwise null',
  `reason` STRING COMMENT 'The agent explanation, one or two sentences',
  `raw_response` STRING COMMENT 'The full agent answer, kept for debugging when parsing returns null'
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.retention.time' = '24 h',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
