-- Output table: ticket_decisions (the ticket responder's decision on each HIGH ticket, append-only)
--
-- SINGLE SOURCE OF TRUTH for the ticket_decisions schema. The platform team's Terraform
-- (platform-team/modules/developer/statements.tf) creates this table together with the
-- others, so it exists before section 5. Lab 5.3 writes it: the responder agent's answer for
-- each ticket_triage row the classifier called HIGH, one row per ticket. ops-wall and
-- `uv run evaluate` read it. ops-sim does not: a ticket is about checkout, which never has an
-- incident, so nothing the responder answers changes the simulation. (D-050, D-068, D-073)
--
-- Its own table, one per use case and shaped by its input (D-073). D-068 had the responder
-- write remediation_decisions, next to the two section 4 agents, and a ticket row had to fake
-- their shape: the ticket's time as a window end, an agent and a trigger that never changed, a
-- target that was always null, and every reader had to tell the two kinds of row apart. The
-- security agent got its own patch_decisions for the same reason (D-070).
--
-- The ticket comes first, copied from ticket_triage: enough to say which ticket, from where,
-- about what, without a join. Not service_name (always checkout) or priority (always P1), and
-- not the description or the classifier's reason, which ticket_triage holds for the same
-- ticket_id. Then the decision: action is ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM when the
-- call succeeded and the answer parsed to one of them, and INVALID otherwise (never null, like
-- ticket_triage.severity); reason is the responder's explanation; raw_response keeps the full
-- answer. Nothing here says what the ticket really called for: that is in ticket_answer_key,
-- which no agent reads.
--
-- No Real-Time Context Engine, unlike patch_decisions: nothing asks about the ticket
-- decisions over MCP, so Terraform turns none on for this topic (D-073).
--
-- The same options as ticket_triage, 5 s watermark included. Read-uncommitted matters here
-- too: a committed reader would see each decision up to a minute late (D-063), and the wall,
-- which reads a record's Kafka timestamp as the moment the responder's run ended, would draw
-- it that much later. Delete cleanup (not compaction) with 24h is what lets `uv run reset` and
-- `uv run reset-all` empty the topic with delete-records. One bucket keeps the order. IF NOT
-- EXISTS never changes an existing table: a changed DDL needs a DROP TABLE first.

CREATE TABLE IF NOT EXISTS `ticket_decisions` (
  `event_time` TIMESTAMP(3) COMMENT 'When the ticket was created, copied from ticket_triage',
  `ticket_id` STRING COMMENT 'The ticket id in its source: ZD-48215 for Zendesk, INC0041872 for ServiceNow',
  `source` STRING COMMENT 'Where the ticket was filed: ZENDESK or SERVICENOW',
  `subject` STRING COMMENT 'The ticket subject line',
  `action` STRING NOT NULL COMMENT 'The responder decision: ROLLBACK, SCALE_OUT or INVESTIGATE_UPSTREAM, or INVALID when the call failed or the answer did not parse',
  `reason` STRING COMMENT 'The responder explanation, one or two sentences',
  `raw_response` STRING COMMENT 'The full responder answer, kept for debugging when parsing returns null',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.message-timestamp-type' = 'create-time',
  'kafka.retention.time' = '24 h',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
