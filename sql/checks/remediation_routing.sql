-- Routing: each decision comes from the agent its trigger belongs to.
--
-- Expect zero rows. A row is a decision whose agent is not the one for its trigger. One agent
-- per use case (D-072): ERROR_RATE_HIGH, web-gateway's error-rate breach, belongs to
-- release_agent (sql/4.3_insert_release_agent.sql, D-067), and LATENCY_HIGH, TRAFFIC_HIGH and
-- TRAFFIC_LOW, the payments anomalies, to health_agent (sql/4.3_insert_health_agent.sql). A
-- decision from an agent that no longer exists, written by a statement left running from an
-- older lab 4.3, shows up here too.
--
-- This check used to have a second leg, a service window that reached two agents. It could
-- never fire now: remediation_decisions is an upsert table keyed by (window_end,
-- service_name) (D-076), so it keeps one decision per window, the last one written. A stale
-- statement's decision on a window replaces the right agent's, and if it is the one left, it
-- shows up here as the wrong agent for its trigger.
--
-- The ticket responder's decisions are in ticket_decisions, which lab 5.3 alone writes
-- (D-073), so there is nothing to route there: `uv run evaluate` checks that each one answers
-- a ticket the classifier called HIGH.
SELECT
  service_name,
  window_end,
  `trigger`,
  agent_name
FROM `remediation_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
WHERE NOT ((`trigger` = 'ERROR_RATE_HIGH' AND agent_name = 'release_agent')
           OR (`trigger` IN ('LATENCY_HIGH', 'TRAFFIC_HIGH', 'TRAFFIC_LOW')
               AND agent_name = 'health_agent'));
