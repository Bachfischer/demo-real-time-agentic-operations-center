-- Routing: each decision comes from the agent its trigger belongs to.
--
-- Expect zero rows. There are three ways to get one:
--
-- 1. `wrong agent for the trigger`: a metric decision whose agent is not the one for its
--    trigger. One agent per use case (D-072): ERROR_RATE_HIGH, web-gateway's error-rate
--    breach, belongs to release_agent (sql/4.3_insert_release_agent.sql, D-067), and
--    LATENCY_HIGH, TRAFFIC_HIGH and TRAFFIC_LOW, the payments anomalies, to health_agent
--    (sql/4.3_insert_health_agent.sql). A decision from an agent that no longer exists,
--    written by a statement left running from an older lab 4.3, shows up here too.
-- 2. `a window reached two agents`: a service window produced decisions from two agents, so
--    the two 4.3 INSERTs have drifted apart. Each reads its own table: service_error_rate,
--    where only web-gateway has rows, and service_health, where only payments has rows.
--    Counting agents per window is the whole check; a window with one agent is correct
--    however many times it was retried.
-- 3. `ticket routing`: a decision breaks lab 5.3's rules (D-068). HIGH_SEVERITY_TICKET
--    comes only from ticket_responder (sql/5.3_insert_ticket_responder.sql), always with a
--    ticket_id and never with a target; the metric agents never write a ticket_id, and the
--    responder never writes another trigger.
--
-- Ticket decisions are left out of the first two parts and checked in the third. The second
-- could not count them anyway: their window_end is the ticket's event_time, and two tickets
-- created on the same tick share it.
SELECT
  'wrong agent for the trigger' AS problem,
  service_name,
  window_end,
  agent_name,
  CAST(NULL AS STRING) AS ticket_id,
  CAST(1 AS BIGINT) AS decisions
FROM `remediation_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
WHERE ticket_id IS NULL
  AND `trigger` <> 'HIGH_SEVERITY_TICKET'
  AND NOT ((`trigger` = 'ERROR_RATE_HIGH' AND agent_name = 'release_agent')
           OR (`trigger` IN ('LATENCY_HIGH', 'TRAFFIC_HIGH', 'TRAFFIC_LOW')
               AND agent_name = 'health_agent'))
UNION ALL
SELECT
  'a window reached two agents' AS problem,
  service_name,
  window_end,
  CAST(NULL AS STRING) AS agent_name,
  CAST(NULL AS STRING) AS ticket_id,
  COUNT(*) AS decisions
FROM `remediation_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
WHERE ticket_id IS NULL
GROUP BY service_name, window_end
HAVING COUNT(DISTINCT agent_name) > 1
UNION ALL
SELECT
  'ticket routing' AS problem,
  service_name,
  window_end,
  agent_name,
  ticket_id,
  CAST(1 AS BIGINT) AS decisions
FROM `remediation_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
WHERE (`trigger` = 'HIGH_SEVERITY_TICKET'
       AND (agent_name <> 'ticket_responder' OR ticket_id IS NULL OR target IS NOT NULL))
   OR (`trigger` <> 'HIGH_SEVERITY_TICKET'
       AND (agent_name = 'ticket_responder' OR ticket_id IS NOT NULL));
