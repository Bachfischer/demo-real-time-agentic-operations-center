-- Agent calls track anomalies, P1 tickets and critical findings, not windows (brief section 3,
-- improvement 4).
--
-- Running totals over everything the tables hold. Expect `metric agent decisions` to track
-- the two flagged counts added up, not the row counts: payments produces 60 service_health
-- rows and web-gateway 60 service_error_rate rows per 10 quiet minutes, and quiet windows
-- should cost no agent calls at all (D-067, D-068).
--
-- The three decision tables are upsert tables, keyed by window, ticket or finding (D-076). So
-- their totals, `metric agent decisions`, `ticket decisions`, `patch_decisions rows` and the two
-- PATCH counts, count keys: the latest decision on each window, ticket or finding, not agent
-- calls. Over one run on empty topics the two are the same. An agent INSERT started again
-- without a reset calls its agent again for every row it replays, but it overwrites its
-- decisions, so these totals don't grow; the other tables are append tables, whose counts do
-- grow when their INSERT runs twice. `uv run reset` writes a tombstone for every decision,
-- which takes these totals back to zero.
--
-- The ticket legs (D-068) cost one call per ticket that reaches them: the classifier one per
-- P1 ticket (`ticket_triage rows` tracks `p1_tickets rows`, about 1.2 a minute), the
-- responder one per HIGH verdict (`ticket decisions`, the rows of ticket_decisions, the
-- responder's own table since D-073, tracks `HIGH ticket_triage rows`). Both agent INSERTs
-- read from the earliest offset (D-071), so the tickets that came in before one was started
-- get a row too: `ticket_triage rows` falls behind `p1_tickets rows` only while 5.2 works
-- through its replay, one model call per P1, and only a gap that keeps growing once it has
-- caught up is a problem. P2 and P3 tickets cost nothing; `p1_tickets` holds none (lab 5.1's
-- filter).
--
-- Section 6 (D-070) works the same way: the security agent costs one call per critical
-- finding (`patch_decisions rows` tracks `critical_cves rows`, about 1.2 a minute), and the
-- patch agent on the laptop one call per PATCH decision (about half of them). Lab 6.4 reads
-- from the earliest offset, like 5.2, so a gap is expected only while it works through its
-- replay, about 6 s a patch. `PATCHED
-- decisions` short of `PATCH decisions` means PATCH decisions with no commit in their Patch
-- line (patch_status FAILED): the call to the patch agent failed or timed out, or the
-- security agent did not copy the reply exactly. A stopped patch agent shows up elsewhere:
-- Flink fetches its agent card on every call, and when that fails the whole agent call fails
-- before the model answers, so lab 6.4 writes INVALID, not PATCH, and `PATCH decisions` fall
-- behind half of `patch_decisions rows`.
--
-- Plain aggregates on purpose: `remediation_decisions` declares no watermark, so a
-- window TVF over it has no time attribute to use. The totals keep updating while the
-- query runs; read them once they settle, then stop it.
--
-- The flagged counts follow the routing, one agent per use case (D-072): every anomalous
-- service_health row goes to the health agent, whether latency or traffic was flagged, and
-- every HIGH service_error_rate row to the release agent, so each flagged row is one expected
-- call. Each agent's decisions are in its use case's own table (D-073): `metric agent
-- decisions` counts remediation_decisions, which only the two 4.3 INSERTs write.
SELECT 'service_health rows' AS what, COUNT(*) AS n
FROM `service_health` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'service_error_rate rows', COUNT(*)
FROM `service_error_rate` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'anomalous service_health rows (one expected agent call each)', CAST(SUM(
  CASE WHEN latency_status = 'HIGH' OR traffic_status IN ('HIGH', 'LOW') THEN 1 ELSE 0 END
) AS BIGINT)
FROM `service_health` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'HIGH service_error_rate rows (one expected agent call each)', CAST(SUM(
  CASE WHEN error_status = 'HIGH' THEN 1 ELSE 0 END
) AS BIGINT)
FROM `service_error_rate` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'metric agent decisions (the latest per window, not calls)', COUNT(*)
FROM `remediation_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'p1_tickets rows (one expected classifier call each)', COUNT(*)
FROM `p1_tickets` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'ticket_triage rows (classifier calls)', COUNT(*)
FROM `ticket_triage` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'HIGH ticket_triage rows (one expected responder call each)', CAST(SUM(
  CASE WHEN severity = 'HIGH' THEN 1 ELSE 0 END
) AS BIGINT)
FROM `ticket_triage` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'ticket decisions (the latest per ticket, not calls)', COUNT(*)
FROM `ticket_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'critical_cves rows (one expected security agent call each)', COUNT(*)
FROM `critical_cves` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'patch_decisions rows (the latest decision per finding, not calls)', COUNT(*)
FROM `patch_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'PATCH decisions (at least one patch agent call each)', CAST(SUM(
  CASE WHEN `action` = 'PATCH' THEN 1 ELSE 0 END
) AS BIGINT)
FROM `patch_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
UNION ALL
SELECT 'PATCHED decisions (a commit came back)', CAST(SUM(
  CASE WHEN patch_status = 'PATCHED' THEN 1 ELSE 0 END
) AS BIGINT)
FROM `patch_decisions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */;
