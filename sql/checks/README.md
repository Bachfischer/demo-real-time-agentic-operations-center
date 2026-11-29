# Developer checks

Verification queries for building and tuning the workshop. They are **not** walkthrough
steps: the walkthrough drift test only uses the top-level `sql/*.sql` files. Run them in a
Flink SQL workspace (catalog = your environment, database = `RIVER-OOPS-DEMO-CLUSTER`) and
stop them when you're done.

| File | What it proves |
|---|---|
| `service_health_deploy_windows.sql` | Windows that contain a deploy carry the **new** version (`LAST_VALUE`, D-011). Compare with the `ops-sim` console. |
| `service_health_anomalies.sql` | Every anomalous `service_health` row, with actual versus expected values. |
| `service_health_describe.sql` | Column types of the table as declared in its DDL (`sql/sink_service_health.sql`); the status columns should be `STRING`, and the 19th and last column `detected_at` should be `TIMESTAMP_LTZ(3) NOT NULL` (D-054). The first `terraform apply` is the live check of the derived types (D-050). |
| `remediation_routing.sql` | Each decision in `remediation_decisions` comes from the agent its trigger belongs to, one agent per use case (D-072): `ERROR_RATE_HIGH` from `release_agent`, `LATENCY_HIGH`, `TRAFFIC_HIGH` and `TRAFFIC_LOW` from `health_agent`. It no longer looks for a (service, window) that reached both agents: the table is keyed by `(window_end, service_name)`, so it keeps one decision per window, the last written (D-076). The ticket responder writes its own `ticket_decisions` (D-073), so it has nothing to route. Expect **zero rows**. |
| `remediation_call_rate.sql` | Agent calls track anomalies, P1 tickets and critical findings, not windows: running totals of `service_health` and `service_error_rate` rows, their flagged rows and the metric agents' decisions; then the ticket legs (D-068): `p1_tickets` rows, `ticket_triage` rows and their HIGH verdicts, and the responder's decisions (`ticket_decisions`, D-073); then section 6 (D-070): `critical_cves` rows, `patch_decisions` rows, the `PATCH` decisions (a patch agent call each) and the `PATCHED` ones. The three decision tables are upsert tables (D-076), so their totals count the latest decision on each window, ticket or finding, not agent calls: an agent `INSERT` started again without a reset overwrites its decisions, and `uv run reset`'s tombstones take them back to zero. |
