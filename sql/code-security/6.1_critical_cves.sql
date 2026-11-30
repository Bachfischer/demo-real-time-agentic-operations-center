-- 6.1 Section 6, "A third architecture: code security incidents": route the critical findings.
-- A scanner reports CVEs in River Shop's repositories: about 4 findings a minute, each one CVE
-- in one repository with its CVSS score, into `cve_scans`. Flink keeps the critical ones, 9.0
-- and above (CVSS's own "Critical" band): this INSERT copies them into `critical_cves`, so only
-- they reach the security agent and its model calls. The other findings stay in cve_scans,
-- and nothing further is done with them.
-- A critical score is not always a real risk: the package may be a dev dependency only, the
-- repository archived, or the vulnerable code never called. The security agent (6.3) reads
-- the scanner's sentence about where the package sits, and only then, for a real risk, calls
-- the external patch agent of 6.2.
-- `critical_cves` already exists: the platform team's Terraform created it with the same nine
-- columns (sql/code-security/sink_critical_cves.sql), so this one statement is all you write.
-- The columns are named rather than `SELECT *`, to show that a finding moves as it is (the
-- INSERT is positional).
-- Reads cve_scans from the earliest offset, the table's default, so it replays the findings
-- ops-sim has written (up to 24 hours). The filter is cheap; the security agent reads
-- critical_cves from the earliest offset too (D-071), so every replayed critical finding costs
-- a model call, and a PATCH a call to the patch agent.
-- Running it twice copies every finding twice. To start clean, run
-- `uv run reset --use-case code-security`, then run this INSERT again. It also drops the
-- agent, the tool and the connection (in a shared environment the connection stays), so create
-- them again (6.2, 6.3) before 6.4's INSERT.
INSERT INTO `critical_cves`
SELECT `event_time`, `finding_id`, `repository`, `cve_id`, `package`, `installed_version`,
  `fixed_version`, `cvss_score`, `finding`
FROM `cve_scans`
WHERE `cvss_score` >= 9.0;
