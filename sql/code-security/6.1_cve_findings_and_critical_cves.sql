-- 6.1 Section 6, "A third architecture: code security incidents": deduplicate, then route the critical findings.
-- A scanner reports CVEs in River Shop's repositories into `cve_scans`: each report is one CVE
-- in one package in one repository, with its CVSS score. A real scanner reports a finding again
-- on every scan until it is fixed, and so does this one: about 4 new findings a minute, each
-- reported again 1 to 3 times within 10 minutes, word for word but for a new finding_id and
-- event_time, so about 12 reports a minute. Every report that reached the security agent would
-- be another model call, and for a PATCH another patch of the same package. So 6.1 is two
-- statements: the first keeps the first report of each finding in `cve_findings`, and the
-- second copies the critical ones out of it into `critical_cves`. Each finding then costs one
-- agent call and at most one patch.
-- A finding is (repository, cve_id, package), never cve_id alone: the same CVE has a different
-- right answer in each repository, PATCH in payments, where the vulnerable code runs, DISMISS
-- in web-gateway, where nothing calls it. Keeping one report per CVE would lose the second
-- decision. package adds nothing here, where a CVE names one package; a real scanner can find
-- one CVE in several packages of the same repository.
-- The first statement is a deduplication: ROW_NUMBER numbers each finding's reports by
-- event_time, and only the first is kept. Confluent Cloud runs it insert-only, so it can write
-- the append-only `cve_findings`, because all three of its conditions hold: cve_scans is
-- append-only, the rows are ordered ASC by a time attribute (event_time, which carries
-- cve_scans' watermark), and mini-batch is off. Insert-only has a price: Flink writes each
-- first report only once the watermark passes its event_time, when a report at least 5 s
-- later arrives, about 10 s at 12 reports a minute. The outer SELECT names the nine columns,
-- which leaves `rn` out.
-- It remembers every finding it has seen, for as long as it runs (no state time-to-live). The
-- findings are few, and a forgotten one would let its next report through as a new finding.
-- The second statement keeps the critical findings, 9.0 and above (CVSS's own "Critical"
-- band), so only they reach the security agent and its model calls. The other findings stay
-- in cve_findings, and nothing further is done with them. It adds no wait of its own.
-- A critical score is not always a real risk: the package may be a dev dependency only, the
-- repository archived, or the vulnerable code never called. The security agent (6.3) reads
-- the scanner's sentence about where the package sits, and only then, for a real risk, calls
-- the external patch agent of 6.2.
-- Run the two statements in order, one at a time: the deduplication, then the filter.
-- `cve_findings` and `critical_cves` already exist: the platform team's Terraform created them
-- with cve_scans' nine columns (sql/code-security/sink_cve_findings.sql and
-- sink_critical_cves.sql), so these two statements are all you write. The columns are named
-- rather than `SELECT *`, to show that a finding moves as it is (an INSERT is positional).
-- Both read from the earliest offset, their tables' default: the first replays the reports
-- ops-sim has written (up to 24 hours), the second every finding the first has kept. Neither
-- calls a model; the security agent reads critical_cves from the earliest offset too (D-071), so
-- every replayed critical finding costs a model call, and a PATCH a call to the patch agent.
-- Running them twice copies every finding twice. To start clean, run
-- `uv run reset --use-case code-security`, then both statements again. It also drops the
-- agent, the tool and the connection, so create them again (6.2, 6.3) before 6.4's INSERT.
INSERT INTO `cve_findings`
SELECT `event_time`, `finding_id`, `repository`, `cve_id`, `package`, `installed_version`,
  `fixed_version`, `cvss_score`, `finding`
FROM (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY `repository`, `cve_id`, `package`
      ORDER BY `event_time` ASC
    ) AS `rn`
  FROM `cve_scans`
)
WHERE `rn` = 1;

INSERT INTO `critical_cves`
SELECT `event_time`, `finding_id`, `repository`, `cve_id`, `package`, `installed_version`,
  `fixed_version`, `cvss_score`, `finding`
FROM `cve_findings`
WHERE `cvss_score` >= 9.0;
