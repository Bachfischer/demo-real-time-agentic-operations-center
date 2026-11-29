"""The scan clock: CVE scan findings for River Shop's repositories and their answer key (D-070).

A scanner reports findings, each one CVE in one repository. Each 1-second tick draws
Poisson(1/15) findings, about 4 a minute, from the first tick on. For each one, in this order:
- whether it is critical: 30 %;
- for a critical one, its expected action, `PATCH` or `DISMISS` with equal odds, and for a
  `DISMISS` its reason, one of the three with equal odds;
- a template of that category, and its advisory, repository and other placeholders
  (`opsgen/finding_templates.py`);
- its CVSS score, one decimal: 9.0 to 10.0 when critical, else 4.0 to 8.9.

So about 1.2 critical findings a minute, 0.6 of them `PATCH` (a call to the patch agent).

The clock draws from its own generator, `Random(seed + 4)`, and nothing else draws from it, so
findings never move another service's schedule or checkout's tickets for a seed. Ids are
`SCAN-000001`, `SCAN-000002`, ...: one counter, in the generator state file (D-046), so a
restart never reuses an id.

Each finding is a `cve_scans` record: what the scanner said. A critical one also gets an
`answer_key` record on the same tick (`CRITICAL_FINDING`, with PATCH or DISMISS, under the
service name `code-security`), which the agents never read (D-076). One that isn't critical
gets none, as its score in `cve_scans` already shows. The clock still keeps every finding's
expected action, for ops-sim's console line and its `--simulate` counts.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import NamedTuple

from opsgen.distributions import poisson
from opsgen.finding_templates import DISMISS, DISMISS_REASONS, PATCH, TEMPLATES, FindingTemplate, fill
from opsgen.groundtruth import answer_key_record

RATE = 1 / 15  # findings a second, the Poisson mean of each tick
CRITICAL_SHARE = 0.30
PATCH_SHARE = 0.5  # of the critical ones; the rest are DISMISS
CRITICAL_SCORES = (90, 100)  # tenths, both ends included: CVSS 9.0 to 10.0
ORDINARY_SCORES = (40, 89)  # CVSS 4.0 to 8.9
FIRST_NUMBER = 1  # the number of the first finding on a fresh start
ID_FORMAT = "SCAN-{:06d}"
# A finding's service_name and anomaly_type in answer_key (D-076). code-security is not a River
# Shop service: it is the key the code security use case is scored under.
SERVICE = "code-security"
ANOMALY_TYPE = "CRITICAL_FINDING"


class NewFinding(NamedTuple):
    """One finding as the simulator draws it: its scan, the `cve_scans` record, and what it
    calls for. The truth stays here, never read back from a published record, because only a
    critical finding publishes it (D-076)."""

    scan: dict
    expected_action: str | None  # PATCH | DISMISS for a critical finding, None for an ordinary one

    @property
    def answer_key(self) -> dict | None:
        """Its `answer_key` record, on the finding's own tick: a critical finding's expected
        action, keyed by its finding id. None for an ordinary one, which publishes nothing."""
        if self.expected_action is None:
            return None
        return answer_key_record(
            event_time=self.scan["event_time"],
            trace_id=self.scan["finding_id"],
            service_name=SERVICE,
            anomaly_type=ANOMALY_TYPE,
            expected_action=self.expected_action,
            started_at=self.scan["event_time"],
        )


def _by_category() -> dict[tuple[str | None, str | None], tuple[FindingTemplate, ...]]:
    out: dict[tuple[str | None, str | None], list[FindingTemplate]] = {}
    for t in TEMPLATES:
        out.setdefault((t.expected_action, t.dismiss_reason), []).append(t)
    return {k: tuple(v) for k, v in out.items()}


TEMPLATES_BY_CATEGORY = _by_category()


@dataclass
class ScanClock:
    """When findings arrive, and what they are. `tick(event_time_ms)` returns the findings
    reported on that tick. `next_number` is the next id's number; `on` is False with
    `--no-incidents`, and the clock then produces nothing and draws nothing."""

    rng: random.Random
    next_number: int = FIRST_NUMBER
    on: bool = True

    def tick(self, event_time_ms: int) -> list[NewFinding]:
        if not self.on:
            return []
        return [self._finding(event_time_ms) for _ in range(poisson(RATE, self.rng))]

    def _finding(self, event_time_ms: int) -> NewFinding:
        rng = self.rng
        action = reason = None
        if rng.random() < CRITICAL_SHARE:
            action = PATCH if rng.random() < PATCH_SHARE else DISMISS
            reason = rng.choice(DISMISS_REASONS) if action == DISMISS else None
        template = rng.choice(TEMPLATES_BY_CATEGORY[(action, reason)])
        filled = fill(template, rng)
        score = rng.randint(*(CRITICAL_SCORES if template.critical else ORDINARY_SCORES)) / 10
        finding_id = ID_FORMAT.format(self.next_number)
        self.next_number += 1
        scan = {
            "event_time": event_time_ms,
            "finding_id": finding_id,
            "repository": filled["repository"],
            "cve_id": filled["cve_id"],
            "package": filled["package"],
            "installed_version": filled["installed_version"],
            "fixed_version": filled["fixed_version"],
            "cvss_score": score,
            "finding": filled["finding"],
        }
        return NewFinding(scan, action)
