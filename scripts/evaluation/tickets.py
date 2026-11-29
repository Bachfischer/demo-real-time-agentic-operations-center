"""Score the ticket pipeline (D-068): `p1_tickets` (lab 5.1), `ticket_triage` (lab 5.2) and
`ticket_decisions` (lab 5.3), against the tickets the generator filed (`support_tickets`) and its
answer key, the `checkout` records of `answer_key` (D-076; until then `ticket_answer_key`, which
held every ticket). D-068 had the responder write into `remediation_decisions` next to the metric
agents; D-073 gave it its own table, shaped by its input (the ticket, then the decision), so no
reader has to tell a ticket row from a window row any more.

Pure functions over plain data, so they're unit-tested offline. The definitions are:

- **True severity.** HIGH when the answer key holds a record for the ticket, LOW when it
  holds none (D-076): the answer key lists the anomalies only, so a record's absence is what
  says a ticket is LOW. The generator writes the record on the ticket's own tick, so its absence
  is reliable within a second, and the default range leaves out the last 100 s anyway.
- **Scored tickets.** The P1 tickets, by the priority they were filed with, created in the
  scored range (the metric half's). Until D-076 a ticket also had to be found in the answer key,
  which then held every ticket; now that it holds the HIGH ones only, a P1 ticket with no record
  is scored as LOW, and that is how the classifier is judged on the LOW tickets.
- **Verdict.** The `severity` of the ticket's first `ticket_triage` record: HIGH, LOW or
  INVALID. A ticket with no triage record written by the end of the range plus 30 s is
  **never classified**, which usually means the 5.2 INSERT isn't running; a record read
  without a Kafka timestamp always counts. A verdict is right when it equals the true severity,
  so INVALID and never classified count as wrong. Classifier accuracy = right verdicts /
  scored tickets.
- **Answers.** A ticket's answer is its `ticket_decisions` row. The table is an upsert table
  keyed by `(event_time, ticket_id)` (D-076), and `evaluate` hands over its rows after upsert
  semantics, so a ticket has one row: the latest value written for it. A 5.3 INSERT started
  again without `uv run reset` replays `ticket_triage` from the earliest offset (D-071) and
  overwrites the first answer instead of adding a second; a reset's tombstone takes the answer
  away until the replay writes it again. The responder's timing comes from that row's Kafka
  timestamp. For really-HIGH tickets classified HIGH: answered or not, and right when the action
  is the expected one (INVALID covers a failed call or an action outside the three). Responder
  accuracy = right actions / answered.
  - An answer to a really-LOW ticket called HIGH (a classifier false alarm) is **unexpected**,
    and not scored against the responder.
  - An answer to a ticket with no HIGH verdict is a **routing error**: the 5.3 INSERT reads
    HIGH rows only.
  - Nothing else is checked on a row. `ticket_decisions` has one writer and no agent, trigger
    or target column (D-073), so unlike a `remediation_decisions` row it cannot name the wrong
    agent or carry a stray target, and the misrouted and bad-target checks D-068 needed went
    with the shared table.
- **Filter leaks.** P2 or P3 tickets created in the range that are in `p1_tickets` or
  `ticket_triage`.
- **Timing.** The medians of ticket `event_time` → its triage record's Kafka timestamp, and of
  that → its `ticket_decisions` record's Kafka timestamp, the moment the responder answered:
  the table keeps create-time timestamps, and the ops wall reads them the same way.
- **Acceptance.** The classifier at least 95 %, the responder at least 95 %, no leaks. With no
  scored ticket, all three report NO_DATA instead of failing; the responder also reports
  NO_DATA until it has answered.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from statistics import median

from opsgen.services import TICKET_SERVICES
from scripts.common.topic_reader import KAFKA_TIMESTAMP, epoch_seconds
from scripts.evaluation.decisions import INVALID, INVESTIGATE_UPSTREAM, ROLLBACK
from scripts.evaluation.detection import NO_DATA, UNLOGGED_TAIL_SECONDS

# The tables labs 5.1, 5.2 and 5.3 write.
P1_TICKETS = "p1_tickets"
TICKET_TRIAGE = "ticket_triage"
TICKET_DECISIONS = "ticket_decisions"  # D-073
TICKET_RESPONDER = "ticket_responder"  # lab 5.3's agent (D-068); ticket_decisions has no agent_name
# The responder's actions (D-068): the section 4 vocabulary's ROLLBACK and INVESTIGATE_UPSTREAM,
# and SCALE_OUT, which no metric agent offers since the surges were retired. They sit here, with
# the table they are written to, since D-073 took them out of remediation_decisions.
SCALE_OUT = "SCALE_OUT"
RESPONDER_ACTIONS = (ROLLBACK, SCALE_OUT, INVESTIGATE_UPSTREAM)
HIGH = "HIGH"
LOW = "LOW"
# A verdict counts when it was written by the end of the span plus this grace.
CLASSIFY_GRACE_SECONDS = 30.0
CLASSIFIER_TARGET = 0.95
RESPONDER_TARGET = 0.95
PASS = "PASS"
FAIL = "FAIL"


@dataclass(frozen=True)
class Ticket:
    """A `support_tickets` or `p1_tickets` row."""

    ticket_id: str
    event_time: float
    priority: str
    subject: str | None = None

    @classmethod
    def from_record(cls, rec: dict) -> Ticket:
        return cls(
            ticket_id=rec["ticket_id"],
            event_time=epoch_seconds(rec["event_time"]),
            priority=_text(rec.get("priority")),
            subject=rec.get("subject"),
        )


@dataclass(frozen=True)
class AnswerKey:
    """A ticket's `answer_key` record (D-076): the ticket is really HIGH, and this is the action
    it calls for. There is no LOW record; a ticket without one is LOW."""

    ticket_id: str
    expected_action: str | None = None

    @classmethod
    def from_record(cls, rec: dict) -> AnswerKey:
        """The topic names its columns for every use case, so the ticket id is its `trace_id`."""
        return cls(ticket_id=rec["trace_id"], expected_action=_text(rec.get("expected_action")) or None)


def answer_keys_from_records(records: Iterable[dict]) -> list[AnswerKey]:
    """The truly HIGH tickets in a set of `answer_key` records (D-076), read from the topic or
    from a `--dump-answer-key` file: the records of the ticket service, checkout. The others
    are incidents and findings. The service tells them apart, not the id: a ServiceNow ticket id
    shares the INC prefix with an incident id. The services come from ops-sim, which writes the
    records, as on the ops wall."""
    return [AnswerKey.from_record(r) for r in records if r.get("service_name") in TICKET_SERVICES and r.get("trace_id")]


@dataclass(frozen=True)
class Triage:
    """A `ticket_triage` row: the classifier's verdict on one P1 ticket."""

    ticket_id: str
    event_time: float
    priority: str
    severity: str
    reason: str | None = None
    raw_response: str | None = None
    written_at: float | None = None  # the record's Kafka timestamp, when it was read with one

    @classmethod
    def from_record(cls, rec: dict) -> Triage:
        return cls(
            ticket_id=rec["ticket_id"],
            event_time=epoch_seconds(rec["event_time"]),
            priority=_text(rec.get("priority")),
            severity=_text(rec.get("severity")).upper() or INVALID,
            reason=rec.get("reason"),
            raw_response=rec.get("raw_response"),
            written_at=epoch_seconds(rec.get(KAFKA_TIMESTAMP)),
        )


@dataclass(frozen=True)
class TicketDecision:
    """A `ticket_decisions` row (D-073): the ticket as `ticket_triage` had it, then the
    responder's answer. Not a `DecisionRow`, whose `from_record` needs the window and the service
    a ticket decision doesn't have. The action is never null in the table; one read as null or
    blank counts as INVALID, as it does on the ops wall."""

    ticket_id: str
    event_time: float  # when the ticket was created, copied from ticket_triage
    action: str
    source: str | None = None
    subject: str | None = None
    reason: str | None = None
    raw_response: str | None = None
    written_at: float | None = None  # the record's Kafka timestamp, when the responder answered

    @classmethod
    def from_record(cls, rec: dict) -> TicketDecision:
        return cls(
            ticket_id=rec["ticket_id"],
            event_time=epoch_seconds(rec["event_time"]),
            action=_text(rec.get("action")).upper() or INVALID,
            source=rec.get("source"),
            subject=rec.get("subject"),
            reason=rec.get("reason"),
            raw_response=rec.get("raw_response"),
            written_at=epoch_seconds(rec.get(KAFKA_TIMESTAMP)),
        )


def _text(v: str | None) -> str:
    return v.strip() if isinstance(v, str) else ""


@dataclass
class TicketTables:
    """The ticket tables, parsed: what the generator filed (`support_tickets`), its answer key
    (the `checkout` records of `answer_key`, D-076), and what labs 5.1 (`p1_tickets`), 5.2
    (`ticket_triage`) and 5.3 (`ticket_decisions`) wrote."""

    tickets: list[Ticket]
    answer_keys: list[AnswerKey]  # the truly HIGH tickets only; every other ticket is LOW
    p1_rows: list[Ticket]
    triage: list[Triage]
    decisions: list[TicketDecision]


def default_range(tickets: list[Ticket], minutes: float) -> tuple[float, float]:
    """The last `minutes` of tickets, ending UNLOGGED_TAIL_SECONDS before the newest one: the
    metric half's rule, for a run that has no metric rows."""
    to = max(t.event_time for t in tickets) - UNLOGGED_TAIL_SECONDS
    return to - minutes * 60.0, to


@dataclass
class TicketResult:
    ticket: Ticket
    answer_key: AnswerKey | None  # None for a really-LOW ticket, which has no record (D-076)
    triage: Triage | None = None
    decision: TicketDecision | None = None  # the responder's answer: the ticket's ticket_decisions row

    @property
    def truth(self) -> str:
        """The true severity: HIGH with an answer-key record, LOW without one (D-076)."""
        return LOW if self.answer_key is None else HIGH

    @property
    def expected_action(self) -> str | None:
        return None if self.answer_key is None else self.answer_key.expected_action

    @property
    def verdict(self) -> str | None:
        """HIGH, LOW or INVALID; None when the ticket was never classified."""
        return self.triage.severity if self.triage is not None else None

    @property
    def classified_right(self) -> bool:
        return self.verdict == self.truth

    @property
    def to_answer(self) -> bool:
        """Really HIGH and classified HIGH: the responder should answer it."""
        return self.truth == HIGH and self.verdict == HIGH

    @property
    def answered_right(self) -> bool:
        return self.decision is not None and self.decision.action == self.expected_action


@dataclass
class TicketReport:
    range_from: float
    range_to: float
    results: list[TicketResult] = field(default_factory=list)
    unexpected: list[TicketDecision] = field(default_factory=list)  # answers to really-LOW tickets called HIGH
    routing_errors: list[TicketDecision] = field(default_factory=list)  # answers to tickets with no HIGH verdict
    leaks: list[tuple[str, str, str]] = field(default_factory=list)  # (table, ticket_id, priority)

    @property
    def matrix(self) -> Counter:
        """(true severity, verdict) counts; the verdict is None for never classified."""
        return Counter((r.truth, r.verdict) for r in self.results)

    @property
    def classified_right(self) -> int:
        return sum(r.classified_right for r in self.results)

    @property
    def invalid(self) -> int:
        return sum(r.verdict == INVALID for r in self.results)

    @property
    def never_classified(self) -> int:
        return sum(r.verdict is None for r in self.results)

    @property
    def classifier_accuracy(self) -> float | None:
        return self.classified_right / len(self.results) if self.results else None

    @property
    def to_answer(self) -> list[TicketResult]:
        return [r for r in self.results if r.to_answer]

    @property
    def answered(self) -> list[TicketResult]:
        return [r for r in self.to_answer if r.decision is not None]

    @property
    def right_actions(self) -> int:
        return sum(r.answered_right for r in self.answered)

    @property
    def invalid_actions(self) -> int:
        return sum(r.decision.action not in RESPONDER_ACTIONS for r in self.answered)

    @property
    def responder_accuracy(self) -> float | None:
        return self.right_actions / len(self.answered) if self.answered else None

    @property
    def median_to_verdict(self) -> float | None:
        """Ticket `event_time` → the triage record's Kafka timestamp."""
        return _median([r.triage.written_at - r.ticket.event_time for r in self.results
                        if r.triage is not None and r.triage.written_at is not None])  # fmt: skip

    @property
    def median_to_action(self) -> float | None:
        """The triage record's Kafka timestamp → the decision's."""
        return _median([r.decision.written_at - r.triage.written_at for r in self.results
                        if r.triage is not None and r.decision is not None
                        and r.triage.written_at is not None and r.decision.written_at is not None])  # fmt: skip

    @property
    def classifier_status(self) -> str:
        return _status(self.classifier_accuracy, CLASSIFIER_TARGET)

    @property
    def responder_status(self) -> str:
        return NO_DATA if not self.results else _status(self.responder_accuracy, RESPONDER_TARGET)

    @property
    def leaks_status(self) -> str:
        return NO_DATA if not self.results else FAIL if self.leaks else PASS


def _status(share: float | None, target: float) -> str:
    return NO_DATA if share is None else PASS if share >= target else FAIL


def _median(values: list[float]) -> float | None:
    return median(values) if values else None


def score_tickets(tables: TicketTables, range_from: float, range_to: float) -> TicketReport:
    """Score the P1 tickets created in `[range_from, range_to)`, and the answers to them."""
    tickets, triage = tables.tickets, tables.triage
    keys = {k.ticket_id: k for k in tables.answer_keys}
    cutoff = range_to + CLASSIFY_GRACE_SECONDS
    verdicts: dict[str, Triage] = {}  # what the classifier said in time, for the classification
    any_verdict: dict[str, Triage] = {}  # what the responder's INSERT could have seen, for its routing
    for t in triage:
        any_verdict.setdefault(t.ticket_id, t)
        if t.written_at is None or t.written_at <= cutoff:
            verdicts.setdefault(t.ticket_id, t)
    in_span = {t.ticket_id for t in tickets if range_from <= t.event_time < range_to}
    # One row per ticket after upsert semantics (D-076), listed in the order they were written. Rows
    # that repeat a ticket can only come from a dump made before D-076: the latest written wins, as
    # upsert would have it.
    scoped = sorted((d for d in tables.decisions if d.ticket_id in in_span), key=_written)
    answers = {d.ticket_id: d for d in scoped}
    rep = TicketReport(range_from, range_to)
    rep.leaks = _leaks(tickets, tables.p1_rows, triage, range_from, range_to)
    for tid, d in answers.items():
        verdict = any_verdict.get(tid)
        if verdict is None or verdict.severity != HIGH:
            rep.routing_errors.append(d)
        elif tid not in keys:  # really LOW: the answer key has no record for it (D-076)
            rep.unexpected.append(d)
    for t in sorted(tickets, key=lambda t: t.event_time):
        if t.priority != "P1" or not (range_from <= t.event_time < range_to):
            continue
        tid = t.ticket_id
        rep.results.append(TicketResult(t, keys.get(tid), verdicts.get(tid), answers.get(tid)))
    return rep


def _leaks(
    tickets: list[Ticket], p1_rows: list[Ticket], triage: list[Triage], range_from: float, range_to: float
) -> list[tuple[str, str, str]]:
    """P2 and P3 tickets created in the span that got past lab 5.1's filter. The priority is
    the one the ticket was filed with, or the row's own copy for a ticket not read."""
    filed = {t.ticket_id: t.priority for t in tickets}
    out: list[tuple[str, str, str]] = []
    for table, rows in ((P1_TICKETS, p1_rows), (TICKET_TRIAGE, triage)):
        for r in sorted(rows, key=lambda r: r.event_time):
            priority = filed.get(r.ticket_id, r.priority)
            leak = (table, r.ticket_id, priority)
            if priority != "P1" and range_from <= r.event_time < range_to and leak not in out:
                out.append(leak)
    return out


def _written(d: TicketDecision) -> float:
    """Order a ticket's answers by when they were written (file order without timestamps)."""
    return d.written_at if d.written_at is not None else 0.0
