"""evaluate's ticket scoring (D-068): the classifier's verdicts against the answer key, the
responder's actions, filter leaks and the two hops' times. The responder's answers are
`ticket_decisions` rows, its own table since D-073. The answer key is the checkout records of
`answer_key`, which holds the truly HIGH tickets only: a ticket without a record is LOW (D-076)."""

import pytest

from scripts.common.topic_reader import iso
from scripts.evaluation.decisions import INVALID, INVESTIGATE_UPSTREAM, ROLLBACK
from scripts.evaluation.tickets import (
    SCALE_OUT,
    AnswerKey,
    Ticket,
    TicketDecision,
    TicketTables,
    Triage,
    answer_keys_from_records,
    score_tickets,
)

T0 = 1_800_000_000.0
HIGH, LOW = "HIGH", "LOW"


def _id(n: int) -> str:
    return f"ZD-{48215 + n}"


def _ticket(n: int, priority: str = "P1") -> Ticket:
    return Ticket(ticket_id=_id(n), event_time=T0 + 10 * n, priority=priority, subject=f"subject {n}")


def _truth(n: int, severity: str, action: str | None = None) -> list[AnswerKey]:
    """Ticket n's answer key: one record for a HIGH ticket, none for a LOW one (D-076)."""
    return [AnswerKey(ticket_id=_id(n), expected_action=action)] if severity == HIGH else []


def _triage(n: int, severity: str, after: float | None = 4.0, priority: str = "P1") -> Triage:
    at = None if after is None else T0 + 10 * n + after
    return Triage(ticket_id=_id(n), event_time=T0 + 10 * n, priority=priority, severity=severity,
                  reason=f"reason {n}", raw_response=f"Severity: {severity}", written_at=at)  # fmt: skip


def _answer(n: int, action: str, after: float | None = 10.0) -> TicketDecision:
    at = None if after is None else T0 + 10 * n + after
    return TicketDecision(ticket_id=_id(n), event_time=T0 + 10 * n, action=action, source="ZENDESK",
                          subject=f"subject {n}", written_at=at)  # fmt: skip


def _score(cases, extra_tickets=(), p1=(), triage=(), decisions=(), frm=T0, to=T0 + 10_000):
    """One P1 ticket per case, numbered from 0: (true severity, verdict or None for never
    classified[, expected action[, the responder's action]])."""
    tickets, keys, rows, answers = list(extra_tickets), [], list(triage), list(decisions)
    for n, case in enumerate(cases):
        truth, verdict, expected, action = (*case, None, None)[:4]
        tickets.append(_ticket(n))
        keys += _truth(n, truth, expected)
        if verdict is not None:
            rows.append(_triage(n, verdict))
        if action is not None:
            answers.append(_answer(n, action))
    p1_rows = [t for t in tickets if t.priority == "P1"] + list(p1)
    return score_tickets(TicketTables(tickets, keys, p1_rows, rows, answers), frm, to)


# --- classification --------------------------------------------------------------------


def test_the_two_by_two_counts_true_severity_against_the_verdict():
    rep = _score([(HIGH, HIGH), (HIGH, HIGH), (HIGH, LOW), (LOW, LOW), (LOW, LOW), (LOW, LOW), (LOW, HIGH)])
    assert rep.matrix[(HIGH, HIGH)] == 2
    assert rep.matrix[(HIGH, LOW)] == 1
    assert rep.matrix[(LOW, HIGH)] == 1
    assert rep.matrix[(LOW, LOW)] == 3
    assert (rep.classified_right, len(rep.results)) == (5, 7)


def test_a_p1_ticket_with_no_answer_key_record_is_scored_as_low():
    """D-076: the answer key holds the HIGH tickets only. A P1 ticket in range with no record is
    still scored, as LOW, which is how the classifier is judged on the LOW tickets."""
    tickets = [_ticket(0), _ticket(1), _ticket(2)]
    rep = score_tickets(
        TicketTables(tickets, _truth(1, HIGH, ROLLBACK), tickets, [_triage(0, LOW), _triage(1, HIGH)], []),
        T0, T0 + 10_000,
    )  # fmt: skip
    assert [(r.ticket.ticket_id, r.truth, r.verdict) for r in rep.results] == [
        (_id(0), LOW, LOW), (_id(1), HIGH, HIGH), (_id(2), LOW, None),
    ]  # fmt: skip
    assert rep.results[1].expected_action == ROLLBACK and rep.results[0].expected_action is None
    assert rep.classified_right == 2
    no_key = score_tickets(TicketTables(tickets, [], tickets, [_triage(n, LOW) for n in range(3)], []), T0, T0 + 10_000)
    assert no_key.classifier_accuracy == 1.0  # no HIGH ticket at all: every ticket is LOW, and right


def test_the_answer_key_for_tickets_is_its_checkout_records():
    """D-076: one topic for every use case. A ServiceNow ticket's id shares the INC prefix with an
    incident's, so the service, not the id, says a record is a ticket's. Records written the way
    ops-sim writes them."""
    from opsgen.findings import SERVICE as FINDING_SERVICE
    from opsgen.groundtruth import answer_key_record
    from opsgen.tickets import ANOMALY_TYPE, SERVICE, NewTicket

    ms = int(T0 * 1000)
    high = NewTicket({"event_time": ms, "ticket_id": "INC0041872", "source": "SERVICENOW", "service_name": SERVICE,
                      "priority": "P1", "subject": "s", "description": "d"}, HIGH, SCALE_OUT)  # fmt: skip
    low = NewTicket({**high.ticket, "ticket_id": "ZD-48215"}, LOW, None)
    incident = answer_key_record(event_time=ms, trace_id="INC0041872", service_name="payments",
                                 anomaly_type="BAD_DEPLOY", expected_action=ROLLBACK, started_at=ms,
                                 expected_trigger="LATENCY_HIGH", deadline=ms + 35_000)  # fmt: skip
    finding = answer_key_record(event_time=ms, trace_id="SCAN-000123", service_name=FINDING_SERVICE,
                                anomaly_type="CRITICAL_FINDING", expected_action="PATCH", started_at=ms)  # fmt: skip
    assert low.answer_key is None and high.answer_key["anomaly_type"] == ANOMALY_TYPE
    keys = answer_keys_from_records([incident, finding, high.answer_key, {**incident, "ended_at": ms + 20_000}])
    assert keys == [AnswerKey(ticket_id="INC0041872", expected_action=SCALE_OUT)]


def test_invalid_and_never_classified_count_as_wrong():
    rep = _score([(HIGH, HIGH), (LOW, LOW), (HIGH, "INVALID"), (LOW, None)])
    assert rep.invalid == 1 and rep.never_classified == 1
    assert rep.matrix[(HIGH, "INVALID")] == 1 and rep.matrix[(LOW, None)] == 1
    # never classified is no verdict at all: a verdict is HIGH, LOW or INVALID
    assert [r.verdict for r in rep.results] == [HIGH, LOW, "INVALID", None]
    assert rep.classifier_accuracy == 0.5


def test_a_verdict_written_more_than_30_s_after_the_span_ends_is_never_classified():
    to = T0 + 100  # tickets 0..9 are in the span
    late, on_time = _triage(9, LOW, after=41.0), _triage(8, LOW, after=50.0)  # 131 s and 130 s
    rep = _score([(LOW, None)] * 10, triage=[late, on_time], to=to)
    assert len(rep.results) == 10
    assert [r.ticket.ticket_id for r in rep.results if r.verdict is None] == [_id(n) for n in range(8)] + [_id(9)]
    unstamped = _score([(LOW, None)], triage=[_triage(0, LOW, after=None)], to=T0 + 5)
    assert unstamped.never_classified == 0  # no Kafka timestamp to judge it by: it counts


# --- response ----------------------------------------------------------------------------


def test_response_accuracy_is_right_actions_over_answered_high_tickets():
    rep = _score([
        (HIGH, HIGH, ROLLBACK, ROLLBACK),
        (HIGH, HIGH, SCALE_OUT, SCALE_OUT),
        (HIGH, HIGH, INVESTIGATE_UPSTREAM, ROLLBACK),
        (HIGH, HIGH, SCALE_OUT, INVALID),
        (HIGH, HIGH, ROLLBACK),  # not answered (yet)
        (HIGH, LOW, ROLLBACK),  # the classifier missed it: nothing to answer
    ])  # fmt: skip
    assert len(rep.to_answer) == 5
    assert len(rep.answered) == 4
    assert rep.right_actions == 2 and rep.invalid_actions == 1
    assert rep.responder_accuracy == 0.5


def test_a_tickets_answer_is_its_row_and_its_timing_that_rows_kafka_timestamp():
    """D-076: ticket_decisions is an upsert table keyed by (event_time, ticket_id), read with upsert
    semantics, so a ticket has one row: the latest value written for it (the upsert tests at the
    end read one from records). Its Kafka timestamp is when the responder answered."""
    rep = _score([(HIGH, HIGH, ROLLBACK)], decisions=[_answer(0, ROLLBACK, after=30.0)])
    assert rep.results[0].decision.action == ROLLBACK and rep.right_actions == 1
    assert rep.median_to_action == 26.0  # the verdict 4 s after the ticket, the answer 30 s after it


def test_were_a_ticket_to_have_two_rows_the_latest_written_would_count():
    """Only a dump made before D-076 holds two rows for one ticket. The latest written wins, as
    upsert would have it, whatever order they were read in; file order without timestamps."""
    second, first = _answer(0, SCALE_OUT, after=30.0), _answer(0, ROLLBACK, after=8.0)
    assert _score([(HIGH, HIGH, ROLLBACK)], decisions=[second, first]).results[0].decision == second
    unstamped = [_answer(0, SCALE_OUT, after=None), _answer(0, ROLLBACK, after=None)]
    assert _score([(HIGH, HIGH, ROLLBACK)], decisions=unstamped).results[0].decision == unstamped[1]


def test_from_record_reads_a_ticket_decisions_row_and_its_kafka_timestamp():
    """The table's seven columns (D-073) and the time the record was written, which is when the
    responder answered. The table never holds a null action; one read as null counts as INVALID,
    as on the ops wall."""
    d = TicketDecision.from_record({
        "event_time": "2027-01-15T12:00:03.000Z", "ticket_id": "ZD-48215", "source": "ZENDESK",
        "subject": "Checkout is down", "action": " scale_out ", "reason": "Sale traffic.",
        "raw_response": "Action: SCALE_OUT\nReason: Sale traffic.", "kafka_timestamp": "2027-01-15T12:00:12.500Z",
    })  # fmt: skip
    assert (d.ticket_id, d.source, d.subject, d.action, d.reason) == (
        "ZD-48215", "ZENDESK", "Checkout is down", SCALE_OUT, "Sale traffic.",
    )  # fmt: skip
    assert d.written_at - d.event_time == 9.5
    bare = TicketDecision.from_record({"event_time": "2027-01-15T12:00:03Z", "ticket_id": "ZD-48216", "action": None})
    assert bare.action == INVALID and bare.written_at is None  # and read without a Kafka timestamp


def test_an_answer_to_a_really_low_ticket_called_high_is_unexpected_not_scored():
    rep = _score([(LOW, HIGH, None, SCALE_OUT), (HIGH, HIGH, ROLLBACK, ROLLBACK)])
    assert [d.ticket_id for d in rep.unexpected] == [_id(0)]
    assert len(rep.answered) == 1 and rep.responder_accuracy == 1.0
    assert rep.routing_errors == []


def test_an_answer_to_a_ticket_with_no_high_verdict_is_a_routing_error():
    rep = _score([
        (HIGH, LOW, ROLLBACK, ROLLBACK),  # the 5.3 INSERT answered a LOW verdict
        (LOW, LOW, None, SCALE_OUT),
        (HIGH, None, SCALE_OUT, SCALE_OUT),  # never classified, yet answered
        (HIGH, HIGH, ROLLBACK, ROLLBACK),
    ])  # fmt: skip
    assert [d.ticket_id for d in rep.routing_errors] == [_id(0), _id(1), _id(2)]
    assert rep.unexpected == []
    assert len(rep.answered) == 1


# --- filter leaks ---------------------------------------------------------------------------


def test_p2_and_p3_tickets_in_p1_tickets_or_ticket_triage_are_leaks():
    p2, p3, late_p2 = _ticket(50, "P2"), _ticket(51, "P3"), _ticket(2000, "P2")
    rep = _score(
        [(LOW, LOW)],
        extra_tickets=[p2, p3, late_p2, _ticket(52, "P3")],
        p1=[p2, late_p2],
        triage=[_triage(51, LOW, priority="P3"), _triage(2000, LOW, priority="P2")],
    )
    assert rep.leaks == [("p1_tickets", _id(50), "P2"), ("ticket_triage", _id(51), "P3")]
    assert len(rep.results) == 1  # a leaked ticket is not scored as a P1


def test_no_leaks_when_only_p1_tickets_pass_the_filter():
    assert _score([(LOW, LOW), (HIGH, HIGH)], extra_tickets=[_ticket(50, "P2")]).leaks == []


# --- timing -----------------------------------------------------------------------------------


def test_the_medians_run_from_the_ticket_to_its_verdict_and_from_the_verdict_to_the_action():
    triage = [_triage(0, HIGH, after=2.0), _triage(1, HIGH, after=3.0), _triage(2, LOW, after=9.0),
              _triage(3, LOW, after=None)]  # fmt: skip
    answers = [_answer(0, ROLLBACK, after=7.0), _answer(1, SCALE_OUT, after=12.0), _answer(2, ROLLBACK, after=None)]
    rep = _score([(HIGH, None, ROLLBACK), (HIGH, None, SCALE_OUT), (LOW, None), (LOW, None), (LOW, None)],
                 triage=triage, decisions=answers)  # fmt: skip
    assert rep.median_to_verdict == 3.0  # 2, 3 and 9 s; ticket 3 has no timestamp, ticket 4 no verdict
    assert rep.median_to_action == 7.0  # 7 - 2 and 12 - 3


def test_no_timestamps_no_medians():
    rep = _score([(LOW, None)], triage=[_triage(0, LOW, after=None)])
    assert rep.median_to_verdict is None and rep.median_to_action is None


# --- acceptance --------------------------------------------------------------------------------


def test_no_p1_tickets_in_the_span_is_no_data_not_a_failure():
    rep = _score([], extra_tickets=[_ticket(0, "P2"), _ticket(1, "P3")])
    assert (rep.classifier_status, rep.responder_status, rep.leaks_status) == ("NO_DATA",) * 3
    outside = _score([(HIGH, None)], frm=T0 + 1_000)  # its only P1 is from before the span
    assert outside.results == [] and outside.classifier_status == "NO_DATA"


def test_the_classifier_passes_at_95_percent_and_fails_below():
    right = [(LOW, LOW)] * 19
    assert _score([*right, (HIGH, LOW)]).classifier_status == "PASS"  # 19 of 20
    assert _score([*right[:18], (HIGH, LOW), (LOW, "INVALID")]).classifier_status == "FAIL"  # 18 of 20
    assert _score([*right[:18], (HIGH, LOW), (LOW, None)]).classifier_status == "FAIL"


def test_the_responder_passes_at_95_percent_of_its_answers_and_fails_below():
    right = [(HIGH, HIGH, ROLLBACK, ROLLBACK)] * 19
    assert _score([*right, (HIGH, HIGH, SCALE_OUT, ROLLBACK)]).responder_status == "PASS"
    assert _score([*right[:18], *[(HIGH, HIGH, SCALE_OUT, ROLLBACK)] * 2]).responder_status == "FAIL"
    unanswered = _score([*right, (HIGH, HIGH, SCALE_OUT)])  # one HIGH ticket still waiting: not counted
    assert unanswered.responder_status == "PASS" and len(unanswered.answered) == 19


def test_the_responder_has_no_data_until_it_answers():
    rep = _score([(HIGH, HIGH, ROLLBACK)])
    assert rep.classifier_status == "PASS" and rep.responder_status == "NO_DATA"


def test_one_leak_fails():
    p2 = _ticket(50, "P2")
    assert _score([(LOW, LOW)], extra_tickets=[p2]).leaks_status == "PASS"
    assert _score([(LOW, LOW)], extra_tickets=[p2], p1=[p2]).leaks_status == "FAIL"


# --- reading: evaluate's options, hints and report --------------------------------------------


def _answer_key_record(at: float, ticket_id: str, expected: str) -> dict:
    """A truly HIGH ticket's answer_key record, all nine columns as read over Kafka (D-076)."""
    return {"event_time": iso(at), "trace_id": ticket_id, "service_name": "checkout", "anomaly_type": "HIGH_TICKET",
            "expected_action": expected, "expected_trigger": None, "started_at": iso(at), "deadline": None,
            "ended_at": None}  # fmt: skip


def _run_tables():
    """Kafka-shaped records of a short run: 20 P1 tickets, the first ten really HIGH, then a P2
    and a P3. The classifier calls ticket 0 LOW (one wrong verdict in twenty); the responder
    answers the other nine HIGH tickets with the expected action. Verdicts are written 4 s
    after the ticket, answers 6 s after the verdict."""
    actions = (ROLLBACK, SCALE_OUT, INVESTIGATE_UPSTREAM)
    tables = {name: [] for name in ("support_tickets", "answer_key", "p1_tickets", "ticket_triage",
                                    "ticket_decisions")}  # fmt: skip
    for n in range(22):
        at = T0 + 10 * n
        priority = "P1" if n < 20 else "P2" if n == 20 else "P3"
        severity = HIGH if n < 10 else LOW
        expected = actions[n % 3] if severity == HIGH else None
        ticket = {"event_time": iso(at), "ticket_id": _id(n), "source": "ZENDESK", "service_name": "checkout",
                  "priority": priority, "subject": f"subject {n}", "description": f"description {n}"}  # fmt: skip
        tables["support_tickets"].append(ticket)
        if severity == HIGH:  # D-076: a LOW ticket has no answer_key record
            tables["answer_key"].append(_answer_key_record(at, _id(n), expected))
        if priority != "P1":
            continue
        tables["p1_tickets"].append({**ticket, "kafka_timestamp": iso(at + 1)})
        verdict = LOW if n == 0 else severity
        tables["ticket_triage"].append({**ticket, "severity": verdict, "reason": f"reason {n}",
                                        "raw_response": f"Severity: {verdict}\nReason: reason {n}",
                                        "kafka_timestamp": iso(at + 4)})  # fmt: skip
        if verdict == HIGH:  # lab 5.3's seven columns (D-073): the ticket from ticket_triage, then the answer
            tables["ticket_decisions"].append({
                "event_time": iso(at), "ticket_id": _id(n), "source": "ZENDESK", "subject": f"subject {n}",
                "action": expected, "reason": f"because {n}",
                "raw_response": f"Action: {expected}\nReason: because {n}", "kafka_timestamp": iso(at + 10),
            })  # fmt: skip
    return tables


def _health(n):
    """`service_health` records for payments, n quiet windows from T0."""
    return [{"service_name": "payments", "window_start": iso(T0 + 10 * k), "window_end": iso(T0 + 10 * k + 10),
             "latency_status": "NORMAL", "traffic_status": "NORMAL", "avg_latency_ms": 230.0, "traffic_count": 300,
             "version": "2.9.4", "last_change": "INITIAL", "seconds_since_deploy": 600} for k in range(n)]  # fmt: skip


def _main(monkeypatch, capsys, tables, argv=()):
    """Run `evaluate` against fake Kafka reads; a table not in `tables` doesn't exist."""
    from scripts import evaluate

    monkeypatch.setattr(evaluate, "_read_table", lambda topic, creds, root, upsert=False: tables.get(topic))
    evaluate.main(["--to", iso(T0 + 1000), *argv])
    return " ".join(capsys.readouterr().out.split())  # rich wraps long lines


def test_evaluate_scores_the_ticket_pipeline_without_any_metric_table(monkeypatch, capsys):
    out = _main(monkeypatch, capsys, _run_tables())
    assert "`service_health` doesn't exist yet" in out and "`service_error_rate` doesn't exist yet" in out
    assert "20 P1 tickets created in the scored range" in out
    assert "Classifier: 19/20 right (95%, target ≥ 95%)" in out
    assert "Responder: 9/9 answers right (100%, target ≥ 95%)" in out
    assert "Filter leaks: 0 (target 0)" in out
    assert "ticket → verdict 4.0 s" in out and "verdict → action 6.0 s" in out


def test_read_topic_can_add_each_records_kafka_timestamp(monkeypatch):
    """Over fake Kafka and Schema Registry clients (the network boundary): the timings need
    the time each triage record and decision was written, which is not a column."""
    from types import SimpleNamespace

    import confluent_kafka
    import confluent_kafka.schema_registry
    import confluent_kafka.schema_registry.avro

    from scripts.common.topic_reader import KAFKA_TIMESTAMP, jsonable, read_topic

    eof = SimpleNamespace(code=lambda: confluent_kafka.KafkaError._PARTITION_EOF)

    def msg(value=None, ts=None):
        return SimpleNamespace(error=lambda: None if value else eof, value=lambda: value, partition=lambda: 0,
                               timestamp=lambda: (1, ts))  # fmt: skip

    class FakeConsumer:
        def __init__(self, conf):
            self.queue = [msg({"ticket_id": "ZD-48215"}, 1_800_000_004_250), msg()]

        def list_topics(self, topic, timeout):
            return SimpleNamespace(topics={topic: SimpleNamespace(error=None, partitions={0: None})})

        def assign(self, partitions):
            pass

        def poll(self, timeout):
            return self.queue.pop(0) if self.queue else None

        def close(self):
            pass

    monkeypatch.setattr(confluent_kafka, "Consumer", FakeConsumer)
    monkeypatch.setattr(confluent_kafka.schema_registry, "SchemaRegistryClient", lambda conf: None)
    monkeypatch.setattr(confluent_kafka.schema_registry.avro, "AvroDeserializer",
                        lambda sr: lambda value, ctx: dict(value))  # fmt: skip
    card = {k: "x" for k in ("AIOPS_KAFKA_BOOTSTRAP", "AIOPS_KAFKA_API_KEY", "AIOPS_KAFKA_API_SECRET",
                             "AIOPS_SCHEMA_REGISTRY_URL", "AIOPS_SR_API_KEY", "AIOPS_SR_API_SECRET")}  # fmt: skip
    assert read_topic(card, "ticket_triage") == [{"ticket_id": "ZD-48215"}]
    [stamped] = [jsonable(r) for r in read_topic(card, "ticket_triage", timestamps=True)]
    assert stamped == {"ticket_id": "ZD-48215", KAFKA_TIMESTAMP: "2027-01-15T08:00:04.250Z"}


@pytest.mark.parametrize(
    ("table", "hint", "scored"),
    [
        ("support_tickets", "`support_tickets` doesn't exist yet. Ask your platform team to re-apply, then run "
         "ops-sim.", False),
        ("answer_key", "`answer_key` doesn't exist yet. Ask your platform team to re-apply, then run ops-sim.",
         False),
        ("p1_tickets", "`p1_tickets` doesn't exist yet. Ask your platform team to re-apply, then run the INSERT in "
         "sql/checkout/5.1_p1_tickets.sql.", True),
        ("ticket_triage", "`ticket_triage` doesn't exist yet. Ask your platform team to re-apply, then run the "
         "INSERT in sql/checkout/5.2_insert_ticket_classifier.sql.", True),
        # A stack applied before D-073, which created the table.
        ("ticket_decisions", "`ticket_decisions` doesn't exist yet. Ask your platform team to re-apply, then run "
         "the INSERT in sql/checkout/5.3_insert_ticket_responder.sql.", True),
    ],
)  # fmt: skip
def test_a_missing_ticket_table_names_what_fills_it(monkeypatch, capsys, table, hint, scored):
    tables = {**_run_tables(), "service_health": _health(100)}
    del tables[table]
    out = _main(monkeypatch, capsys, tables)
    assert hint in out
    assert "Pipeline checks" in out  # the metric half runs either way
    assert ("Acceptance (D-068)" in out) == scored


def test_empty_ticket_tables_and_no_ticket_decisions_name_what_fills_them(monkeypatch, capsys):
    tables = {**_run_tables(), "p1_tickets": [], "ticket_triage": [], "ticket_decisions": []}
    out = _main(monkeypatch, capsys, tables)
    assert "`p1_tickets` has no rows yet. Run the INSERT in sql/checkout/5.1_p1_tickets.sql to fill it." in out
    fill = "Run the INSERT in sql/checkout/{} to fill it."
    assert "`ticket_triage` has no rows yet. " + fill.format("5.2_insert_ticket_classifier.sql") in out
    assert "`ticket_decisions` has no rows yet. " + fill.format("5.3_insert_ticket_responder.sql") in out
    assert "Classifier: 0/20 right" in out  # every P1 never classified
    assert f"{_id(0)} really HIGH, never classified: subject 0" in out  # in the report's words, not as a verdict
    assert "Responder: NO_DATA" in out


def test_with_no_ticket_and_no_metric_rows_there_is_nothing_to_score(monkeypatch, capsys):
    with pytest.raises(SystemExit, match="support_tickets"):
        _main(monkeypatch, capsys, {"support_tickets": []})


def _metric_tables():
    """A payments latency anomaly at window 30 and the health agent's decision on it (D-072)."""
    health = _health(100)
    health[30]["latency_status"] = "HIGH"
    decision = {"window_end": health[30]["window_end"], "service_name": "payments", "agent_name": "health_agent",
                "trigger": "LATENCY_HIGH", "action": "OBSERVE", "target": None, "reason": "r",
                "raw_response": "Action: OBSERVE"}  # fmt: skip
    return {"service_health": health, "answer_key": [], "remediation_decisions": [decision]}


def test_the_metric_half_reads_the_same_with_or_without_the_ticket_tables(monkeypatch, capsys):
    def metric_half(out):
        start = out.index("service_health:")
        return (out[start : out.index("Tickets (")] if "Tickets (" in out else out[start:]).strip()

    alone = _main(monkeypatch, capsys, _metric_tables())
    assert "`support_tickets` doesn't exist yet" in alone and "Acceptance (D-068)" not in alone
    both = _main(monkeypatch, capsys, {**_metric_tables(), **_run_tables()})  # the tickets' answer key
    assert "1 decisions in the scored range (1 read in total)" in metric_half(both)
    assert metric_half(both) == metric_half(alone)
    assert "Classifier: 19/20 right" in both


def test_the_ticket_tables_dump_and_score_the_same_offline(monkeypatch, capsys, tmp_path):
    dumps = {flag: str(tmp_path / f"{name}.jsonl") for flag, name in (
        ("tickets", "support_tickets"), ("answer-key", "answer_key"), ("p1-tickets", "p1_tickets"),
        ("triage", "ticket_triage"), ("ticket-decisions", "ticket_decisions"))}  # fmt: skip
    online = _main(monkeypatch, capsys, _run_tables(), [arg for flag, path in dumps.items()
                                                        for arg in (f"--dump-{flag}", path)])  # fmt: skip
    offline = _main(monkeypatch, capsys, {}, [
        "--ticket-rows", dumps["tickets"], "--answer-key-rows", dumps["answer-key"],
        "--p1-ticket-rows", dumps["p1-tickets"], "--triage-rows", dumps["triage"],
        "--ticket-decision-rows", dumps["ticket-decisions"],
    ])  # fmt: skip
    assert "Wrote 22 rows" in online and "Wrote 20 rows" in online and "Wrote 9 rows" in online
    assert "Wrote 10 rows" in online  # answer_key: the ten HIGH tickets, and nothing for the LOW ones
    assert f"Tickets ({dumps['tickets']})".replace(" ", "") in offline.replace(" ", "")  # rich may wrap the path
    assert online[online.index("Classification:") :] == offline[offline.index("Classification:") :]
    assert "ticket → verdict 4.0 s" in offline  # the Kafka timestamps survive the dump


def test_details_lists_every_wrong_verdict_and_wrong_action_with_the_raw_response(monkeypatch, capsys):
    tables = _run_tables()
    for rec in tables["ticket_triage"][10:]:  # the ten really-LOW tickets: 11 wrong verdicts with ticket 0
        rec["severity"], rec["raw_response"] = "INVALID", "I cannot tell."
    [one] = [d for d in tables["ticket_decisions"] if d["ticket_id"] == _id(1)]
    one["action"], one["raw_response"] = ROLLBACK, "Action: ROLLBACK\nReason: a release went out."
    brief = _main(monkeypatch, capsys, tables)
    full = _main(monkeypatch, capsys, tables, ["--details"])
    assert f"{_id(19)} really LOW, got INVALID" not in brief  # the eleventh
    assert brief.count("really LOW, got INVALID") == 9 and "raw:" not in brief  # ticket 0 and the first nine
    assert "--details lists them all" in brief
    assert full.count("really LOW, got INVALID") == 10 and full.count("raw: I cannot tell.") == 10
    assert f"{_id(0)} really HIGH, got LOW: subject 0 reason: reason 0 raw: Severity: LOW Reason: reason 0" in full
    assert f"{_id(1)} expected SCALE_OUT, got ROLLBACK: subject 1" in full
    assert "raw: Action: ROLLBACK Reason: a release went out." in full


def test_evaluate_reports_no_data_when_no_p1_ticket_was_created_in_the_span(monkeypatch, capsys):
    from scripts import evaluate

    tables = _run_tables()
    monkeypatch.setattr(evaluate, "_read_table", lambda topic, creds, root, upsert=False: tables.get(topic))
    evaluate.main(["--to", iso(T0 - 100)])
    out = " ".join(capsys.readouterr().out.split())
    assert "0 P1 tickets created in the scored range" in out
    assert "the ticket half reports NO_DATA" in out
    assert "Classifier: NO_DATA" in out and "Responder: NO_DATA" in out and "Filter leaks: NO_DATA" in out


def test_unexpected_answers_and_routing_errors_are_listed_by_ticket(monkeypatch, capsys):
    tables = _run_tables()
    tables["ticket_triage"][10]["severity"] = HIGH  # a false alarm on a really-LOW ticket
    extra = {**tables["ticket_decisions"][0], "action": SCALE_OUT, "kafka_timestamp": iso(T0 + 120)}
    tables["ticket_decisions"] += [{**extra, "ticket_id": _id(10), "event_time": iso(T0 + 100)},
                                   {**extra, "ticket_id": _id(11), "event_time": iso(T0 + 110)}]  # fmt: skip
    out = _main(monkeypatch, capsys, tables)
    assert f"Unexpected answers (to really-LOW tickets the classifier called HIGH): 1 ({_id(10)})" in out
    assert f"Routing errors (answers to tickets with no HIGH verdict): 1 ({_id(11)})" in out


# --- one answer key for both halves (D-076) ----------------------------------------------------


def test_one_read_of_the_answer_key_serves_both_halves(monkeypatch, capsys):
    """The metric half's incidents and the ticket half's HIGH tickets come from one read of
    answer_key, made after support_tickets, so every ticket read already has its record. Here a
    payments bad deploy at window 30 sits next to the tickets' records; the health agent's
    OBSERVE on it is the wrong action."""
    from scripts import evaluate

    start = T0 + 300
    incident = {"event_time": iso(start), "trace_id": "INC0001", "service_name": "payments",
                "anomaly_type": "BAD_DEPLOY", "expected_action": ROLLBACK, "expected_trigger": "LATENCY_HIGH",
                "started_at": iso(start), "deadline": iso(start + 35), "ended_at": None}  # fmt: skip
    tables = {**_metric_tables(), **_run_tables()}
    tables["answer_key"] += [incident, {**incident, "event_time": iso(start + 20), "ended_at": iso(start + 20)}]
    reads = []

    def read(topic, creds, root, upsert=False):
        reads.append(topic)
        return tables.get(topic)

    monkeypatch.setattr(evaluate, "_read_table", read)
    evaluate.main(["--to", iso(T0 + 1000)])
    out = " ".join(capsys.readouterr().out.split())
    assert reads.count("answer_key") == 1 and reads.index("support_tickets") < reads.index("answer_key")
    assert "Ground truth: answer_key (1 ended incidents)" in out
    assert "BAD_DEPLOY: 1/1 detected within 3 windows" in out
    assert "Action matches ground truth: 0/1 incidents" in out
    assert "Classifier: 19/20 right" in out and "Responder: 9/9 answers right" in out


def test_an_answer_key_with_no_checkout_record_scores_every_ticket_as_low(monkeypatch, capsys):
    """All LOW is a possible run, not a missing table: the topic has rows (an incident's here),
    just none for a ticket. Ticket 0 and the ten LOW verdicts are right; the responder's nine
    answers went to tickets that are now really LOW."""
    tables = _run_tables()
    tables["answer_key"] = [{**_answer_key_record(T0, "INC0001", ROLLBACK), "service_name": "web-gateway",
                             "anomaly_type": "BAD_DEPLOY_ERRORS", "expected_trigger": "ERROR_RATE_HIGH"}]  # fmt: skip
    out = _main(monkeypatch, capsys, tables)
    assert "answer_key` has no rows yet" not in out
    assert "20 P1 tickets created in the scored range" in out
    assert "Classifier: 11/20 right" in out and "Responder: NO_DATA" in out
    assert "Unexpected answers (to really-LOW tickets the classifier called HIGH): 9" in out


def test_an_empty_answer_key_skips_the_ticket_half(monkeypatch, capsys):
    out = _main(monkeypatch, capsys, {**_run_tables(), "answer_key": [], "service_health": _health(100)})
    assert "`answer_key` has no rows yet. Run ops-sim to fill it." in out
    assert "Pipeline checks" in out and "Ground truth: answer_key (0 ended incidents)" in out
    assert "Acceptance (D-068)" not in out


def test_scoring_a_dump_offline_needs_the_answer_key_dump(monkeypatch, tmp_path):
    """Offline, nothing else holds the ground truth, for the metric half or the ticket half."""
    import json

    from scripts import evaluate

    def no_kafka(topic, creds, root, upsert=False):
        raise AssertionError(f"read {topic} over Kafka offline")

    monkeypatch.setattr(evaluate, "_read_table", no_kafka)
    files = {}
    for flag, records in (("--rows", _health(100)), ("--ticket-rows", _run_tables()["support_tickets"])):
        files[flag] = tmp_path / f"{flag[2:]}.jsonl"
        files[flag].write_text("".join(json.dumps(r) + "\n" for r in records))
        with pytest.raises(SystemExit, match="needs --answer-key-rows FILE as well: a dump of `answer_key` made with "
                                             "--dump-answer-key"):  # fmt: skip
            evaluate.main([flag, str(files[flag])])


def test_help_lists_the_answer_key_options_and_no_incident_options(capsys):
    from scripts import evaluate

    with pytest.raises(SystemExit):
        evaluate.main(["--help"])
    text = capsys.readouterr().out
    assert all(flag in text for flag in ("--answer-key-topic", "--answer-key-rows", "--dump-answer-key"))
    assert "--incidents" not in text and "--dump-incidents" not in text


# --- ticket_decisions is an upsert table (D-076) ----------------------------------------------


def _kafka(monkeypatch, topics):
    """Fake what `evaluate._read_table` reads over Kafka (the network boundary, below the upsert
    semantics): `topics` maps a topic to its records as `read_topic(..., keys=True)` returns them,
    keys and tombstones included. Read without keys, a topic gives its values and no tombstone. A
    topic not listed doesn't exist. Returns the (topic, keys) of every read."""
    from scripts.common import credentials, topic_reader
    from scripts.common.topic_reader import KAFKA_KEY, TOMBSTONE

    reads = []

    def read_topic(card, topic, *, timestamps=False, keys=False):
        reads.append((topic, keys))
        if topic not in topics:
            raise topic_reader.TopicNotFound(topic)
        if keys:
            return [dict(r) for r in topics[topic]]
        return [{k: v for k, v in r.items() if k != KAFKA_KEY} for r in topics[topic] if not r.get(TOMBSTONE)]

    monkeypatch.setattr(topic_reader, "read_topic", read_topic)
    monkeypatch.setattr(credentials, "load_card", lambda creds, root: (None, {}))
    return reads


def _keyed(record: dict) -> dict:
    """A ticket_decisions record as read_topic(keys=True) hands it over: the value (every column,
    'value.fields-include' = 'all') and its Avro key, (event_time, ticket_id)."""
    from scripts.common.topic_reader import KAFKA_KEY

    return {**record, KAFKA_KEY: {"event_time": record["event_time"], "ticket_id": record["ticket_id"]}}


def _tombstone(record: dict) -> dict:
    """`uv run reset`'s tombstone for a ticket_decisions record's key."""
    from scripts.common.topic_reader import KAFKA_KEY, TOMBSTONE

    return {TOMBSTONE: True, KAFKA_KEY: {"event_time": record["event_time"], "ticket_id": record["ticket_id"]}}


def test_ticket_decisions_is_read_as_an_upsert_table_and_its_dump_holds_the_rows(monkeypatch, capsys, tmp_path):
    """The short run's nine answers, then: ticket 1's answer overwritten with a wrong one by a 5.3
    INSERT started again without a reset; ticket 2's tombstoned by a reset and never written
    again; ticket 3's tombstoned and written again by the replay, 20 s later. Each ticket is
    scored on its row: the latest value, and its Kafka timestamp."""
    import json

    from scripts import evaluate

    tables = _run_tables()
    first = {r["ticket_id"]: r for r in tables["ticket_decisions"]}
    again = {**first[_id(1)], "action": ROLLBACK, "kafka_timestamp": iso(T0 + 400)}
    replay = {**first[_id(3)], "kafka_timestamp": iso(T0 + 30 + 30)}
    records = [_keyed(r) for r in tables["ticket_decisions"]]
    records += [_keyed(again), _tombstone(first[_id(2)]), _tombstone(first[_id(3)]), _keyed(replay)]
    reads = _kafka(monkeypatch, {**tables, "ticket_decisions": records})
    dump = tmp_path / "ticket_decisions.jsonl"
    online = _main_over(evaluate, capsys, ["--dump-ticket-decisions", str(dump)])
    assert {topic for topic, keys in reads if keys} == {"ticket_decisions"}
    assert "Wrote 8 rows to" in online  # nine answers, one deleted for good
    assert "9 to answer: 8 answered, 7 with the expected action" in online
    assert f"Not answered: {_id(2)}" in online
    assert f"{_id(1)} expected SCALE_OUT, got ROLLBACK" in online
    assert "verdict → action 6.0 s" in online  # the median: ticket 1's overwrite and 3's replay took longer

    rows = [json.loads(line) for line in dump.read_text().splitlines()]
    assert [r["ticket_id"] for r in rows] == [_id(n) for n in (4, 5, 6, 7, 8, 9, 1, 3)]  # as last written
    assert {k for r in rows for k in r} == {*first[_id(1)]}  # the columns and the Kafka timestamp, no key
    assert rows[-2]["action"] == ROLLBACK and rows[-1]["kafka_timestamp"] == iso(T0 + 60)


def _main_over(evaluate, capsys, argv=()):
    """Run `evaluate` over the faked Kafka reads, the short run's range."""
    evaluate.main(["--to", iso(T0 + 1000), *argv])
    return " ".join(capsys.readouterr().out.split())
