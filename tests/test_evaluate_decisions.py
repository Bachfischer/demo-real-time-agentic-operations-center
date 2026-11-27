"""evaluate's decision scoring: validity, routing, coverage, per-incident matching.

Section 4 has one agent per use case (D-072): the health agent answers every payments anomaly on
`service_health`, the release agent web-gateway's error-rate breaches on `service_error_rate`.
"""

from dataclasses import replace

from scripts.evaluation.decisions import (
    AGENT_FOR_TRIGGER,
    ALLOWED_ACTIONS,
    HEALTH_AGENT,
    INVALID,
    INVESTIGATE_UPSTREAM,
    OBSERVE,
    RELEASE_AGENT,
    ROLLBACK,
    SCALE_OUT,
    TICKET_RESPONDER,
    DecisionRow,
    expected_triggers,
    score_decisions,
)
from scripts.evaluation.detection import (
    ERROR_RATE_HIGH,
    LATENCY_HIGH,
    TRAFFIC_HIGH,
    TRAFFIC_LOW,
    HealthRow,
    Incident,
)

T0 = 1_800_000_000.0  # a 10-second boundary


def _row(service, k, lat="NORMAL", trf="NORMAL", version="1.0.1", prev="1.0.0", ssd=600):
    return HealthRow(
        service_name=service, window_start=T0 + 10 * k, window_end=T0 + 10 * k + 10,
        latency_status=lat, traffic_status=trf, avg_latency_ms=100.0, expected_latency_ms=50.0,
        latency_upper_bound=70.0, traffic_count=30, expected_traffic_count=10.0,
        traffic_lower_bound=5.0, traffic_upper_bound=15.0, version=version, seconds_since_deploy=ssd,
        last_change="DEPLOY", previous_version=prev, ready_replicas=3,
    )  # fmt: skip


def _series(service, n, overrides=None):
    overrides = overrides or {}
    return [_row(service, k, **overrides.get(k, {})) for k in range(n)]


def _dec(service, k, agent=None, trigger="LATENCY_HIGH", action=ROLLBACK, **kw):
    """A decision; by default from the agent its trigger belongs to."""
    return DecisionRow(
        window_end=T0 + 10 * k + 10, service_name=service, agent_name=agent or AGENT_FOR_TRIGGER[trigger],
        trigger=trigger, action=action, **kw,
    )  # fmt: skip


def _inc(
    service, start_k, start_offset=3, duration=50,
    trigger="LATENCY_HIGH", typ="BAD_DEPLOY", action=ROLLBACK, **kw,
):  # fmt: skip
    start = T0 + 10 * start_k + start_offset
    return Incident(
        incident_id="i1", type=typ, service_name=service, started_at=start, ended_at=start + duration,
        expected_trigger=trigger, expected_action=action, **kw,
    )  # fmt: skip


def _score(decisions, rows, incidents, frm=T0, to=None):
    return score_decisions(decisions, rows, incidents, frm, to if to is not None else T0 + 10_000)


# --- validity and routing ----------------------------------------------------------


def test_each_trigger_belongs_to_the_agent_of_its_use_case():
    """D-072: web-gateway's error-rate breach to the release agent, every payments anomaly to the
    health agent."""
    metric = {t: a for t, a in AGENT_FOR_TRIGGER.items() if a != TICKET_RESPONDER}
    assert metric == {
        ERROR_RATE_HIGH: RELEASE_AGENT,
        LATENCY_HIGH: HEALTH_AGENT,
        TRAFFIC_HIGH: HEALTH_AGENT,
        TRAFFIC_LOW: HEALTH_AGENT,
    }
    assert ALLOWED_ACTIONS[RELEASE_AGENT] == (ROLLBACK, OBSERVE)


def test_an_action_outside_the_agents_set_is_invalid():
    ok = _dec("payments", 10, action=ROLLBACK)
    # SCALE_OUT is a real action, but not one the health agent may take.
    wrong = _dec("payments", 11, action=SCALE_OUT)
    failed = _dec("payments", 12, action=INVALID)
    rep = _score([ok, wrong, failed], _series("payments", 20), [])
    assert rep.agents[HEALTH_AGENT].valid == 1
    assert rep.valid_share == 1 / 3


def test_the_health_agent_may_roll_back_investigate_upstream_or_observe_and_nothing_else():
    # D-072: it answers latency and traffic alike. D-068: SCALE_OUT left with the surges.
    assert ALLOWED_ACTIONS[HEALTH_AGENT] == (ROLLBACK, INVESTIGATE_UPSTREAM, OBSERVE)
    rows = _series("payments", 20, {9: {"lat": "HIGH"}, 10: {"trf": "LOW"}, 11: {"trf": "HIGH"}, 12: {"trf": "HIGH"}})
    decisions = [
        _dec("payments", 9, action=ROLLBACK, target="1.0.0"),
        _dec("payments", 10, trigger="TRAFFIC_LOW", action=INVESTIGATE_UPSTREAM),
        _dec("payments", 11, trigger="TRAFFIC_HIGH", action=OBSERVE),
        _dec("payments", 12, trigger="TRAFFIC_HIGH", action=SCALE_OUT),
    ]
    rep = _score(decisions, rows, [])
    assert (rep.agents[HEALTH_AGENT].decisions, rep.agents[HEALTH_AGENT].valid) == (4, 3)
    assert rep.agents[HEALTH_AGENT].routing_errors == 0


def test_a_trigger_belonging_to_another_agent_is_a_routing_error():
    # The latency INSERT an older lab 4.3 had, say, still running: the release agent on payments.
    d = _dec("payments", 10, agent=RELEASE_AGENT, trigger="LATENCY_HIGH", action=OBSERVE)
    rep = _score([d], _series("payments", 20, {10: {"lat": "HIGH"}}), [])
    assert rep.agents[RELEASE_AGENT].routing_errors == 1


def test_a_decision_from_an_agent_no_lab_creates_is_misrouted_invalid_and_unexpected():
    old = _dec("payments", 10, agent="retired_agent", trigger="TRAFFIC_LOW", action=INVESTIGATE_UPSTREAM)
    rep = _score([old], _series("payments", 20, {10: {"trf": "LOW"}}), [])
    assert (rep.agents["retired_agent"].routing_errors, rep.agents["retired_agent"].valid) == (1, 0)
    assert rep.coverage.missing == [("payments", T0 + 110, HEALTH_AGENT, TRAFFIC_LOW)]
    assert rep.coverage.unexpected == [old]


def test_a_window_two_agents_answered_breaks_one_agent_per_window():
    """D-072: each agent reads its own table, and the two tables hold different services. Here an
    older lab 4.3's latency INSERT answers beside the health agent."""
    rows = _series("payments", 20, {10: {"lat": "HIGH"}})
    two = [_dec("payments", 10), _dec("payments", 10, agent=RELEASE_AGENT)]
    assert _score(two, rows, []).two_agents == [("payments", T0 + 110)]
    assert _score(two[:1], rows, []).two_agents == []


def test_a_repeated_decision_for_one_window_is_a_duplicate():
    rows = _series("payments", 20, {10: {"lat": "HIGH"}})
    rep = _score([_dec("payments", 10), _dec("payments", 10)], rows, [])
    assert len(rep.coverage.duplicates) == 1


# --- coverage ----------------------------------------------------------------------


def test_an_anomalous_health_row_expects_one_trigger_traffic_first():
    """D-072: the trigger sql/4.3_insert_health_agent.sql works out, which tests/test_agent_sql.py
    holds the INSERT to; each one is the health agent's."""
    assert expected_triggers(_row("payments", 1, lat="HIGH")) == (LATENCY_HIGH,)
    assert expected_triggers(_row("payments", 1, trf="LOW")) == (TRAFFIC_LOW,)
    # Latency and traffic both anomalous is a traffic problem.
    assert expected_triggers(_row("payments", 1, lat="HIGH", trf="HIGH")) == (TRAFFIC_HIGH,)
    assert expected_triggers(_row("payments", 1, lat="HIGH", trf="LOW")) == (TRAFFIC_LOW,)
    assert expected_triggers(_row("payments", 1)) == ()
    assert expected_triggers(_row("payments", 1, lat="WARMING_UP", trf="WARMING_UP")) == ()


def test_calls_track_anomalous_rows_not_windows():
    rows = _series("payments", 100, {10: {"lat": "HIGH"}, 20: {"trf": "LOW"}})
    decisions = [
        _dec("payments", 10),
        _dec("payments", 20, trigger="TRAFFIC_LOW", action=INVESTIGATE_UPSTREAM),
    ]
    cov = _score(decisions, rows, []).coverage
    assert (cov.expected, cov.decided) == (2, 2)
    assert cov.total_rows == 100  # counted from the first health row, not the first decision
    assert cov.missing == [] and cov.unexpected == []


def test_a_decision_with_the_wrong_trigger_for_its_row_leaves_the_row_missing():
    """D-072: one agent answers both kinds of payments anomaly, so the trigger tells them apart. A
    window flagged in latency and in traffic is a traffic problem, and LATENCY_HIGH is no answer
    to it."""
    rows = _series("payments", 100, {10: {"lat": "HIGH", "trf": "LOW"}})
    wrong = _dec("payments", 10, trigger="LATENCY_HIGH", action=OBSERVE)
    cov = _score([wrong], rows, []).coverage
    assert (cov.expected, cov.decided) == (1, 0)
    assert cov.missing == [("payments", T0 + 110, HEALTH_AGENT, TRAFFIC_LOW)]
    assert cov.unexpected == [wrong]


def test_an_anomalous_row_without_a_decision_is_missing_unless_it_is_recent():
    rows = _series("payments", 100, {5: {"lat": "HIGH"}, 10: {"lat": "HIGH"}, 98: {"lat": "HIGH"}})
    cov = _score([_dec("payments", 5)], rows, [], to=T0 + 1000).coverage
    assert cov.missing == [("payments", T0 + 110, HEALTH_AGENT, LATENCY_HIGH)]
    assert cov.in_flight == 1  # window 98 closes inside the in-flight tail


def test_anomalies_from_before_the_first_decision_are_missing():
    """D-071: the INSERTs read service_health from the earliest offset, so every row in range was
    offered to an agent, those older than the first decision too."""
    rows = _series("payments", 100, {10: {"lat": "HIGH"}, 60: {"lat": "HIGH"}})
    cov = _score([_dec("payments", 60)], rows, []).coverage
    assert cov.counted_from == T0 + 10
    assert (cov.expected, cov.decided) == (2, 1)
    assert cov.missing == [("payments", T0 + 110, HEALTH_AGENT, LATENCY_HIGH)]


def test_coverage_starts_at_the_first_health_row_inside_the_range():
    rows = _series("payments", 100, {10: {"lat": "HIGH"}, 60: {"lat": "HIGH"}})
    cov = _score([_dec("payments", 60)], rows, [], frm=T0 + 300).coverage
    assert cov.counted_from == T0 + 300
    assert (cov.expected, cov.decided) == (1, 1) and cov.missing == []


def test_coverage_is_empty_when_no_agent_ever_answered():
    rows = _series("payments", 100, {10: {"lat": "HIGH"}})
    cov = _score([], rows, []).coverage
    assert cov.counted_from is None and cov.expected == 0 and cov.missing == []


def test_a_decision_on_a_normal_row_is_unexpected():
    rows = _series("payments", 20, {10: {"lat": "HIGH"}})
    rep = _score([_dec("payments", 10), _dec("payments", 15)], rows, [])
    assert [d.window_end for d in rep.coverage.unexpected] == [T0 + 160]


# --- per incident ------------------------------------------------------------------


def test_the_headline_decision_is_the_one_on_the_first_window_of_the_span():
    rows = _series("payments", 60, {40: {"lat": "HIGH"}, 41: {"lat": "HIGH"}})
    inc = _inc("payments", 40, duration=50)
    decisions = [
        _dec("payments", 41, action=OBSERVE),  # later window, listed first
        _dec("payments", 40, action=ROLLBACK, target="1.0.0"),
    ]
    item = _score(decisions, rows, [inc]).incidents[0]
    assert item.headline.action == ROLLBACK
    assert item.matched and item.target_ok is True
    assert item.actions[OBSERVE] == 1


def test_a_rollback_naming_the_wrong_version_fails_the_target_check():
    rows = _series("payments", 60, {40: {"lat": "HIGH"}})
    inc = _inc("payments", 40)
    item = _score([_dec("payments", 40, target="9.9.9")], rows, [inc]).incidents[0]
    assert item.matched and item.target_ok is False


def test_a_rollback_target_is_judged_against_the_health_row_it_answered():
    """D-045: the right target is the Previous Version the agent was given, read from the
    service_health row with the decision's (service_name, window_end); no ground truth."""
    rows = _series("payments", 60, {40: {"lat": "HIGH", "version": "2.0.5", "prev": "2.0.4"}})
    right = _score([_dec("payments", 40, target="2.0.4")], rows, [])
    assert right.bad_targets == []
    wrong = _score([_dec("payments", 40, target="1.0.0")], rows, [])
    assert len(wrong.bad_targets) == 1
    # no health row (or no previous version): nothing to check, unless the target is missing
    assert _score([_dec("payments", 99, target="2.0.4")], rows, []).bad_targets == []
    assert len(_score([_dec("payments", 99)], rows, []).bad_targets) == 1
    no_prev = _series("payments", 60, {40: {"lat": "HIGH", "prev": None}})
    assert _score([_dec("payments", 40, target="2.0.4")], no_prev, []).bad_targets == []


def test_only_a_rollback_may_carry_a_target():
    # D-068: no replica count any more. Before, a SCALE_OUT carried the count lab 4.3 computed
    # (9 for 3 replicas at three times the expected load).
    rows = _series("payments", 60, {40: {"trf": "HIGH"}})
    for action in (SCALE_OUT, OBSERVE):
        with_count = _dec("payments", 40, trigger="TRAFFIC_HIGH", action=action, target="9")
        assert _score([with_count], rows, []).bad_targets == [with_count], action
        without = _dec("payments", 40, trigger="TRAFFIC_HIGH", action=action)
        assert _score([without], rows, []).bad_targets == [], action


def test_an_action_that_needs_no_target_is_not_target_checked():
    rows = _series("payments", 60, {40: {"trf": "LOW"}})
    inc = _inc("payments", 40, trigger="TRAFFIC_LOW", typ="UPSTREAM_DROP", action=INVESTIGATE_UPSTREAM)
    d = _dec("payments", 40, trigger="TRAFFIC_LOW", action=INVESTIGATE_UPSTREAM)
    item = _score([d], rows, [inc]).incidents[0]
    assert item.matched and item.target_ok is None


def test_a_wrong_headline_still_reports_a_later_matching_window():
    rows = _series("payments", 60, {40: {"lat": "HIGH"}, 41: {"lat": "HIGH"}})
    inc = _inc("payments", 40, duration=50)
    decisions = [_dec("payments", 40, action=OBSERVE), _dec("payments", 41, action=ROLLBACK)]
    item = _score(decisions, rows, [inc]).incidents[0]
    assert not item.matched and item.any_matched


def test_decisions_outside_every_span_are_listed_separately():
    rows = _series("payments", 60, {10: {"lat": "HIGH"}, 40: {"lat": "HIGH"}})
    inc = _inc("payments", 40, duration=50)
    rep = _score([_dec("payments", 10, action=OBSERVE), _dec("payments", 40)], rows, [inc])
    assert len(rep.incidents[0].decisions) == 1
    assert [d.action for d in rep.outside] == [OBSERVE]


def test_an_incident_on_another_service_claims_nothing():
    rows = _series("payments", 60, {40: {"lat": "HIGH"}})
    inc = _inc("web-gateway", 40, duration=50)
    rep = _score([_dec("payments", 40)], rows, [inc])
    assert rep.incidents[0].decisions == [] and len(rep.outside) == 1


def test_only_decisions_inside_the_scored_range_count():
    rows = _series("payments", 60, {10: {"lat": "HIGH"}})
    rep = _score([_dec("payments", 10)], rows, [], frm=T0 + 200, to=T0 + 400)
    assert rep.total_decisions == 0


def test_from_record_parses_a_remediation_decisions_row():
    d = DecisionRow.from_record(
        {
            "window_end": "2027-01-15T12:00:10Z",
            "service_name": "payments",
            "agent_name": HEALTH_AGENT,
            "trigger": "LATENCY_HIGH",
            "action": " rollback ",
            "target": " 2.9.4 ",
            "reason": "The deploy is the prime suspect.",
            "raw_response": "Action: ROLLBACK\nTarget: 2.9.4\nReason: ...",
        }
    )
    assert d.action == ROLLBACK and d.valid and d.routed_correctly
    assert d.target == "2.9.4"
    assert d.key == ("payments", d.window_end)


def test_a_target_on_an_action_that_needs_none_is_flagged():
    """D-034: the SQL stores whatever the agent wrote, so a contradiction is visible."""
    rows = _series("payments", 60, {40: {"lat": "HIGH"}})
    inc = _inc("payments", 40)
    rep = _score([_dec("payments", 40, action=OBSERVE, target="1.0.0")], rows, [inc])
    assert len(rep.bad_targets) == 1
    assert rep.incidents[0].target_ok is False


def test_context_is_what_the_health_agent_was_given_whatever_the_trigger():
    """D-072: its input holds the latency, the request count and the last deploy for every
    trigger, so a traffic decision's context names the deploy too."""
    rows = _series("payments", 60, {40: {"lat": "HIGH"}, 41: {"trf": "LOW"}})
    rep = _score([_dec("payments", 40), _dec("payments", 41, trigger="TRAFFIC_LOW", action=ROLLBACK)], rows, [])
    given = "100ms vs 50ms expected, 30 req vs 10 expected, DEPLOY 600s ago"
    assert [rep.context(d) for d in rep.outside] == [given, given]


def test_a_decision_without_its_health_row_says_so():
    rep = _score([_dec("payments", 40)], [], [])
    assert "no matching service_health or service_error_rate row" in rep.context(rep.outside[0])


# --- the decisions table always exists now (D-050) ----------------------------------


def _main_with_tables(monkeypatch, capsys, decisions, argv=()):
    """Run `evaluate` against fake Kafka reads: real health rows, no incidents."""
    import json
    from pathlib import Path

    from scripts import evaluate

    health = [
        json.loads(line)
        for line in (Path(__file__).parent / "fixtures/opswall/service_health.jsonl").read_text().splitlines()
        if line.strip()
    ]
    tables = {
        evaluate.SERVICE_HEALTH: health,
        evaluate.SERVICE_INCIDENTS: [],
        evaluate.REMEDIATION_DECISIONS: decisions,
    }
    # a table not listed doesn't exist, as `_read_table` reports it (service_error_rate here)
    monkeypatch.setattr(evaluate, "_read_table", lambda topic, creds, root: tables.get(topic))
    evaluate.main(list(argv))
    return " ".join(capsys.readouterr().out.split())  # rich wraps long lines


def test_an_empty_decisions_topic_skips_the_decision_half(monkeypatch, capsys):
    out = _main_with_tables(monkeypatch, capsys, decisions=[])
    assert "decision half is skipped" in out
    assert "Run the agent INSERTs" in out
    assert "Create it with" not in out  # the table is the platform team's, nobody creates it in a lab


def test_a_missing_decisions_topic_skips_the_decision_half_too(monkeypatch, capsys):
    out = _main_with_tables(monkeypatch, capsys, decisions=None)
    assert "decision half is skipped" in out


def test_the_routing_section_names_each_missing_call_by_agent_and_trigger(monkeypatch, capsys):
    """The fixture's five payments latency anomalies, 09:46:00 to 09:46:50: the health agent
    answered the first, and an older lab 4.3's latency INSERT answered it too (D-072)."""
    decision = {"window_end": "2026-11-12T09:46:00.000Z", "service_name": "payments", "agent_name": HEALTH_AGENT,
                "trigger": "LATENCY_HIGH", "action": "ROLLBACK", "target": "2.9.4", "ticket_id": None}  # fmt: skip
    stale = {**decision, "agent_name": RELEASE_AGENT}
    out = _main_with_tables(monkeypatch, capsys, [decision, stale], ["--to", "2026-11-12T09:50:00Z"])
    assert "One agent per window: no (1 windows reached two agents)" in out
    assert "1/5 anomalous rows have a decision with the right agent and trigger" in out
    assert "Missing decisions: 4 payments 09:46:10 health_agent LATENCY_HIGH" in out
    assert "the wrong agent or trigger for it): 1" in out


# --- the release agent: web-gateway's error-rate breaches (D-067, D-072) ---------------


def _err(service, k, status="NORMAL", prev="3.4.3"):
    errors = 200 if status == "HIGH" else 2
    return HealthRow(
        service_name=service, window_start=T0 + 10 * k, window_end=T0 + 10 * k + 10,
        latency_status=None, traffic_status=None, traffic_count=500, error_count=errors,
        error_rate=errors / 500, error_status=status, version="3.4.4", previous_version=prev,
        last_change="DEPLOY", seconds_since_deploy=10,
    )  # fmt: skip


def test_an_error_rate_decision_belongs_to_the_release_agent():
    assert _dec("web-gateway", 40, agent=RELEASE_AGENT, trigger="ERROR_RATE_HIGH").routed_correctly
    assert not _dec("web-gateway", 40, agent=HEALTH_AGENT, trigger="ERROR_RATE_HIGH").routed_correctly


def test_a_high_error_rate_row_expects_one_release_agent_call():
    assert expected_triggers(_err("web-gateway", 40, "HIGH")) == (ERROR_RATE_HIGH,)
    assert AGENT_FOR_TRIGGER[ERROR_RATE_HIGH] == RELEASE_AGENT
    assert expected_triggers(_err("web-gateway", 41)) == ()


def test_a_window_found_in_both_tables_expects_one_decision_from_each_tables_agent():
    """An old service_health row for web-gateway, joined to its error-rate row (`merge_rows`):
    each table's anomaly goes to its own agent."""
    merged = replace(_row("web-gateway", 40, lat="HIGH"), error_status="HIGH")
    assert expected_triggers(merged) == (LATENCY_HIGH, ERROR_RATE_HIGH)


def test_an_error_rate_rollback_is_scored_against_the_rows_previous_version():
    rows = [_err("web-gateway", k, "HIGH" if k == 40 else "NORMAL") for k in range(60)]
    inc = _inc("web-gateway", 40, 0, 11, trigger="ERROR_RATE_HIGH", typ="BAD_DEPLOY_ERRORS")
    right = _score([_dec("web-gateway", 40, trigger="ERROR_RATE_HIGH", target="3.4.3")], rows, [inc])
    [item] = right.incidents
    assert item.matched and item.target_ok is True
    assert "error rate 40.0 %" in right.context(item.headline)
    wrong = _score([_dec("web-gateway", 40, trigger="ERROR_RATE_HIGH", target="3.4.4")], rows, [inc])
    assert wrong.incidents[0].target_ok is False
    assert right.coverage.expected == right.coverage.decided == 1


def _main_with_error_rate(monkeypatch, capsys, health, argv=()):
    """Run `evaluate` against fake Kafka reads: lab 2.2's rows for a web-gateway bad deploy
    and its ground truth, with `health` as service_health (None: the table is missing)."""
    from scripts import evaluate
    from scripts.common.topic_reader import iso

    def rec(k, status):
        return {"service_name": "web-gateway", "window_start": iso(T0 + 10 * k), "window_end": iso(T0 + 10 * k + 10),
                "traffic_count": 500, "error_count": 200 if status == "HIGH" else 2,
                "error_rate": 0.4 if status == "HIGH" else 0.004, "error_status": status, "version": "3.4.4",
                "previous_version": "3.4.3", "last_change": "DEPLOY", "seconds_since_deploy": 10}  # fmt: skip

    start = T0 + 400
    incident = {"incident_id": "INC0001", "incident_type": "BAD_DEPLOY_ERRORS", "service_name": "web-gateway",
                "started_at": iso(start), "ended_at": iso(start + 11), "event_time": iso(start + 11),
                "expected_trigger": "ERROR_RATE_HIGH", "expected_action": "ROLLBACK"}  # fmt: skip
    tables = {
        evaluate.SERVICE_ERROR_RATE: [rec(k, "HIGH" if k == 40 else "NORMAL") for k in range(80)],
        evaluate.SERVICE_INCIDENTS: [incident],
        evaluate.REMEDIATION_DECISIONS: [],
    }
    if health is not None:
        tables[evaluate.SERVICE_HEALTH] = health
    monkeypatch.setattr(evaluate, "_read_table", lambda topic, creds, root: tables.get(topic))
    evaluate.main(["--minutes", "11", "--to", iso(T0 + 700), *argv])
    return " ".join(capsys.readouterr().out.split())


def test_evaluate_scores_the_error_rate_table_without_service_health(monkeypatch, capsys):
    out = _main_with_error_rate(monkeypatch, capsys, health=None)
    assert "`service_health` doesn't exist yet" in out and "sql/2.5_service_health.sql" in out
    assert "BAD_DEPLOY_ERRORS: 1/1 detected within 3 windows" in out


def test_evaluate_dumps_and_rereads_the_error_rate_rows(monkeypatch, capsys, tmp_path):
    dump = tmp_path / "error_rate.jsonl"
    _main_with_error_rate(monkeypatch, capsys, health=None, argv=["--dump-error-rate", str(dump)])
    assert len(dump.read_text().splitlines()) == 80


# --- ticket decisions (D-068) ------------------------------------------------------------


def _ticket_decision(k):
    return _dec("checkout", k, agent="ticket_responder", trigger="HIGH_SEVERITY_TICKET", action=SCALE_OUT,
                ticket_id=f"ZD-{48215 + k}")  # fmt: skip


def test_a_ticket_decision_is_never_an_unexpected_metric_decision():
    rows = _series("payments", 100, {60: {"lat": "HIGH"}})
    rep = _score([_ticket_decision(5), _dec("payments", 60), _ticket_decision(80)], rows, [])
    assert rep.total_decisions == 1
    assert rep.coverage.counted_from == T0 + 10 and rep.coverage.missing == []
    assert rep.coverage.unexpected == []
    assert [d.service_name for d in rep.outside] == ["payments"] and set(rep.agents) == {HEALTH_AGENT}


def test_a_ticket_decision_alone_leaves_the_metric_half_empty():
    rep = _score([_ticket_decision(5)], _series("payments", 20, {5: {"lat": "HIGH"}}), [])
    assert rep.total_decisions == 0 and rep.coverage.counted_from is None


def test_from_record_reads_a_ticket_decision_and_its_kafka_timestamp():
    d = DecisionRow.from_record({
        "window_end": "2027-01-15T12:00:03.000Z", "service_name": "checkout", "agent_name": "ticket_responder",
        "trigger": "HIGH_SEVERITY_TICKET", "action": "SCALE_OUT", "target": None, "reason": "Sale traffic.",
        "raw_response": "Action: SCALE_OUT\nReason: Sale traffic.", "ticket_id": "ZD-48215",
        "kafka_timestamp": "2027-01-15T12:00:12.500Z",
    })  # fmt: skip
    assert d.ticket_id == "ZD-48215" and d.valid and d.routed_correctly
    assert d.written_at - d.window_end == 9.5
    metric = DecisionRow.from_record({
        "window_end": "2027-01-15T12:00:10Z", "service_name": "payments", "agent_name": HEALTH_AGENT,
        "trigger": "LATENCY_HIGH", "action": "OBSERVE",
    })  # fmt: skip
    assert metric.ticket_id is None and metric.written_at is None
