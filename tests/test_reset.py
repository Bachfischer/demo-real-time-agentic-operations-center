"""`uv run reset` (D-071): which statements it deletes, that nothing is dropped or emptied until
they are gone, that the decision topics get a tombstone per live key instead of being emptied
(D-076), and that the source topics, ops-sim and its state are never touched, nor the
platform's progress INSERT and its table (D-076). `--use-case` cleans one use case only (D-079):
its statements, its objects, its append topics and its decisions, which for web-gateway and
payments are their own keys in remediation_decisions. Driven through `main(argv)`, or
`tombstone_topics` directly, against a fake Flink session, a fake Kafka and an in-memory Schema
Registry (the `install_fakes` fixture in tests/conftest.py), so no network is involved."""

import json
import re
from datetime import datetime
from pathlib import Path

import pytest
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from opsgen.state import state_path
from scripts import reset
from scripts.common import topics
from scripts.common.topics import DECISION_TOPICS, PROGRESS_TOPIC, SOURCE_TOPICS, tombstone_topics
from scripts.reset import EMPTIED_TOPICS, OUTPUT_TOPICS, is_target, uses_lab_object, writes_output_table

ROOT = Path(__file__).resolve().parents[1]


def statement(name: str, sql: str, phase: str = "RUNNING") -> dict:
    return {"name": name, "sql": sql, "phase": phase}


HEALTH = "INSERT INTO `service_health`\nWITH enriched AS (SELECT 1) SELECT * FROM enriched;"
ERRORS = "INSERT INTO `service_error_rate`\nWITH enriched AS (SELECT 1) SELECT * FROM enriched;"  # lab 2.2, D-067
AGENT = "INSERT INTO `remediation_decisions` SELECT 1;"
# Section 5 (D-068): the P1 filter, the classifier, and the responder, which writes its own
# ticket_decisions (D-073).
P1_FILTER = "INSERT INTO `p1_tickets`\nSELECT * FROM `support_tickets` WHERE `priority` = 'P1';"
CLASSIFIER = "-- 5.2\nINSERT INTO `ticket_triage` SELECT 1;"
RESPONDER = "-- 5.3\nINSERT INTO `ticket_decisions` SELECT 1;"
# Section 6 (D-070): the critical filter and the security agent, which writes its own table.
CRITICAL_FILTER = "INSERT INTO `critical_cves`\nSELECT `event_time` FROM `cve_scans`\nWHERE `cvss_score` >= 9.0;"
SECURITY = "-- 6.4\nINSERT INTO `patch_decisions`\nSELECT 1;"
# What uses a lab object without writing an output table.
CREATE_RELEASE = "CREATE AGENT `release_agent`\nUSING MODEL `m`\nUSING PROMPT 'Answer -- briefly';"
AGENT_PROBE = "SELECT * FROM `service_health`, LATERAL TABLE(AI_RUN_AGENT('health_agent', 'hi', 1));"
CREATE_TOOL = "CREATE TOOL `patch_agent_tool`\nUSING CONNECTION `patch_agent_connection`;"

DROPS = [
    "DROP AGENT IF EXISTS `release_agent`;",
    "DROP AGENT IF EXISTS `health_agent`;",
    "DROP AGENT IF EXISTS `ticket_classifier`;",
    "DROP AGENT IF EXISTS `ticket_responder`;",
    "DROP AGENT IF EXISTS `security_agent`;",
    "DROP TOOL IF EXISTS `patch_agent_tool`;",
    "DROP CONNECTION IF EXISTS `patch_agent_connection`;",
]


def test_the_output_topics_are_the_eight_the_labs_write():
    assert OUTPUT_TOPICS == (
        "service_error_rate",
        "service_health",
        "remediation_decisions",
        "p1_tickets",
        "ticket_triage",
        "ticket_decisions",
        "critical_cves",
        "patch_decisions",
    )


def test_the_decision_topics_are_the_three_upsert_tables_and_the_other_five_are_emptied():
    # D-076: the decision tables are keyed upsert tables, so reset tombstones them; the other five
    # output topics are append tables, emptied with delete-records as before.
    assert DECISION_TOPICS == ("remediation_decisions", "ticket_decisions", "patch_decisions")
    assert set(DECISION_TOPICS) < set(OUTPUT_TOPICS)
    assert EMPTIED_TOPICS == ("service_error_rate", "service_health", "p1_tickets", "ticket_triage", "critical_cves")


# --- the matcher: what counts as "writes an output table" --------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO service_health SELECT 1",
        "INSERT INTO `service_health` SELECT 1",
        "INSERT INTO remediation_decisions SELECT 1",
        "insert into SERVICE_HEALTH select 1",
        "INSERT  INTO\n  `service_health`\nSELECT 1",
        "INSERT INTO `my-env`.`my-cluster`.`service_health` SELECT 1",
        "INSERT INTO my_env.my_cluster.remediation_decisions SELECT 1",
        "INSERT INTO `env` . `cluster` . `service_health` SELECT 1",
        "INSERT INTO `service_health`(a, b) SELECT 1, 2",
        "INSERT INTO service_health;",
        "-- 2.5 pasted from the file\n-- more comments\nINSERT INTO `service_health` SELECT 1",
        "/* a block\n   comment */\nINSERT INTO service_health SELECT 1",
        "-- c\n/* d */\n-- e\n  INSERT INTO remediation_decisions SELECT 1",
        "  \n INSERT INTO service_health SELECT 1",
        "INSERT INTO `service_error_rate` SELECT 1",
        "INSERT INTO `p1_tickets` SELECT * FROM `support_tickets`",
        "-- 5.2\nINSERT INTO my_env.my_cluster.ticket_triage SELECT 1",
        "INSERT INTO `critical_cves` SELECT * FROM `cve_scans` WHERE `cvss_score` >= 9.0",
        "-- 6.4\nINSERT INTO my_env.my_cluster.patch_decisions SELECT 1",
    ],
)
def test_matches_every_way_of_writing_an_insert_into_an_output_table(sql):
    assert writes_output_table(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO service_health_other SELECT 1",
        "INSERT INTO `service_health_backup` SELECT 1",
        "INSERT INTO my_service_health SELECT 1",
        "SELECT * FROM service_health",
        "SELECT * FROM `service_health` WHERE service_name = 'checkout'",
        "INSERT INTO other_table SELECT * FROM service_health",
        "INSERT INTO `service_health`.`other` SELECT 1",
        "DROP TABLE service_health",
        "CREATE AGENT `release_agent` USING MODEL m",
        "-- INSERT INTO service_health\nSELECT 1",
        "/* INSERT INTO service_health */ SELECT 1",
        "",
        "SELECT * FROM `p1_tickets`",
        "INSERT INTO support_tickets SELECT 1",  # a source table: the generator's, not a lab's
        "INSERT INTO answer_key SELECT 1",  # the generator's too (D-076)
        "SELECT * FROM `critical_cves`",
        "INSERT INTO cve_scans SELECT 1",  # the generator's, like support_tickets
        "INSERT INTO `patch_decisions_backup` SELECT 1",
        "INSERT INTO progress SELECT 1",  # the platform's running score (D-076)
        "INSERT INTO `my-env`.`my-cluster`.`progress` SELECT 1",
    ],
)
def test_ignores_everything_else(sql):
    assert not writes_output_table(sql)


# --- the matcher: what counts as "uses a lab object" -------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        CREATE_RELEASE,
        AGENT_PROBE,
        CREATE_TOOL,
        "CREATE CONNECTION patch_agent_connection WITH ('type' = 'a2a');",
        "CREATE AGENT `security_agent` USING MODEL m USING TOOLS `patch_agent_tool`;",
        "select * from lateral table(ai_run_agent('TICKET_CLASSIFIER', 'x', 1))",
        "SELECT * FROM t, LATERAL TABLE(AI_RUN_AGENT(`ticket_responder`, 'x', 1))",
        "-- a comment first\nSELECT AI_RUN_AGENT('release_agent', 'x', 1)",
        "SELECT AI_RUN_AGENT('release_agent', 'a -- not a comment', 1)",
    ],
)
def test_matches_every_statement_that_names_a_lab_object(sql):
    assert uses_lab_object(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM `service_health`",
        "-- uses release_agent later\nSELECT 1",
        "/* health_agent */ SELECT 1",
        "SELECT 1 /* patch_agent_tool\n spans lines */",
        "SELECT 1 -- security_agent",
        "CREATE AGENT `my_release_agent` USING MODEL m",
        "CREATE AGENT `release_agent_v2` USING MODEL m",
        "SELECT AI_RUN_AGENT('patch_agent', 'x', 1)",
        "",
        # The platform team's DDL names agents in COMMENT clauses (sink_remediation_decisions.sql):
        # deleting its CREATE TABLE statement would take a Terraform resource away (D-050).
        "CREATE TABLE IF NOT EXISTS `remediation_decisions` (\n"
        "  `agent_name` STRING NOT NULL COMMENT 'release_agent or health_agent',\n"
        "  `reason` STRING COMMENT 'The agent''s explanation, never the ticket_responder''s'\n"
        ") COMMENT 'written by security_agent too';",
    ],
)
def test_ignores_comment_mentions_and_other_names(sql):
    assert not uses_lab_object(sql)


@pytest.mark.parametrize("table", ["remediation_decisions", "ticket_decisions", "progress"])
def test_the_platform_team_ddl_is_not_a_target(table):
    (ddl,) = (ROOT / "sql").rglob(f"sink_{table}.sql")
    assert not is_target(ddl.read_text())


PROGRESS_INSERT = (ROOT / "sql/insert_progress.sql").read_text()


@pytest.mark.parametrize(
    "sql",
    [PROGRESS_INSERT, PROGRESS_INSERT[PROGRESS_INSERT.index("INSERT INTO") :]],
    ids=["the file", "the statement Terraform runs"],
)
def test_the_progress_insert_is_not_a_target(sql):
    """D-076: Terraform runs it in every environment, and it retracts tombstoned decisions by
    itself. Neither matcher may pick it: it writes progress, not an output table, and it names
    no agent, tool or connection, not even in a string, which `uses_lab_object` counts."""
    assert not writes_output_table(sql)
    assert not uses_lab_object(sql)
    assert not is_target(sql)


def test_progress_is_in_none_of_the_topic_sets_reset_touches():
    # reset matches INSERTs into OUTPUT_TOPICS, tombstones DECISION_TOPICS and empties
    # EMPTIED_TOPICS; the source topics are ops-sim's.
    assert PROGRESS_TOPIC == "progress"
    for topics_ in (OUTPUT_TOPICS, DECISION_TOPICS, EMPTIED_TOPICS, SOURCE_TOPICS):
        assert PROGRESS_TOPIC not in topics_


def test_a_comment_clause_does_not_hide_a_real_use():
    assert uses_lab_object(
        "CREATE TABLE t (a STRING COMMENT 'release_agent') AS SELECT * FROM s, "
        "LATERAL TABLE(AI_RUN_AGENT('health_agent', 'x', 1))"
    )


# --- tombstone_topics: the decision topics are upsert tables (D-076) -----------------


@pytest.fixture
def h(install_fakes):
    return install_fakes(reset, topics=DECISION_TOPICS)


def tombstone(*names: str) -> list[str]:
    return tombstone_topics({}, names or DECISION_TOPICS, "Deleting every decision with a tombstone...")


def test_tombstones_every_key_whose_latest_record_is_live(h, capsys):
    h.kafka.add("ticket_decisions", b"a", b"first")
    h.kafka.add("ticket_decisions", b"b", b"first")
    h.kafka.add("ticket_decisions", b"a", b"rewritten")  # a second run overwrote it: still one key
    h.kafka.add("ticket_decisions", b"c", b"first", partition=1)
    assert tombstone("ticket_decisions") == []
    assert sorted(h.kafka.produced) == [
        ("ticket_decisions", 0, b"a", None),
        ("ticket_decisions", 0, b"b", None),
        ("ticket_decisions", 1, b"c", None),
    ]
    assert "  Topic ticket_decisions: 3 key(s) tombstoned\n" in capsys.readouterr().out
    assert [c.closed for c in h.kafka.consumers] == [True]


def test_skips_a_key_whose_latest_record_is_already_a_tombstone(h, capsys):
    h.kafka.add("patch_decisions", b"gone", b"decision")
    h.kafka.add("patch_decisions", b"gone", None)
    h.kafka.add("patch_decisions", b"back", None)
    h.kafka.add("patch_decisions", b"back", b"replayed")  # decided again after a reset: live
    h.kafka.add("patch_decisions", None, b"keyless")  # older than the upsert tables: no key to delete
    assert tombstone("patch_decisions") == []
    assert h.kafka.produced == [("patch_decisions", 0, b"back", None)]
    assert "  Topic patch_decisions: 1 key(s) tombstoned, 1 already were\n" in capsys.readouterr().out


def test_a_second_reset_in_a_row_tombstones_nothing(h, capsys):
    h.kafka.add("remediation_decisions", b"k", b"decision")
    assert tombstone("remediation_decisions") == []
    assert tombstone("remediation_decisions") == []  # it reads the first run's tombstone back
    assert h.kafka.produced == [("remediation_decisions", 0, b"k", None)]
    assert "  Topic remediation_decisions: 0 key(s) tombstoned, 1 already were\n" in capsys.readouterr().out


def test_copies_the_raw_key_bytes_into_the_partition_they_came_from(h):
    # An Avro key as Flink writes it: the magic byte, the schema id, then window_end and
    # service_name. It is copied as it is, never decoded or serialized again, and goes back to its
    # own partition, whichever partitioner wrote it.
    key = b"\x00\x00\x01\x86\xa1\xd2\x8f\xe9\xa8\xc6\x65\x16web-gateway"
    h.kafka.add("remediation_decisions", key, b"decision", partition=1)
    assert tombstone("remediation_decisions") == []
    assert h.kafka.produced == [("remediation_decisions", 1, key, None)]


@pytest.mark.parametrize("failure", ["delivery report", "still queued"])
def test_a_tombstone_that_is_not_delivered_is_a_problem(h, capsys, failure):
    from confluent_kafka import KafkaError

    h.kafka.add("ticket_decisions", b"a", b"decision")
    h.kafka.add("ticket_decisions", b"b", b"decision")
    if failure == "delivery report":
        h.kafka.delivery_error = KafkaError(KafkaError._MSG_TIMED_OUT)
    else:
        h.kafka.undelivered = 1
    assert tombstone("ticket_decisions", "patch_decisions") == ["could not tombstone every key of ticket_decisions"]
    out = capsys.readouterr().out
    if failure == "delivery report":
        assert "  Topic ticket_decisions: 2 of 2 tombstone(s) not delivered (" in out and "Message timed out" in out
    else:
        assert "  Topic ticket_decisions: 1 of 2 tombstone(s) not delivered (still queued after 30 s)" in out
    # The next topic is still done, and a tombstone still queued from ticket_decisions does not
    # count against it.
    assert "  Topic patch_decisions: 0 key(s) tombstoned" in out


def test_a_missing_topic_is_a_problem_and_the_others_are_still_tombstoned(install_fakes, capsys):
    h = install_fakes(reset, topics=("remediation_decisions", "patch_decisions"))
    h.kafka.add("patch_decisions", b"k", b"decision")
    assert tombstone() == ["topic ticket_decisions is missing"]
    assert "  Topic ticket_decisions: MISSING — ask your platform team to re-apply" in capsys.readouterr().out
    assert h.kafka.produced == [("patch_decisions", 0, b"k", None)]


def test_a_transaction_marker_at_the_end_does_not_stall_the_read(h):
    # The partition's last offset is a commit or abort marker, which no consumer gets as a record:
    # the partition-EOF event ends the read instead.
    h.kafka.add("ticket_decisions", b"k", b"decision")
    h.kafka.add_marker("ticket_decisions")
    assert tombstone("ticket_decisions") == []
    assert h.kafka.produced == [("ticket_decisions", 0, b"k", None)]


def test_a_read_that_never_reaches_the_end_is_a_problem_and_tombstones_nothing(h, monkeypatch, capsys):
    # A key the read missed could be live; `reset` run again starts over and skips what is done.
    monkeypatch.setattr(topics, "TOMBSTONE_READ_SECONDS", 0.05)
    h.kafka.eof = False
    h.kafka.add("ticket_decisions", b"k", b"decision")
    h.kafka.add_marker("ticket_decisions")
    assert tombstone("ticket_decisions") == ["could not read ticket_decisions to its end"]
    assert h.kafka.produced == []
    assert "  Topic ticket_decisions: not read to its end within 0 s, so nothing was tombstoned" in (
        capsys.readouterr().out
    )


def test_the_consumer_reads_uncommitted_with_a_fresh_group_and_the_admin_clients_credentials(monkeypatch):
    import confluent_kafka
    import confluent_kafka.admin

    configs: dict[str, list[dict]] = {"admin": [], "consumer": [], "producer": []}
    monkeypatch.setattr(confluent_kafka.admin, "AdminClient", configs["admin"].append)
    monkeypatch.setattr(confluent_kafka, "Consumer", configs["consumer"].append)
    monkeypatch.setattr(confluent_kafka, "Producer", configs["producer"].append)
    card = {
        "AIOPS_KAFKA_BOOTSTRAP": "SASL_SSL://pkc-1.example:9092",
        "AIOPS_KAFKA_API_KEY": "key",
        "AIOPS_KAFKA_API_SECRET": "secret",
    }
    topics.kafka_admin(card)
    topics.kafka_producer(card)
    topics.kafka_consumer(card)
    topics.kafka_consumer(card)
    [admin] = configs["admin"]
    assert admin["bootstrap.servers"] == "pkc-1.example:9092" and admin["sasl.username"] == "key"
    assert configs["producer"] == [admin]
    first, second = configs["consumer"]
    assert {k: first[k] for k in admin} == admin
    # A statement reset has just deleted can leave a transaction open: a read-committed consumer
    # would wait at the last stable offset until it timed out.
    assert first["isolation.level"] == "read_uncommitted"
    assert first["enable.auto.commit"] is False
    assert first["enable.partition.eof"] is True  # the end can be a transaction marker
    assert first["group.id"].startswith("aiops-reset-") and second["group.id"] != first["group.id"]


# --- the command ----------------------------------------------------------------------


@pytest.fixture
def run(install_fakes, monkeypatch):
    monkeypatch.setattr(reset, "WAIT_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(reset, "POLL_SECONDS", 0.01)

    def go(
        *,
        statements=(),
        stuck=(),
        topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS),
        records=None,
        use_case=None,
        registry=None,
        shared=False,
    ):
        h = install_fakes(
            reset, statements=list(statements), stuck=stuck, topics=topics, records=records, registry=registry
        )
        if shared:  # the line a shared environment's deploy ends the card with (D-079)
            Path(h.card).write_text(Path(h.card).read_text() + "AIOPS_SHARED_ENV=1\n")
        reset.main(["--creds", h.card, *(["--use-case", use_case] if use_case else [])])
        return h

    return go


def deleted(h) -> set[str]:
    return {name for kind, name in h.events if kind == "deleted"}


def test_deletes_the_output_inserts_and_whatever_uses_a_lab_object_but_not_other_statements(run):
    h = run(
        statements=[
            statement("errors", ERRORS),
            statement("health", HEALTH),
            statement("release", "-- release\n" + AGENT),
            statement("health-agent", AGENT.lower()),
            statement("create-release", CREATE_RELEASE, phase="COMPLETED"),
            statement("probe", AGENT_PROBE),
            statement("create-tool", CREATE_TOOL, phase="COMPLETED"),
            statement("my-exploration", "SELECT * FROM `service_health` LIMIT 5"),
            statement("other-insert", "INSERT INTO other_table SELECT * FROM service_health"),
            statement("answer-key-watch", "SELECT * FROM answer_key"),
        ],
    )
    assert deleted(h) == {"errors", "health", "release", "health-agent", "create-release", "probe", "create-tool"}
    assert set(h.session.statements) == {"my-exploration", "other-insert", "answer-key-watch"}


def test_deletes_the_section_5_and_6_inserts_too(run):
    # D-068, D-070 and D-073: the P1 and critical filters, the classifier, the responder and the
    # security agent each write their own table.
    h = run(
        statements=[
            statement("p1-filter", P1_FILTER),
            statement("classifier", CLASSIFIER),
            statement("responder", RESPONDER),
            statement("critical-filter", CRITICAL_FILTER),
            statement("security", SECURITY),
            statement("tickets-watch", "SELECT * FROM `support_tickets` WHERE `priority` = 'P1'"),
            statement("scans-watch", "SELECT * FROM `cve_scans` WHERE `cvss_score` >= 9.0"),
        ],
    )
    assert deleted(h) == {"p1-filter", "classifier", "responder", "critical-filter", "security"}
    assert set(h.session.statements) == {"tickets-watch", "scans-watch"}


def test_deletes_statements_that_have_already_finished_too(run):
    # Their old copies would otherwise pile up in the statement list, one per iteration.
    h = run(
        statements=[
            statement("done", HEALTH, phase="COMPLETED"),
            statement("failed", AGENT, phase="FAILED"),
            statement("stopped", HEALTH, phase="STOPPED"),
            statement("live", HEALTH, phase="DEGRADED"),
            statement("old-select", "SELECT 1", phase="COMPLETED"),
        ],
    )
    assert deleted(h) == {"done", "failed", "stopped", "live"}
    assert set(h.session.statements) == {"old-select"}


def test_names_all_eight_tables_when_it_deletes(run, capsys):
    run(statements=[statement("security", SECURITY)])
    out = capsys.readouterr().out
    assert (
        "write service_error_rate, service_health, remediation_decisions, p1_tickets, ticket_triage, "
        "ticket_decisions, critical_cves or patch_decisions, or use a lab agent, tool or connection:" in out
    )


def test_deletes_then_drops_then_tombstones_the_decisions_then_empties_the_other_output_topics(run):
    # One live decision in each decision topic: each gets its tombstone, and no decision topic is
    # emptied, since delete-records would leave Flink's state downstream as it was (D-076).
    live = {topic: [(f"{topic}-key".encode(), b"decision")] for topic in DECISION_TOPICS}
    h = run(statements=[statement("health", HEALTH), statement("agent", AGENT)], records=live)
    assert h.session.submitted == DROPS
    assert not any("TABLE" in sql for sql in h.session.submitted)  # the tables are the platform team's
    assert [(topic, key, value) for topic, _, key, value in h.kafka.produced] == [
        (topic, f"{topic}-key".encode(), None) for topic in DECISION_TOPICS
    ]
    assert sorted(h.admin.emptied) == sorted(EMPTIED_TOPICS)
    assert [kind for kind, _ in h.events] == [
        "deleted",
        "deleted",
        *["tombstoned"] * len(DECISION_TOPICS),
        *["emptied"] * len(EMPTIED_TOPICS),
    ]


def test_calls_each_helper_with_its_own_topics(install_fakes, monkeypatch):
    calls = []
    monkeypatch.setattr(reset, "tombstone_topics", lambda card, ts, heading: calls.append(("tombstone", ts)) or [])
    monkeypatch.setattr(reset, "empty_topics", lambda card, ts, heading: calls.append(("empty", ts)) or [])
    h = install_fakes(reset, topics=OUTPUT_TOPICS)
    reset.main(["--creds", h.card])
    assert calls == [("tombstone", DECISION_TOPICS), ("empty", EMPTIED_TOPICS)]


def test_leaves_the_progress_insert_running_and_its_topic_alone(run):
    # D-076: the decisions it counted are tombstoned, so its counts come down by themselves.
    h = run(
        statements=[statement("insert-progress", PROGRESS_INSERT), statement("health", HEALTH)],
        topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS, PROGRESS_TOPIC),
        records={PROGRESS_TOPIC: [(b"web-gateway", b"score")]},
    )
    assert deleted(h) == {"health"}
    assert "insert-progress" in h.session.statements
    assert PROGRESS_TOPIC not in h.admin.emptied
    assert all(topic != PROGRESS_TOPIC for topic, *_ in h.kafka.produced)


def test_never_empties_or_tombstones_a_source_topic(run):
    h = run(statements=[statement("health", HEALTH)], records={"answer_key": [(b"INC0042", b"incident")]})
    assert not set(h.admin.emptied) & set(SOURCE_TOPICS)
    assert h.kafka.produced == []


def test_a_tombstone_that_is_not_delivered_is_a_problem_and_exits_nonzero(install_fakes, capsys):
    h = install_fakes(reset, topics=OUTPUT_TOPICS, records={"ticket_decisions": [(b"k", b"v")]})
    h.kafka.undelivered = 1
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card])
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert "reset finished with problems: could not tombstone every key of ticket_decisions" in out
    assert sorted(h.admin.emptied) == sorted(EMPTIED_TOPICS)  # the rest still happened
    assert "Next, run your statements again" not in out


def test_leaves_the_generator_state_alone_even_while_ops_sim_runs(install_fakes, monkeypatch, tmp_path):
    # ops-sim keeps producing into the source topics throughout the workshop; its state numbers
    # past them (D-046, D-067, D-068, D-070), so it stays, and there is no ops-sim guard.
    monkeypatch.setattr(reset, "_local_ops_sim", lambda: ["123  uv run ops-sim"], raising=False)
    path = state_path(tmp_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('{"incident_counter": 7, "next_finding_number": 124}')
    before = path.read_text()
    h = install_fakes(reset, topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS))
    reset.main(["--creds", h.card])
    assert path.read_text() == before
    assert sorted(h.admin.emptied) == sorted(EMPTIED_TOPICS)


def test_a_statement_that_never_goes_away_means_nothing_is_dropped_or_emptied(install_fakes, monkeypatch, capsys):
    monkeypatch.setattr(reset, "WAIT_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(reset, "POLL_SECONDS", 0.01)
    h = install_fakes(
        reset,
        statements=[statement("health", HEALTH), statement("agent", AGENT)],
        stuck=("agent",),
        topics=OUTPUT_TOPICS,
    )
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card])
    assert exit_.value.code == 1
    assert h.admin.emptied == []  # a running INSERT would write into the topic again
    assert h.session.submitted == []  # and nothing was dropped
    out = capsys.readouterr().out
    assert "Nothing was dropped or emptied" in out and "agent" in out
    assert "INSERT INTO `remediation_decisions` SELECT 1;" in out  # its SQL was still printed


def test_nothing_to_delete_still_drops_and_empties_and_exits_zero(run, capsys):
    h = run(statements=[statement("explore", "SELECT 1")])
    assert sorted(h.admin.emptied) == sorted(EMPTIED_TOPICS)
    assert h.session.submitted == DROPS
    assert not any(kind == "deleted" for kind, _ in h.events)
    assert "No statement writes" in capsys.readouterr().out


@pytest.mark.parametrize("failing", ["security_agent", "patch_agent_tool"])
def test_a_drop_that_fails_is_a_problem_and_the_rest_still_happen(install_fakes, monkeypatch, capsys, failing):
    h = install_fakes(reset, topics=OUTPUT_TOPICS)

    def wait(name, timeout=180):  # that one DROP fails, every other one completes
        sql = h.session.submitted[int(name.rsplit("-", 1)[1]) - 1]
        return {"status": {"phase": "FAILED" if f"`{failing}`" in sql else "COMPLETED"}}

    monkeypatch.setattr(h.session, "wait", wait)
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card])
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert len(h.session.submitted) == 7
    assert f"  {failing}: FAILED" in out
    assert f"reset finished with problems: drop {failing}" in out
    assert sorted(h.admin.emptied) == sorted(EMPTIED_TOPICS)
    assert "Next, run your statements again" not in out


def test_a_missing_topic_is_reported_and_exits_nonzero(run, capsys):
    with pytest.raises(SystemExit) as exit_:
        run(topics=("service_health",))
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert "Topic remediation_decisions: MISSING" in out
    assert "Topic service_health: cleared" in out


def test_prints_each_deleted_statement_then_the_drops_then_what_was_tombstoned_and_emptied(run, capsys):
    run(statements=[statement("health-1", HEALTH), statement("agent-1", AGENT)])
    out = capsys.readouterr().out
    # the SQL of every deleted statement, in full
    assert "--- health-1 ---" in out and "WITH enriched AS (SELECT 1) SELECT * FROM enriched;" in out
    assert "--- agent-1 ---" in out and AGENT in out
    positions = [
        out.index("health-1"),
        out.index("Dropping the 5 agents..."),
        out.index("  security_agent: dropped"),
        out.index("Dropping lab 6.2's tool and connection..."),
        out.index("  patch_agent_connection: dropped"),
        out.index("Deleting every decision with a tombstone"),
        out.index("Topic remediation_decisions: 0 key(s) tombstoned"),
        out.index("Topic patch_decisions: 0 key(s) tombstoned"),
        out.index("Emptying the other output topics"),
        out.index("Topic service_health: cleared"),
        out.index("Topic critical_cves: cleared"),
        out.index("Next, run your statements again"),
    ]
    assert positions == sorted(positions)


def test_the_next_steps_name_every_create_and_insert_in_lab_order(run, capsys):
    run(statements=[])
    out = capsys.readouterr().out
    tail = out[out.index("Next, run your statements again") :]
    files = (
        "2.2_service_error_rate.sql",
        "2.5_service_health.sql",
        "4.2_release_agent.sql",
        "4.2_health_agent.sql",
        "4.3_insert_release_agent.sql",
        "4.3_insert_health_agent.sql",
        "5.1_p1_tickets.sql",
        "5.2_ticket_classifier.sql",
        "5.2_insert_ticket_classifier.sql",
        "5.3_ticket_responder.sql",
        "5.3_insert_ticket_responder.sql",
        "6.1_critical_cves.sql",
        "uv run patch-agent",
        "6.2_patch_agent_tool.sql",
        "6.3_security_agent.sql",
        "6.4_insert_security_agent.sql",
    )
    steps = [tail.index(f) for f in files]
    assert steps == sorted(steps)
    # The steps name no other file, and every one they name is in sql/: D-072 renamed two.
    named = set(re.findall(r"\b\d\.\d_\w+\.sql\b", tail))
    assert named == {f for f in files if f.endswith(".sql")}
    assert all(any((ROOT / "sql").rglob(name)) for name in named)
    # D-071: every INSERT reads from the earliest offset, so only CREATE before INSERT matters.
    assert "earliest" in tail and "CREATE before INSERT" in tail
    assert "new\n     tunnel URL" in tail
    assert "6.4 writes FAILED for every replayed finding" in tail
    assert "24 hours" in tail and "the ops wall shows misses until they have\ncaught up" in tail
    # D-076: why the decisions were tombstoned and not emptied.
    flat = " ".join(tail.split())
    assert "remediation_decisions, ticket_decisions and patch_decisions were deleted with a tombstone per key" in flat
    assert "upsert tables, and Flink reads a tombstone as a DELETE" in flat
    assert tail.index("caught up") < tail.index("Restart the ops wall")


def test_help_explains_the_command(capsys):
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--help"])
    assert exit_.value.code == 0
    out = " ".join(capsys.readouterr().out.split())  # argparse wraps to the terminal's width
    assert "service_health" in out and "remediation_decisions" in out and "ticket_decisions" in out
    assert "critical_cves" in out and "patch_decisions" in out
    assert "with a tombstone" in out and "empty the other five topics" in out
    assert "source topics" in out and "ops-sim" in out
    assert "Run" in out


# --- reset --use-case: one use case's statements, objects, topics and decisions (D-079) --------

USE_CASES = ("web-gateway", "payments", "checkout", "code-security")


def _statements_in(path: Path) -> list[tuple[str, str]]:
    """(name, SQL) of each statement in a sql/ file, with the comments above it, as an attendee
    pastes it. A file holds one, named by the file, except 6.2: its connection and its tool, split
    at the blank line after the first one's semicolon, are `file#1` and `file#2`."""
    parts = [
        part
        for part in re.split(r"(?<=;)\n\s*\n", path.read_text())
        if any(line.strip() and not line.lstrip().startswith("--") for line in part.splitlines())
    ]
    if len(parts) == 1:
        return [(path.name, parts[0])]
    return [(f"{path.name}#{n}", part) for n, part in enumerate(parts, 1)]


# Every lab statement under sql/, the platform's (its fourteen CREATE TABLEs and its progress INSERT
# from sql/, and its model, which only its Terraform holds), and two that no use case owns.
EVERY_STATEMENT = [
    *(s for path in sorted((ROOT / "sql").rglob("*.sql")) for s in _statements_in(path)),
    (
        "create-model",
        "CREATE MODEL IF NOT EXISTS `llm_textgen_model` INPUT (prompt STRING) OUTPUT (response STRING) "
        "WITH ('provider' = 'confluent', 'task' = 'text_generation');",
    ),
    ("unrelated-insert", "INSERT INTO other_table SELECT * FROM service_health"),
    ("decisions-of-no-agent", AGENT),  # an INSERT INTO remediation_decisions that names neither agent
]
# Decision 16's table, by sql/ file. The two 4.3 INSERTs both write remediation_decisions: each
# goes with the agent it names.
SCOPED_TARGETS = {
    "web-gateway": {"2.2_service_error_rate.sql", "4.2_release_agent.sql", "4.3_insert_release_agent.sql"},
    "payments": {"2.5_service_health.sql", "4.2_health_agent.sql", "4.3_insert_health_agent.sql"},
    "checkout": {
        "5.1_p1_tickets.sql",
        "5.2_ticket_classifier.sql",
        "5.2_insert_ticket_classifier.sql",
        "5.3_ticket_responder.sql",
        "5.3_insert_ticket_responder.sql",
    },
    "code-security": {
        "6.1_critical_cves.sql",
        "6.2_patch_agent_tool.sql#1",
        "6.2_patch_agent_tool.sql#2",
        "6.3_security_agent.sql",
        "6.4_insert_security_agent.sql",
    },
}


def test_the_statement_list_holds_every_sql_file_and_6_2_as_two():
    assert {name.split("#")[0] for name, _ in EVERY_STATEMENT} >= {p.name for p in (ROOT / "sql").rglob("*.sql")}
    two = [sql for name, sql in EVERY_STATEMENT if name.startswith("6.2_")]
    assert [re.search(r"^CREATE \w+", sql, re.MULTILINE).group() for sql in two] == ["CREATE CONNECTION", "CREATE TOOL"]


def test_every_output_table_and_lab_object_is_one_use_cases_and_only_remediation_decisions_is_shared():
    from scripts.common.lab_objects import LAB_OBJECT_NAMES

    assert tuple(reset.USE_CASES) == USE_CASES
    tables = [table for case in reset.USE_CASES.values() for table in case.tables]
    assert sorted(tables) == sorted(set(OUTPUT_TOPICS) - {"remediation_decisions"})
    shared = {name: case.shares for name, case in reset.USE_CASES.items() if case.shares}
    assert shared == {"web-gateway": ("remediation_decisions",), "payments": ("remediation_decisions",)}
    assert sorted(o for case in reset.USE_CASES.values() for o in case.objects) == sorted(LAB_OBJECT_NAMES)


@pytest.mark.parametrize("use_case", USE_CASES)
def test_a_use_case_targets_its_own_statements_among_every_statement_in_sql(use_case):
    assert {name for name, sql in EVERY_STATEMENT if is_target(sql, use_case)} == SCOPED_TARGETS[use_case]


def test_without_a_use_case_every_use_cases_statements_are_targets_and_one_that_names_no_agent_too():
    every_use_case = set().union(*SCOPED_TARGETS.values())
    assert {name for name, sql in EVERY_STATEMENT if is_target(sql)} == every_use_case | {"decisions-of-no-agent"}


@pytest.mark.parametrize(
    ("path", "owner"),
    [("4.3_insert_release_agent.sql", "web-gateway"), ("4.3_insert_health_agent.sql", "payments")],
)
def test_each_4_3_insert_goes_to_the_use_case_of_the_agent_it_names_and_no_other(path, owner):
    sql = (ROOT / "sql" / owner / path).read_text()
    assert [use_case for use_case in USE_CASES if is_target(sql, use_case)] == [owner]


@pytest.mark.parametrize(
    "sql", [AGENT, "INSERT INTO remediation_decisions SELECT * FROM t, LATERAL TABLE(AI_RUN_AGENT('mine', 'x', 1))"]
)
def test_an_insert_into_remediation_decisions_that_names_neither_agent_is_no_use_cases(sql):
    # Its decisions could be anyone's, so a scoped reset leaves it; the plain reset still deletes it.
    assert [use_case for use_case in USE_CASES if is_target(sql, use_case)] == []
    assert is_target(sql)


@pytest.mark.parametrize("use_case", USE_CASES)
def test_the_progress_insert_is_never_a_use_cases_target(use_case):
    assert not is_target(PROGRESS_INSERT, use_case)
    assert not is_target(PROGRESS_INSERT[PROGRESS_INSERT.index("INSERT INTO") :], use_case)


_TS = {"type": "long", "logicalType": "local-timestamp-millis"}  # a TIMESTAMP(3) (D-027)
# remediation_decisions' key as Confluent Cloud registers it from sql/sink_remediation_decisions.sql:
# the primary key's columns, in order (D-076).
DECISIONS_KEY_SCHEMA = {
    "type": "record",
    "name": "remediation_decisions_key",
    "namespace": "org.apache.flink.avro.generated.record",
    "fields": [{"name": "window_end", "type": _TS}, {"name": "service_name", "type": "string"}],
}
W1, W2, W3 = (datetime(2026, 12, 8, 10, 0, s) for s in (0, 10, 20))  # naive: TIMESTAMP(3)s


@pytest.fixture
def registry() -> SchemaRegistryClient:
    sr = SchemaRegistryClient.new_client({"url": "mock://"})
    sr.register_schema("remediation_decisions-key", Schema(json.dumps(DECISIONS_KEY_SCHEMA), "AVRO"))
    return sr


def decision_key(sr, service: str, window_end: datetime) -> bytes:
    """A remediation_decisions key as Flink writes it: Avro, after the magic byte and the schema id."""
    ser = AvroSerializer(sr, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True})
    key = {"window_end": window_end, "service_name": service}
    return ser(key, SerializationContext("remediation_decisions", MessageField.KEY))


@pytest.mark.parametrize("use_case", USE_CASES)
def test_a_scoped_reset_deletes_its_statements_and_leaves_every_other_one(run, registry, use_case):
    h = run(statements=[statement(name, sql) for name, sql in EVERY_STATEMENT], use_case=use_case, registry=registry)
    assert deleted(h) == SCOPED_TARGETS[use_case]
    assert set(h.session.statements) == {name for name, _ in EVERY_STATEMENT} - SCOPED_TARGETS[use_case]


@pytest.mark.parametrize(
    ("use_case", "drops"),
    [
        ("web-gateway", ["DROP AGENT IF EXISTS `release_agent`;"]),
        ("payments", ["DROP AGENT IF EXISTS `health_agent`;"]),
        ("checkout", ["DROP AGENT IF EXISTS `ticket_classifier`;", "DROP AGENT IF EXISTS `ticket_responder`;"]),
        (
            # D-070's order: the agent uses the tool, and the tool the connection.
            "code-security",
            [
                "DROP AGENT IF EXISTS `security_agent`;",
                "DROP TOOL IF EXISTS `patch_agent_tool`;",
                "DROP CONNECTION IF EXISTS `patch_agent_connection`;",
            ],
        ),
    ],
)
def test_a_scoped_reset_drops_its_own_objects_in_order(run, registry, use_case, drops):
    assert run(use_case=use_case, registry=registry).session.submitted == drops


@pytest.mark.parametrize(
    ("use_case", "emptied"),
    [
        ("web-gateway", ["service_error_rate"]),
        ("payments", ["service_health"]),
        ("checkout", ["p1_tickets", "ticket_triage"]),
        ("code-security", ["critical_cves"]),
    ],
)
def test_a_scoped_reset_empties_its_own_append_topics_only(run, registry, use_case, emptied):
    assert run(use_case=use_case, registry=registry).admin.emptied == emptied


@pytest.mark.parametrize(
    ("use_case", "table"), [("checkout", "ticket_decisions"), ("code-security", "patch_decisions")]
)
def test_checkout_and_code_security_tombstone_every_live_key_of_their_decision_table(run, registry, use_case, table):
    # Raw keys, not Avro: these two own their tables, so nothing is decoded.
    records = {topic: [(f"{topic}-a".encode(), b"decision")] for topic in DECISION_TOPICS}
    records[table] += [(f"{table}-b".encode(), b"decision"), (f"{table}-gone".encode(), None)]
    h = run(use_case=use_case, records=records, registry=registry)
    assert h.kafka.produced == [(table, 0, f"{table}-a".encode(), None), (table, 0, f"{table}-b".encode(), None)]


@pytest.mark.parametrize(("use_case", "other"), [("web-gateway", "payments"), ("payments", "web-gateway")])
def test_web_gateway_and_payments_tombstone_only_their_own_live_keys_in_remediation_decisions(
    run, registry, capsys, use_case, other
):
    mine = [decision_key(registry, use_case, w) for w in (W1, W2)]
    mine_gone = decision_key(registry, use_case, W3)
    theirs = [decision_key(registry, other, w) for w in (W1, W3)]
    records = {
        "remediation_decisions": [
            (mine[0], b"decision"),
            (theirs[0], b"decision"),
            (mine_gone, b"decision"),
            (mine_gone, None),  # an earlier reset deleted it
            (mine[1], b"decision"),
            (theirs[1], b"decision"),
        ],
        "ticket_decisions": [(b"t", b"decision")],
        "patch_decisions": [(b"p", b"decision")],
    }
    h = run(use_case=use_case, records=records, registry=registry)
    # Byte for byte the keys Flink wrote: they are decoded only to choose.
    assert h.kafka.produced == [("remediation_decisions", 0, key, None) for key in mine]
    assert (
        f"  Topic remediation_decisions: 2 key(s) of {use_case} tombstoned, 1 already were, "
        "2 of other services left alone\n" in capsys.readouterr().out
    )


def test_a_key_that_does_not_decode_is_a_problem_and_nothing_in_that_topic_is_tombstoned(
    install_fakes, registry, capsys
):
    h = install_fakes(reset, topics=DECISION_TOPICS, registry=registry)
    h.kafka.add("remediation_decisions", decision_key(registry, "payments", W1), b"decision")
    h.kafka.add("remediation_decisions", b"not avro", b"decision")
    [problem] = tombstone_topics({}, ("remediation_decisions",), "Deleting...", service_name="payments")
    assert problem.startswith("could not tombstone remediation_decisions (")
    assert h.kafka.produced == []
    assert "  Topic remediation_decisions: failed (" in capsys.readouterr().out


def test_a_scoped_reset_deletes_then_drops_then_tombstones_then_empties(run, registry):
    records = {"remediation_decisions": [(decision_key(registry, "web-gateway", W1), b"decision")]}
    release = (ROOT / "sql/web-gateway/4.3_insert_release_agent.sql").read_text()
    h = run(
        statements=[statement("errors", ERRORS), statement("release", release)],
        records=records,
        use_case="web-gateway",
        registry=registry,
    )
    assert [kind for kind, _ in h.events] == ["deleted", "deleted", "tombstoned", "emptied"]
    assert h.session.submitted == ["DROP AGENT IF EXISTS `release_agent`;"]


@pytest.mark.parametrize("use_case", USE_CASES)
def test_a_scoped_reset_leaves_the_sources_the_progress_insert_and_its_table_alone(run, registry, use_case):
    h = run(
        statements=[statement("insert-progress", PROGRESS_INSERT)],
        topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS, PROGRESS_TOPIC),
        records={PROGRESS_TOPIC: [(b"web-gateway", b"score")], "answer_key": [(b"INC0042", b"incident")]},
        use_case=use_case,
        registry=registry,
    )
    assert deleted(h) == set()
    assert not set(h.admin.emptied) & {*SOURCE_TOPICS, PROGRESS_TOPIC}
    assert h.kafka.produced == []


def test_a_scoped_reset_says_whose_statements_it_deletes(run, registry, capsys):
    run(statements=[statement("responder", RESPONDER)], use_case="checkout", registry=registry)
    run(use_case="web-gateway", registry=registry)
    out = " ".join(capsys.readouterr().out.split())
    assert (
        "Deleting 1 checkout statement(s) that write p1_tickets, ticket_triage or ticket_decisions, or use "
        "ticket_classifier or ticket_responder:" in out
    )
    assert "No web-gateway statement writes service_error_rate, or uses release_agent." in out


def test_a_stuck_scoped_reset_says_to_run_it_again_with_its_use_case(install_fakes, monkeypatch, capsys):
    monkeypatch.setattr(reset, "WAIT_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(reset, "POLL_SECONDS", 0.01)
    h = install_fakes(reset, statements=[statement("errors", ERRORS)], stuck=("errors",), topics=OUTPUT_TOPICS)
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--creds", h.card, "--use-case", "web-gateway"])
    assert exit_.value.code == 1
    assert h.session.submitted == [] and h.admin.emptied == []
    assert "then run `uv run reset --use-case web-gateway` again" in capsys.readouterr().out


# The files the scoped next steps name, in lab order: CREATE before INSERT.
SCOPED_FILES = {
    "web-gateway": ("2.2_service_error_rate.sql", "4.2_release_agent.sql", "4.3_insert_release_agent.sql"),
    "payments": ("2.5_service_health.sql", "4.2_health_agent.sql", "4.3_insert_health_agent.sql"),
    "checkout": (
        "5.1_p1_tickets.sql",
        "5.2_ticket_classifier.sql",
        "5.2_insert_ticket_classifier.sql",
        "5.3_ticket_responder.sql",
        "5.3_insert_ticket_responder.sql",
    ),
    "code-security": (
        "6.1_critical_cves.sql",
        "6.2_patch_agent_tool.sql",
        "6.3_security_agent.sql",
        "6.4_insert_security_agent.sql",
    ),
}


@pytest.mark.parametrize("use_case", USE_CASES)
def test_the_scoped_next_steps_name_the_use_case_its_files_in_lab_order_and_its_score(run, registry, capsys, use_case):
    run(use_case=use_case, registry=registry)
    out = capsys.readouterr().out
    tail = out[out.index("Next, run") :]
    flat = " ".join(tail.split())
    assert f"Next, run {use_case}'s statements again" in flat and "CREATE before INSERT" in flat
    steps = [tail.index(f) for f in SCOPED_FILES[use_case]]
    assert steps == sorted(steps)
    named = set(re.findall(r"\b\d\.\d_\w+\.sql\b", tail))
    assert named == set(SCOPED_FILES[use_case])  # and no other use case's
    assert all(any((ROOT / "sql").rglob(name)) for name in named)
    # Decision 17: its row in the score drops back, then climbs as the replay comes through.
    assert f"The {use_case} row in the score drops back" in flat and "climb" in flat


def test_the_code_security_next_steps_want_the_patch_agent_up_before_6_2(run, registry, capsys):
    run(use_case="code-security", registry=registry)
    out = capsys.readouterr().out
    tail = out[out.index("Next, run") :]
    assert tail.index("uv run patch-agent") < tail.index("6.2_patch_agent_tool.sql")
    assert "6.4 writes FAILED for every replayed finding" in " ".join(tail.split())


# --- a shared environment: the platform team's connection stays (D-079) ----------------------------

# Lab 6.2's connection as the shared root's Terraform runs it (statements.tf): its fixed name
# (D-077), no comments, and the presenter's tunnel URL in place of the placeholder.
TERRAFORM_CONNECTION = (
    "create-patch-agent-connection",
    "CREATE CONNECTION `patch_agent_connection`\nWITH (\n  'type' = 'a2a',\n"
    "  'endpoint' = 'https://patch-agent.example.com',\n  'username' = 'workshop',\n  'password' = 'workshop'\n);\n",
)
LAB_CONNECTION = "6.2_patch_agent_tool.sql#1"  # the lab's own CREATE CONNECTION, as pasted


def test_a_shared_environment_changes_code_security_only_and_only_its_connection_and_next_steps():
    for use_case, case in reset.USE_CASES.items():
        assert reset.scope(use_case, shared=False) == case
        shared = reset.scope(use_case, shared=True)
        assert (shared.tables, shared.shares) == (case.tables, case.shares)
        if use_case != "code-security":
            assert shared == case
    shared = reset.scope("code-security", shared=True)
    assert shared.objects == ("security_agent", "patch_agent_tool")
    assert shared.next_steps != reset.USE_CASES["code-security"].next_steps


def test_in_a_shared_environment_code_security_targets_everything_of_its_own_but_the_connection():
    # 6.2's CREATE TOOL names the connection too, but it is code-security's by the tool it creates.
    # A statement whose only lab object is the connection, Terraform's or one a teammate pasted, stays.
    every = [*EVERY_STATEMENT, TERRAFORM_CONNECTION]
    targets = {name for name, sql in every if is_target(sql, "code-security", shared=True)}
    assert targets == SCOPED_TARGETS["code-security"] - {LAB_CONNECTION}
    assert "6.2_patch_agent_tool.sql#2" in targets


def test_in_a_per_developer_environment_code_security_still_targets_the_connection():
    every = [*EVERY_STATEMENT, TERRAFORM_CONNECTION]
    for shared in ({}, {"shared": False}):
        targets = {name for name, sql in every if is_target(sql, "code-security", **shared)}
        assert targets == SCOPED_TARGETS["code-security"] | {TERRAFORM_CONNECTION[0]}


@pytest.mark.parametrize("use_case", ["web-gateway", "payments", "checkout"])
def test_a_shared_environment_targets_the_same_statements_for_every_other_use_case(use_case):
    every = [*EVERY_STATEMENT, TERRAFORM_CONNECTION]
    assert {name for name, sql in every if is_target(sql, use_case, shared=True)} == SCOPED_TARGETS[use_case]


def _code_security_statements() -> list[dict]:
    """Terraform's completed CREATE CONNECTION, then the team's 6.1 to 6.4 (6.2's CREATE TOOL only, as
    the shared README says), and one statement of another use case."""
    mine = [statement(name, sql) for name, sql in EVERY_STATEMENT if name in SCOPED_TARGETS["code-security"]]
    return [
        statement(*TERRAFORM_CONNECTION, phase="COMPLETED"),
        *(st for st in mine if st["name"] != LAB_CONNECTION),
        statement("responder", RESPONDER),
    ]


def test_a_shared_code_security_reset_leaves_terraforms_connection_and_its_statement(run, registry, capsys):
    h = run(statements=_code_security_statements(), use_case="code-security", shared=True, registry=registry)
    assert deleted(h) == SCOPED_TARGETS["code-security"] - {LAB_CONNECTION}
    assert set(h.session.statements) == {"create-patch-agent-connection", "responder"}
    assert h.session.submitted == ["DROP AGENT IF EXISTS `security_agent`;", "DROP TOOL IF EXISTS `patch_agent_tool`;"]
    out = capsys.readouterr().out
    flat = " ".join(out.split())
    assert (
        "Deleting 4 code-security statement(s) that write critical_cves or patch_decisions, or use "
        "security_agent or patch_agent_tool:" in flat
    )
    positions = [
        out.index("Dropping lab 6.2's tool...\n"),
        out.index("  patch_agent_tool: dropped"),
        out.index("  patch_agent_connection: kept"),
    ]
    assert positions == sorted(positions)
    assert "Terraform" in out[positions[-1] :].splitlines()[0]
    # Everything else is the scoped reset's: its append topic emptied, its decisions tombstoned.
    assert h.admin.emptied == ["critical_cves"]


def test_a_per_developer_code_security_reset_still_deletes_the_connection_and_drops_it(run, registry):
    h = run(statements=_code_security_statements(), use_case="code-security", registry=registry)
    assert deleted(h) == (SCOPED_TARGETS["code-security"] - {LAB_CONNECTION}) | {"create-patch-agent-connection"}
    assert set(h.session.statements) == {"responder"}
    assert h.session.submitted[-1] == "DROP CONNECTION IF EXISTS `patch_agent_connection`;"


def test_the_shared_code_security_next_steps_say_the_connection_stays_and_to_run_only_6_2s_tool(run, registry, capsys):
    run(use_case="code-security", shared=True, registry=registry)
    out = capsys.readouterr().out
    tail = out[out.index("Next, run") :]
    flat = " ".join(tail.split())
    steps = [tail.index(f) for f in SCOPED_FILES["code-security"]]
    assert steps == sorted(steps)
    assert "patch_agent_connection stays" in flat and "CREATE TOOL" in flat
    assert "6.2's connection and tool" not in flat
    assert "presenter" in flat  # whose patch agent it is
    # The rest is every scoped reset's.
    assert "The code-security row in the score drops back" in flat


def test_the_per_developer_code_security_next_steps_are_as_before(run, registry, capsys):
    run(use_case="code-security", registry=registry)
    flat = " ".join(capsys.readouterr().out.split())
    assert "6.2's connection and tool with its tunnel URL (6.2_patch_agent_tool.sql)" in flat
    assert "patch_agent_connection stays" not in flat


def test_help_lists_use_case_and_its_four_values(capsys):
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--help"])
    assert exit_.value.code == 0
    out = " ".join(capsys.readouterr().out.split())
    assert "--use-case {web-gateway,payments,checkout,code-security}" in out


def test_an_unknown_use_case_is_rejected_with_the_four_choices(capsys):
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--use-case", "nonsense"])
    assert exit_.value.code == 2
    err = capsys.readouterr().err
    assert "--use-case" in err and "invalid choice" in err and "nonsense" in err
    assert all(use_case in err for use_case in USE_CASES)
