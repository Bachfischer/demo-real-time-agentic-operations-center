"""`uv run reset` (D-071): which statements it deletes, that nothing is dropped or emptied until
they are gone, and that the source topics, ops-sim and its state are never touched. Driven
through `main(argv)` against a fake Flink session and a fake Kafka admin (the `install_fakes`
fixture in tests/conftest.py), so no network is involved."""

import re
from pathlib import Path

import pytest

from opsgen.state import state_path
from scripts import reset
from scripts.common.topics import SOURCE_TOPICS
from scripts.reset import OUTPUT_TOPICS, is_target, uses_lab_object, writes_output_table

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
        "INSERT INTO ticket_answer_key SELECT 1",
        "SELECT * FROM `critical_cves`",
        "INSERT INTO cve_scans SELECT 1",  # the generator's, like support_tickets
        "INSERT INTO cve_answer_key SELECT 1",
        "INSERT INTO `patch_decisions_backup` SELECT 1",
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


@pytest.mark.parametrize("table", ["remediation_decisions", "ticket_decisions"])
def test_the_platform_team_ddl_is_not_a_target(table):
    assert not is_target((ROOT / "sql" / f"sink_{table}.sql").read_text())


def test_a_comment_clause_does_not_hide_a_real_use():
    assert uses_lab_object(
        "CREATE TABLE t (a STRING COMMENT 'release_agent') AS SELECT * FROM s, "
        "LATERAL TABLE(AI_RUN_AGENT('health_agent', 'x', 1))"
    )


# --- the command ----------------------------------------------------------------------


@pytest.fixture
def run(install_fakes, monkeypatch):
    monkeypatch.setattr(reset, "WAIT_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(reset, "POLL_SECONDS", 0.01)

    def go(*, statements=(), stuck=(), topics=(*SOURCE_TOPICS, *OUTPUT_TOPICS)):
        h = install_fakes(reset, statements=list(statements), stuck=stuck, topics=topics)
        reset.main(["--creds", h.card])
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
            statement("incidents-watch", "SELECT * FROM service_incidents"),
        ],
    )
    assert deleted(h) == {"errors", "health", "release", "health-agent", "create-release", "probe", "create-tool"}
    assert set(h.session.statements) == {"my-exploration", "other-insert", "incidents-watch"}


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


def test_deletes_then_drops_then_empties_exactly_the_output_topics(run):
    h = run(statements=[statement("health", HEALTH), statement("agent", AGENT)])
    assert h.session.submitted == DROPS
    assert not any("TABLE" in sql for sql in h.session.submitted)  # the tables are the platform team's
    assert sorted(h.admin.emptied) == sorted(OUTPUT_TOPICS)
    assert [kind for kind, _ in h.events] == ["deleted", "deleted", *["emptied"] * len(OUTPUT_TOPICS)]


def test_never_empties_a_source_topic(run):
    h = run(statements=[statement("health", HEALTH)])
    assert not set(h.admin.emptied) & set(SOURCE_TOPICS)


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
    assert sorted(h.admin.emptied) == sorted(OUTPUT_TOPICS)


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
    assert sorted(h.admin.emptied) == sorted(OUTPUT_TOPICS)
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
    assert sorted(h.admin.emptied) == sorted(OUTPUT_TOPICS)
    assert "Next, run your statements again" not in out


def test_a_missing_topic_is_reported_and_exits_nonzero(run, capsys):
    with pytest.raises(SystemExit) as exit_:
        run(topics=("service_health",))
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert "Topic remediation_decisions: MISSING" in out
    assert "Topic service_health: cleared" in out


def test_prints_each_deleted_statement_then_the_drops_then_what_was_emptied(run, capsys):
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
        out.index("Topic service_health: cleared"),
        out.index("Topic remediation_decisions: cleared"),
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
    assert all((ROOT / "sql" / name).is_file() for name in named)
    # D-071: every INSERT reads from the earliest offset, so only CREATE before INSERT matters.
    assert "earliest" in tail and "CREATE before INSERT" in tail
    assert "new\n     tunnel URL" in tail
    assert "6.4 writes FAILED for every replayed finding" in tail
    assert "24 hours" in tail and "the ops wall shows misses until they have\ncaught up" in tail
    assert tail.index("caught up") < tail.index("Restart the ops wall")


def test_help_explains_the_command(capsys):
    with pytest.raises(SystemExit) as exit_:
        reset.main(["--help"])
    assert exit_.value.code == 0
    out = " ".join(capsys.readouterr().out.split())  # argparse wraps to the terminal's width
    assert "service_health" in out and "remediation_decisions" in out and "ticket_decisions" in out
    assert "critical_cves" in out and "patch_decisions" in out
    assert "source topics" in out and "ops-sim" in out
    assert "Run" in out
