"""`uv run reset` — start your lab output over while ops-sim keeps producing (D-071).

For iterating on your detection, your filters and your agents: change the SQL, reset, run it
again, and the whole retained history flows through the new version. It:

1. deletes every statement, in any phase, that writes one of the eight lab output tables
   (`INSERT INTO service_error_rate`, `service_health`, `remediation_decisions`, section 5's
   `p1_tickets`, `ticket_triage` and `ticket_decisions`, section 6's `critical_cves` and
   `patch_decisions`) or names one of the five agents, lab 6.2's `patch_agent_tool` or
   `patch_agent_connection` outside a comment (an `AI_RUN_AGENT` SELECT, or the CREATE that
   made the object). It prints each one's SQL first, the way back if the workspace cell is
   gone, then waits until they are gone. If one stays, it drops nothing, deletes no record and
   exits nonzero, because a running INSERT would write into an emptied topic again, or write a
   decision again after its tombstone;
2. drops the five agents, then the tool, then the connection, since each uses the next
   (D-070). `CREATE AGENT`, `CREATE TOOL` and `CREATE CONNECTION` have no `IF NOT EXISTS`, so
   labs 4.2, 5.2, 5.3, 6.2 and 6.3 could not run again otherwise, changed or not;
3. writes a tombstone for every decision in `remediation_decisions`, `ticket_decisions` and
   `patch_decisions` (D-076). They are upsert tables keyed by their leading columns, and Flink
   reads a tombstone as a DELETE of its key, so every statement downstream of them, the
   platform's running score in `progress` among them, takes those decisions back out. Emptying
   the topics would not: a running statement that has already read a record never hears that
   it is gone. The topics are read uncommitted, since a statement just deleted can leave a
   transaction open;
4. empties the other five output topics with delete-records. The tables are the platform
   team's (D-050), so they stay.

It never touches the five source topics ops-sim writes to, ops-sim itself, or the generator's
persisted state: they keep filling throughout the workshop. Nor does it touch the platform's
progress INSERT or the `progress` table it writes (D-076): that INSERT writes no lab output
table and names no lab object, so neither matcher picks it, and it retracts the tombstoned
decisions by itself. Every lab INSERT reads its source
from the earliest offset (D-071), so the INSERTs run again replay up to 24 h of history into
the emptied topics with no duplicates, and write each replayed decision under the key its
tombstone deleted; the agents call the model for every replayed row.
Statements are matched on their SQL text: comments, backticks, catalog and database prefixes
and letter case are ignored. Nothing is rebuilt automatically: the SQL stays in your
workspace, so click Run to start a statement again. For the full wipe, the source topics and
the generator state included, use `uv run reset-all`.

`--use-case web-gateway|payments|checkout|code-security` does all of that for one use case only
(D-079): in a shared environment each team takes one, and a plain reset would wipe every team's
work. USE_CASES holds what each one owns. Its statements are the INSERTs into its own output
tables and whatever names one of its objects; its objects are dropped in the same order; its
append topics are emptied and its decisions tombstoned. Web-gateway and payments share
remediation_decisions: their 4.3 INSERTs are told apart by the agent each names, and their
decisions by the service_name in each key, so each tombstones its own keys only. An INSERT into
remediation_decisions that names neither agent is no use case's: only the plain reset deletes it.
The sources, the progress INSERT and its table stay, as they do for the plain reset, so that use
case's score drops back and climbs again as its statements replay. In a shared environment (a card
with `AIOPS_SHARED_ENV=1`) a reset without `--use-case` refuses, with no `--presenter` way past it:
the presenter's full wipe is `uv run reset-all --presenter`. There, too, code-security leaves lab
6.2's connection alone, and the statement that created it: the platform team's Terraform created it,
to the presenter's patch agent (D-079). `scope` is the one place that rule changes a use case: the
CREATE TOOL statement still goes, by the tool it names, and the next steps say to run only 6.2's
CREATE TOOL.
"""

from __future__ import annotations

import argparse
import re
import sys
import textwrap
from collections.abc import Collection
from dataclasses import dataclass, replace

from dotenv import dotenv_values

from scripts.common.credentials import is_shared_env, resolve_card
from scripts.common.flink import FlinkSession, wait_until_gone
from scripts.common.lab_objects import LAB_OBJECT_NAMES, drop_lab_objects, resettable
from scripts.common.paths import get_project_root
from scripts.common.topics import DECISION_TOPICS, OUTPUT_TOPICS, empty_topics, tombstone_topics

WAIT_TIMEOUT_SECONDS = 60
POLL_SECONDS = 2
# The output topics emptied with delete-records: every one but the upsert decision tables, which
# are tombstoned key by key instead (D-076).
EMPTIED_TOPICS = tuple(t for t in OUTPUT_TOPICS if t not in DECISION_TOPICS)


@dataclass(frozen=True)
class UseCase:
    """What one use case owns, for `reset --use-case` (D-079)."""

    # The output tables only its statements write: an INSERT into one is its own, and each is
    # emptied, or tombstoned whole if it is a decision table.
    tables: tuple[str, ...]
    # The lab objects only it creates and uses: a statement that names one is its own, and each
    # is dropped.
    objects: tuple[str, ...]
    # The decision tables it shares with another use case, keyed by a service_name that is the use
    # case's name: only those keys are tombstoned. An INSERT into one is its own only if it names
    # one of its objects, as each 4.3 INSERT names its agent.
    shares: tuple[str, ...] = ()
    # Its statements to run again, in lab order, worded as `_print_next_steps` words every use
    # case's: what `_print_use_case_next_steps` lists.
    next_steps: tuple[str, ...] = ()
    # The same in a shared environment, where they differ: code-security's, whose connection the
    # platform team's Terraform keeps there (D-079). Empty: as next_steps.
    shared_next_steps: tuple[str, ...] = ()


# Decision 16's table. The names are the ones in `progress` and on the ops wall.
USE_CASES = {
    "web-gateway": UseCase(
        tables=("service_error_rate",),
        objects=("release_agent",),
        shares=("remediation_decisions",),
        next_steps=(
            "  1. 2.2: your `INSERT INTO service_error_rate` (2.2_service_error_rate.sql).",
            "  2. 4.2's release agent (4.2_release_agent.sql), then its 4.3 INSERT (4.3_insert_release_agent.sql).",
        ),
    ),
    "payments": UseCase(
        tables=("service_health",),
        objects=("health_agent",),
        shares=("remediation_decisions",),
        next_steps=(
            "  1. 2.5: your `INSERT INTO service_health` (2.5_service_health.sql).",
            "  2. 4.2's health agent (4.2_health_agent.sql), then its 4.3 INSERT (4.3_insert_health_agent.sql).",
        ),
    ),
    "checkout": UseCase(
        tables=("p1_tickets", "ticket_triage", "ticket_decisions"),
        objects=("ticket_classifier", "ticket_responder"),
        next_steps=(
            "  1. 5.1 (5.1_p1_tickets.sql).",
            "  2. 5.2's agent, then its INSERT (5.2_ticket_classifier.sql, 5.2_insert_ticket_classifier.sql).",
            "  3. 5.3's agent, then its INSERT (5.3_ticket_responder.sql, 5.3_insert_ticket_responder.sql).",
        ),
    ),
    "code-security": UseCase(
        tables=("critical_cves", "patch_decisions"),
        objects=("security_agent", "patch_agent_tool", "patch_agent_connection"),
        next_steps=(
            "  1. 6.1 (6.1_critical_cves.sql).",
            "  2. With `uv run patch-agent` and its tunnel up, 6.2's connection and tool with its tunnel URL",
            "     (6.2_patch_agent_tool.sql), 6.3's agent (6.3_security_agent.sql), and 6.4's INSERT",
            "     (6.4_insert_security_agent.sql). Started before the patch agent and its tunnel are up, 6.4",
            "     writes FAILED for every replayed finding.",
        ),
        shared_next_steps=(
            "  1. 6.1 (6.1_critical_cves.sql).",
            "  2. 6.2's CREATE TOOL only (6.2_patch_agent_tool.sql): patch_agent_connection stays, since the",
            "     platform team's Terraform created it, to the presenter's patch agent. Then 6.3's agent",
            "     (6.3_security_agent.sql) and 6.4's INSERT (6.4_insert_security_agent.sql). The presenter",
            "     keeps `uv run patch-agent` and its tunnel up: a finding decided while they are down is",
            "     written unpatched.",
        ),
    ),
}


def scope(use_case: str, shared: bool) -> UseCase:
    """What `reset --use-case` cleans up: USE_CASES[use_case], or in a shared environment that use
    case less the objects the platform team's Terraform owns there (`resettable`), with its shared
    next steps. The one place a shared environment changes a use case (D-079): only code-security
    changes, keeping lab 6.2's connection and the statement that created it."""
    case = USE_CASES[use_case]
    if not shared:
        return case
    return replace(
        case, objects=resettable(case.objects, shared=True), next_steps=case.shared_next_steps or case.next_steps
    )


# No `--presenter` in it: a plain reset has no way past this guard (D-079).
SHARED_ENV_REFUSAL = (
    "Error: this card is for a shared environment, where a plain reset would delete every team's statements, "
    "agents and decisions.\n"
    f"Start your own use case over instead: `uv run reset --use-case <{'|'.join(USE_CASES)}>`."
)


def _either(names: tuple[str, ...]) -> str:
    """`a`, `a or b`, `a, b or c`."""
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} or {names[-1]}"


_IDENT = r"(?:`[^`]+`|\w+)"
_INSERT_INTO = re.compile(rf"INSERT\s+INTO\s+({_IDENT}(?:\s*\.\s*{_IDENT})*)(?![\w`])", re.IGNORECASE)
_LAB_OBJECT = re.compile(rf"(?<!\w)(?:{'|'.join(LAB_OBJECT_NAMES)})(?!\w)", re.IGNORECASE)
# A column or table COMMENT '...' (quotes doubled inside): the platform team's DDL names the
# agents in them (sink_remediation_decisions.sql), and its CREATE TABLE is not a use (D-050).
_COMMENT_CLAUSE = re.compile(r"(?<!\w)COMMENT\s+'(?:[^']|'')*'", re.IGNORECASE)


def _strip_comments(sql: str) -> str:
    """The SQL with every `--` and `/* */` comment replaced by a space (attendees paste whole
    files). Quoted strings and backticked names are kept as they are, comment marks and all."""
    out: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if c in "'`":
            end = sql.find(c, i + 1)
            end = n if end == -1 else end + 1
            out.append(sql[i:end])
            i = end
        elif sql.startswith("--", i):
            end = sql.find("\n", i)
            i = n if end == -1 else end
            out.append(" ")
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            i = n if end == -1 else end + 2
            out.append(" ")
        else:
            out.append(c)
            i += 1
    return "".join(out)


def writes_output_table(sql: str, tables: Collection[str] = OUTPUT_TOPICS) -> bool:
    """True when the statement is `INSERT INTO <one of tables> ...`: by default every output table
    (OUTPUT_TOPICS), or one use case's.

    Matching is on the text: comments, backticks, catalog and database prefixes and letter case
    are ignored. A SELECT, or an INSERT into another table, is not a target."""
    m = _INSERT_INTO.match(_strip_comments(sql).lstrip())
    if not m:
        return False
    last = re.findall(_IDENT, m.group(1))[-1]
    return last.strip("`").lower() in tables


def uses_lab_object(sql: str, objects: Collection[str] = LAB_OBJECT_NAMES) -> bool:
    """True when the statement names one of `objects` (by default every agent, lab 6.2's tool and
    its connection) as a whole word, in any letter case, outside a comment (quoted, as
    `AI_RUN_AGENT` takes it, counts; a `COMMENT '...'` clause does not)."""
    named = _LAB_OBJECT.findall(_COMMENT_CLAUSE.sub(" ", _strip_comments(sql)))
    return any(name.lower() in objects for name in named)


def is_target(sql: str, use_case: str | None = None, shared: bool = False) -> bool:
    """Whether reset deletes the statement: any lab statement, or with `use_case` that use case's,
    as `scope` gives it for a shared environment or not. A use case's INSERT into a decision table it
    shares is its own by the objects it names."""
    if use_case is None:
        return writes_output_table(sql) or uses_lab_object(sql)
    case = scope(use_case, shared)
    return writes_output_table(sql, case.tables) or uses_lab_object(sql, case.objects)


def _targets(session: FlinkSession, use_case: str | None = None, shared: bool = False) -> list[tuple[str, str]]:
    """(name, SQL) of every statement, in any phase, that writes an output table or uses a lab
    object, or with `use_case`, one of that use case's."""
    found = []
    for st in session.list_statements():
        sql = st.get("spec", {}).get("statement", "") or ""
        if is_target(sql, use_case, shared):
            found.append((st.get("name", ""), sql))
    return found


def _scope_words(use_case: str | None, shared: bool = False) -> tuple[str, str, str]:
    """Whose statements reset deletes, the tables they write and what they use, for its messages."""
    if use_case is None:
        return "", _either(OUTPUT_TOPICS), "a lab agent, tool or connection"
    case = scope(use_case, shared)
    return f"{use_case} ", _either(case.tables), _either(case.objects)


def _clean_up(session: FlinkSession, card: dict, use_case: str | None, shared: bool = False) -> list[str]:
    """Steps 2 to 4, once the statements are gone: drop the objects, tombstone the decisions and
    empty the other output topics, every use case's or `use_case`'s only. Returns the problems.
    In a shared environment `drop_lab_objects` keeps what `resettable` keeps, as `scope` does."""
    if use_case is None:
        problems = drop_lab_objects(session, label="aiops-reset")
        problems += tombstone_topics(
            card, DECISION_TOPICS, "Deleting every decision with a tombstone (upsert tables, so Flink retracts them)..."
        )
        return problems + empty_topics(card, EMPTIED_TOPICS, "Emptying the other output topics (the tables stay)...")
    case = USE_CASES[use_case]
    problems = drop_lab_objects(session, label="aiops-reset", only=case.objects, shared=shared)
    owned = tuple(t for t in case.tables if t in DECISION_TOPICS)
    if owned:
        problems += tombstone_topics(
            card,
            owned,
            f"Deleting {use_case}'s decisions with a tombstone (an upsert table, so Flink retracts them)...",
        )
    for table in case.shares:
        problems += tombstone_topics(
            card,
            (table,),
            f"Deleting {use_case}'s decisions with a tombstone (its own keys only, so Flink retracts them)...",
            service_name=use_case,
        )
    emptied = tuple(t for t in case.tables if t in EMPTIED_TOPICS)
    return problems + empty_topics(card, emptied, f"Emptying {use_case}'s other output topics (the tables stay)...")


def _print_next_steps() -> None:
    print("\nNext, run your statements again with Run in the Flink workspace. Every INSERT reads from the")
    print("earliest offset, so the only rule is CREATE before INSERT. In lab order:")
    print("  1. 2.2 and 2.5: your `INSERT INTO service_error_rate` (2.2_service_error_rate.sql) and")
    print("     `INSERT INTO service_health` (2.5_service_health.sql).")
    print("  2. 4.2's agents (4.2_release_agent.sql, 4.2_health_agent.sql), then 4.3's INSERTs")
    print("     (4.3_insert_release_agent.sql, 4.3_insert_health_agent.sql).")
    print("  3. 5.1 (5.1_p1_tickets.sql).")
    print("  4. 5.2's agent, then its INSERT (5.2_ticket_classifier.sql, 5.2_insert_ticket_classifier.sql).")
    print("  5. 5.3's agent, then its INSERT (5.3_ticket_responder.sql, 5.3_insert_ticket_responder.sql).")
    print("  6. 6.1 (6.1_critical_cves.sql).")
    print("  7. Start `uv run patch-agent` and its tunnel, then 6.2's connection and tool with the new")
    print("     tunnel URL (6.2_patch_agent_tool.sql), 6.3's agent (6.3_security_agent.sql), and 6.4's")
    print("     INSERT (6.4_insert_security_agent.sql). Started before the patch agent and its tunnel")
    print("     are up, 6.4 writes FAILED for every replayed finding.")
    print("\nEach INSERT replays up to 24 hours of history. The agents call the model for every replayed")
    print("anomaly, P1 ticket and critical finding first, so the ops wall shows misses until they have")
    print("caught up.")
    print("\nThe decisions in remediation_decisions, ticket_decisions and patch_decisions were deleted with a")
    print("tombstone per key, not emptied: they are upsert tables, and Flink reads a tombstone as a DELETE,")
    print("so whatever counts them takes them back out. Each replayed decision writes its key again.")
    print("\nRestart the ops wall (Ctrl-C, then `uv run ops-wall`) for a clean view.")


def _print_use_case_next_steps(use_case: str, shared: bool = False) -> None:
    case = scope(use_case, shared)
    print(f"\nNext, run {use_case}'s statements again with Run in the Flink workspace. Every INSERT reads")
    print("from the earliest offset, so the only rule is CREATE before INSERT. In lab order:")
    for line in case.next_steps:
        print(line)
    if case.shares:
        decisions = (
            f"Only {use_case}'s decisions in {_either(case.shares)} were deleted, with a tombstone per key: "
            "the other use case's decisions stay."
        )
    else:
        decisions = (
            f"The decisions in {_either(tuple(t for t in case.tables if t in DECISION_TOPICS))} were deleted "
            "with a tombstone per key, not emptied: it is an upsert table."
        )
    for paragraph in (
        "Each INSERT replays up to 24 hours of history. Each agent calls the model for every replayed row "
        "first, so the ops wall shows misses until they have caught up.",
        f"{decisions} Flink reads a tombstone as a DELETE, so whatever counts them takes them back out, "
        "and each replayed decision writes its key again.",
        f"The {use_case} row in the score drops back: its correct, wrong-action and false-alarm counts fall to 0 "
        "while its anomalies keep counting, and climb again as your statements replay. The other use cases' "
        "rows are left as they are.",
        "If you run the ops wall, restart it (Ctrl-C, then `uv run ops-wall`) for a clean view.",
    ):
        print("\n" + textwrap.fill(paragraph, width=100))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Delete the statements that write service_error_rate, service_health, remediation_decisions, "
            "p1_tickets, ticket_triage, ticket_decisions, critical_cves or patch_decisions, or use a lab "
            "agent, tool or connection; drop the agents, the tool and the connection; delete every decision in "
            "remediation_decisions, ticket_decisions and patch_decisions with a tombstone, and empty the other five "
            "topics. The source topics, ops-sim and its state are left alone."
        ),
        epilog="Your SQL stays in your workspace: click Run to start a statement again.",
    )
    parser.add_argument("--creds", help="Path to the credential card (default: resolved from credentials.env)")
    parser.add_argument(
        "--use-case",
        choices=tuple(USE_CASES),
        help=(
            "Clean up this use case only: its statements, its agents (and for code-security the tool and the "
            "connection, which a shared environment keeps), its output topics and its decisions (for web-gateway "
            "and payments, their own keys in remediation_decisions). Every other use case's work is left alone. "
            "Without it, every use case."
        ),
    )
    args = parser.parse_args(argv)

    root = get_project_root()
    card_path = resolve_card(args.creds, root)
    card = {k: v or "" for k, v in dotenv_values(card_path).items()}
    print(f"Using credential card: {card_path.relative_to(root) if card_path.is_relative_to(root) else card_path}")
    use_case: str | None = args.use_case  # None: every use case, as before D-079
    shared = is_shared_env(card)
    # Checked on the card just loaded, so --creds counts, and before anything connects (D-079).
    if use_case is None and shared:
        sys.exit(SHARED_ENV_REFUSAL)

    whose, tables, objects = _scope_words(use_case, shared)
    session = FlinkSession(card)
    targets = _targets(session, use_case, shared)
    if targets:
        print(f"\nDeleting {len(targets)} {whose}statement(s) that write {tables}, or use {objects}:")
        for name, sql in targets:
            # Printed before anything is deleted: the SQL is the way back if the workspace cell is gone.
            print(f"\n--- {name} ---\n{sql.strip()}\n---")
            session.stop(name)
        stuck = wait_until_gone(session, [name for name, _ in targets], WAIT_TIMEOUT_SECONDS, POLL_SECONDS)
        if stuck:
            again = "uv run reset" + (f" --use-case {use_case}" if use_case else "")
            print(f"\nStill running after {WAIT_TIMEOUT_SECONDS} s: {', '.join(stuck)}")
            print("Nothing was dropped or emptied, because a running INSERT would write into the topic again.")
            print(f"Delete them in the Confluent Cloud console, then run `{again}` again.")
            sys.exit(1)
        print("\nThey are gone.")
    else:
        print(f"\nNo {whose}statement writes {tables}, or uses {objects}.")

    problems = _clean_up(session, card, use_case, shared)
    if problems:
        print("\nreset finished with problems: " + "; ".join(problems))
        sys.exit(1)

    if use_case is None:
        _print_next_steps()
    else:
        _print_use_case_next_steps(use_case, shared)


if __name__ == "__main__":
    main()
