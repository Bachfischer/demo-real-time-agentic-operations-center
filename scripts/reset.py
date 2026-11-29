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
"""

from __future__ import annotations

import argparse
import re
import sys

from dotenv import dotenv_values

from scripts.common.credentials import resolve_card
from scripts.common.flink import FlinkSession, wait_until_gone
from scripts.common.lab_objects import LAB_OBJECT_NAMES, drop_lab_objects
from scripts.common.paths import get_project_root
from scripts.common.topics import DECISION_TOPICS, OUTPUT_TOPICS, empty_topics, tombstone_topics

WAIT_TIMEOUT_SECONDS = 60
POLL_SECONDS = 2
_ANY_OUTPUT_TABLE = f"{', '.join(OUTPUT_TOPICS[:-1])} or {OUTPUT_TOPICS[-1]}"
# The output topics emptied with delete-records: every one but the upsert decision tables, which
# are tombstoned key by key instead (D-076).
EMPTIED_TOPICS = tuple(t for t in OUTPUT_TOPICS if t not in DECISION_TOPICS)
_USE_LAB_OBJECT = "use a lab agent, tool or connection"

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


def writes_output_table(sql: str) -> bool:
    """True when the statement is `INSERT INTO <an output table> ...` (OUTPUT_TOPICS).

    Matching is on the text: comments, backticks, catalog and database prefixes and letter case
    are ignored. A SELECT, or an INSERT into another table, is not a target."""
    m = _INSERT_INTO.match(_strip_comments(sql).lstrip())
    if not m:
        return False
    last = re.findall(_IDENT, m.group(1))[-1]
    return last.strip("`").lower() in OUTPUT_TOPICS


def uses_lab_object(sql: str) -> bool:
    """True when the statement names an agent, lab 6.2's tool or its connection as a whole word,
    in any letter case, outside a comment (quoted, as `AI_RUN_AGENT` takes it, counts; a
    `COMMENT '...'` clause does not)."""
    return bool(_LAB_OBJECT.search(_COMMENT_CLAUSE.sub(" ", _strip_comments(sql))))


def is_target(sql: str) -> bool:
    return writes_output_table(sql) or uses_lab_object(sql)


def _targets(session: FlinkSession) -> list[tuple[str, str]]:
    """(name, SQL) of every statement, in any phase, that writes an output table or uses a lab object."""
    found = []
    for st in session.list_statements():
        sql = st.get("spec", {}).get("statement", "") or ""
        if is_target(sql):
            found.append((st.get("name", ""), sql))
    return found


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
    args = parser.parse_args(argv)

    root = get_project_root()
    card_path = resolve_card(args.creds, root)
    card = {k: v or "" for k, v in dotenv_values(card_path).items()}
    print(f"Using credential card: {card_path.relative_to(root) if card_path.is_relative_to(root) else card_path}")

    session = FlinkSession(card)
    targets = _targets(session)
    if targets:
        print(f"\nDeleting {len(targets)} statement(s) that write {_ANY_OUTPUT_TABLE}, or {_USE_LAB_OBJECT}:")
        for name, sql in targets:
            # Printed before anything is deleted: the SQL is the way back if the workspace cell is gone.
            print(f"\n--- {name} ---\n{sql.strip()}\n---")
            session.stop(name)
        stuck = wait_until_gone(session, [name for name, _ in targets], WAIT_TIMEOUT_SECONDS, POLL_SECONDS)
        if stuck:
            print(f"\nStill running after {WAIT_TIMEOUT_SECONDS} s: {', '.join(stuck)}")
            print("Nothing was dropped or emptied, because a running INSERT would write into the topic again.")
            print("Delete them in the Confluent Cloud console, then run `uv run reset` again.")
            sys.exit(1)
        print("\nThey are gone.")
    else:
        print(f"\nNo statement writes {_ANY_OUTPUT_TABLE}, or uses a lab agent, tool or connection.")

    problems = drop_lab_objects(session, label="aiops-reset")
    problems += tombstone_topics(
        card, DECISION_TOPICS, "Deleting every decision with a tombstone (upsert tables, so Flink retracts them)..."
    )
    problems += empty_topics(card, EMPTIED_TOPICS, "Emptying the other output topics (the tables stay)...")
    if problems:
        print("\nreset finished with problems: " + "; ".join(problems))
        sys.exit(1)

    _print_next_steps()


if __name__ == "__main__":
    main()
