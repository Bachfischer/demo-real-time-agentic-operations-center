"""Drop what the labs create with no `IF NOT EXISTS`: the shared half of `reset` and `reset-all`.

`CREATE AGENT`, `CREATE TOOL` and `CREATE CONNECTION` fail while their object exists, and an
agent, like a table, outlives the statement that created it. So labs 4.2, 5.2, 5.3, 6.2 and
6.3 can only run again once these are dropped (D-070, D-071).
"""

from __future__ import annotations

from scripts.common.flink import FlinkSession

# Labs 4.2, 5.2, 5.3 and 6.3 create them (D-068 added the two ticket agents, D-070 the security agent,
# and D-072 renamed lab 4.2's capacity agent the health agent).
LAB_AGENTS = ("release_agent", "health_agent", "ticket_classifier", "ticket_responder", "security_agent")
# Lab 6.2 creates them (D-070). security_agent uses the tool and the tool uses the connection,
# so they are dropped after the agents, the tool first.
LAB_TOOLS_AND_CONNECTIONS = (("TOOL", "patch_agent_tool"), ("CONNECTION", "patch_agent_connection"))
# Every lab object by name, for matching statements that use one.
LAB_OBJECT_NAMES = (*LAB_AGENTS, *(name for _, name in LAB_TOOLS_AND_CONNECTIONS))


def drop(session: FlinkSession, heading: str, objects: list[tuple[str, str]], label: str) -> list[str]:
    """`DROP <kind> IF EXISTS` each (kind, name) in turn, printing one line each; returns the
    problems found."""
    problems: list[str] = []
    print(f"\n{heading}")
    for kind, obj in objects:
        try:
            name = session.submit(f"DROP {kind} IF EXISTS `{obj}`;", label=label)
        except RuntimeError as e:
            print(f"  {obj}: submit failed — {e}")
            problems.append(f"drop {obj}")
            continue
        phase = session.wait(name, timeout=120).get("status", {}).get("phase")
        if phase == "COMPLETED":
            print(f"  {obj}: dropped")
        else:
            print(f"  {obj}: {phase}")
            if phase == "FAILED":
                problems.append(f"drop {obj}")
    return problems


def drop_lab_objects(session: FlinkSession, label: str) -> list[str]:
    """Drop the agents, then lab 6.2's tool and connection; returns the problems found."""
    problems = drop(
        session, f"Dropping the {len(LAB_AGENTS)} agents...", [("AGENT", agent) for agent in LAB_AGENTS], label
    )
    return problems + drop(session, "Dropping lab 6.2's tool and connection...", list(LAB_TOOLS_AND_CONNECTIONS), label)
