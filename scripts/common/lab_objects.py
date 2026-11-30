"""Drop what the labs create with no `IF NOT EXISTS`: the shared half of `reset` and `reset-all`.

`CREATE AGENT`, `CREATE TOOL` and `CREATE CONNECTION` fail while their object exists, and an
agent, like a table, outlives the statement that created it. So labs 4.2, 5.2, 5.3, 6.2 and
6.3 can only run again once these are dropped (D-070, D-071).

In a shared environment one of them is the platform team's, not a lab's: `resettable` says which,
for both commands (D-079).
"""

from __future__ import annotations

from collections.abc import Collection

from scripts.common.flink import FlinkSession

# Labs 4.2, 5.2, 5.3 and 6.3 create them (D-068 added the two ticket agents, D-070 the security agent,
# and D-072 renamed lab 4.2's capacity agent the health agent).
LAB_AGENTS = ("release_agent", "health_agent", "ticket_classifier", "ticket_responder", "security_agent")
# Lab 6.2 creates them (D-070). security_agent uses the tool and the tool uses the connection,
# so they are dropped after the agents, the tool first.
LAB_TOOLS_AND_CONNECTIONS = (("TOOL", "patch_agent_tool"), ("CONNECTION", "patch_agent_connection"))
# Every lab object by name, for matching statements that use one.
LAB_OBJECT_NAMES = (*LAB_AGENTS, *(name for _, name in LAB_TOOLS_AND_CONNECTIONS))
# In a shared environment the platform team's Terraform creates lab 6.2's connection, to the
# presenter's patch agent, for the code-security team (D-079). No reset drops it there, nor
# deletes the statement that created it: only a re-apply with -replace would create it again.
# The team's tool still goes, and the team creates it again on the same connection.
SHARED_ENV_KEEPS = ("patch_agent_connection",)
KEPT_BECAUSE = "the platform team's Terraform created it for this shared environment"


def resettable(objects: Collection[str], shared: bool) -> tuple[str, ...]:
    """The lab objects among `objects`, in their order, that a reset may drop and delete the statements
    of: all of them, or in a shared environment (a card with `AIOPS_SHARED_ENV=1`) all but
    SHARED_ENV_KEEPS. The one rule `reset` and `reset-all` both follow (D-079)."""
    return tuple(name for name in objects if not (shared and name in SHARED_ENV_KEEPS))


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


def drop_lab_objects(
    session: FlinkSession, label: str, only: Collection[str] | None = None, shared: bool = False
) -> list[str]:
    """Drop the agents, then lab 6.2's tool and connection; returns the problems found. With
    `only`, just the objects it names, in the same order: one use case's (`reset --use-case`,
    D-079). With `shared`, a shared environment's: what `resettable` keeps is not dropped, and
    it says so."""
    wanted = [name for name in LAB_OBJECT_NAMES if only is None or name in only]
    dropped = resettable(wanted, shared)
    agents = [agent for agent in LAB_AGENTS if agent in dropped]
    rest = [(kind, name) for kind, name in LAB_TOOLS_AND_CONNECTIONS if name in dropped]
    problems: list[str] = []
    if agents:
        heading = f"Dropping the {len(agents)} agents..." if len(agents) > 1 else "Dropping the agent..."
        problems += drop(session, heading, [("AGENT", agent) for agent in agents], label)
    if rest:
        what = " and ".join(kind.lower() for kind, _ in rest)
        problems += drop(session, f"Dropping lab 6.2's {what}...", rest, label)
    for name in wanted:
        if name not in dropped:
            print(f"  {name}: kept, {KEPT_BECAUSE} (D-079)")
    return problems
