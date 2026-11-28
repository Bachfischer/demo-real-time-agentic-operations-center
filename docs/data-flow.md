# Data flow

How data moves through the workshop, from the simulator to the agents' decisions. This file is
the source of truth for `docs/data-flow.html`, the drawing, which
`.scratch/data-flow/build.py` generates (`uv run python .scratch/data-flow/build.py`).

## Legend

| Shape | Means |
|---|---|
| Neutral rounded box, name in mono, `topic` tag | A Kafka topic (a Flink table) on Confluent Cloud |
| Amber rounded box, `agent` tag, actions underneath | A Streaming Agent on Confluent Cloud (`CREATE AGENT`), with the actions it can answer |
| Purple dashed box, `external agent · A2A` tag | An agent outside Confluent Cloud, called over A2A |
| Grey outlined box, `app` tag | A process outside Confluent Cloud: ops-sim, the ops wall, `evaluate` |
| ○ outline circle | A Flink statement that joins two topics (and windows and detects, as its caption says) |
| ◇ outline diamond | A Flink statement that filters one topic into another |
| Coloured dashed outline | A use case; it wraps everything that belongs to it, and two outlines overlap where a topic belongs to both |
| Faint solid frame | Confluent Cloud: everything inside it runs there |

The ops wall reads every topic, so it has no edges. `evaluate` scores the agents' outputs against
the answer keys.

## Outside Confluent Cloud

- **ops-sim** writes the four inputs (`service_metrics`, `service_deployments`,
  `support_tickets`, `cve_scans`) and the three answer keys. It reads `remediation_decisions`:
  a correct decision resolves its incident. That loop is the self-healing.
- **patch agent** (`uv run patch-agent`, on the participant's laptop) patches a CVE when the
  security agent asks, and replies with the commit.
- **ops wall · evaluate** read the answer keys (and, for the wall, every other topic).

## The four use cases

### web-gateway · error-rate threshold

```
service_metrics ─┐
                 ├─ ○ temporal join · 10 s window · error rate ≥ 25 % ─→ service_error_rate
service_deployments ┘
service_error_rate ─→ release_agent [ROLLBACK · OBSERVE] ─→ remediation_decisions
```

Only flagged windows reach the agent; that filter is part of the agent's INSERT and isn't drawn.

### payments · ARIMA anomaly detection

```
service_metrics ─┐
                 ├─ ○ temporal join · 10 s window · ARIMA ─→ service_health
service_deployments ┘
service_health ─→ health_agent [ROLLBACK · INVESTIGATE_UPSTREAM · OBSERVE] ─→ remediation_decisions
```

Only anomalous windows reach the agent (not drawn, as above).

### checkout · support tickets

```
support_tickets ─→ ◇ priority = P1 ─→ p1_tickets
p1_tickets ─→ ticket_classifier [HIGH · LOW] ─→ ticket_triage
ticket_triage ─→ ticket_responder [ROLLBACK · SCALE_OUT · INVESTIGATE_UPSTREAM] ─→ ticket_decisions
```

Only HIGH verdicts reach the responder (not drawn). `ticket_decisions` is the responder's own
table (D-073): each row is the ticket's time, id, source and subject, then the decision. ops-sim
never reads it.

### Code security incidents · critical CVEs

```
cve_scans ─→ ◇ CVSS ≥ 9.0 ─→ critical_cves
critical_cves ─→ security_agent [PATCH · DISMISS] ─→ patch_decisions
security_agent ⇄ A2A ⇄ patch agent (external)
```

## Shared topics

- `service_metrics` and `service_deployments`: web-gateway and payments.
- `remediation_decisions`: web-gateway and payments. Each use case has its own decisions table,
  shaped by its input (D-073); these two share one because both agents decide on a service
  window and answer in the same shape.
- The answer keys belong to no use case's flow: no agent ever reads them. They sit in a
  "ground truth" strip: `service_incidents` (web-gateway and payments), `ticket_answer_key`
  (checkout), `cve_answer_key` (code security).

## Layout

Left to right, one row per use case, in a 16:9 frame that fits 1920×1080.

```
                ┌───────── loop: a correct decision resolves its incident ─────────────────┐
                │                                                                          │
         ┌ Confluent Cloud ──────────────────────────────────────────────────────────────┐ │
         │ ┌web-gateway──────────────────────────────────────────────────────────────┐   │ │
         │ │              ○ ── service_error_rate ── release_agent ───────────┐      │   │ │
ops-sim ─┤ │ service_deployments ┄┄ (band shared by web-gateway and payments)  │  tab │   │ │
         │ │ service_metrics                                                   ▼      │   │ │
         │ └payments──────○ ── service_health ── health_agent ──────→ remediation_decisions ┘
         │                                                                      (2 overlap)
         │  checkout:  support_tickets ◇ p1_tickets ▸ ticket_classifier ▸ ticket_triage ▸ ticket_responder ▸ ticket_decisions
         │  code security:  cve_scans ◇ critical_cves ▸ security_agent ▸ patch_decisions
         │  ground truth:  service_incidents · ticket_answer_key · cve_answer_key   ⇅ (tab down)
         └──────────────────────────────────────────────────────────────────────────────┘
               ops wall · evaluate                                       patch agent (external)
```

- The web-gateway and payments containers overlap in the horizontal band that holds
  `service_deployments` and `service_metrics`.
- `remediation_decisions` sits on the right at payments' height. The web-gateway container
  reaches it with a tab down its right edge.
- `ticket_decisions` sits in the same column at checkout's height, so the checkout container is
  a plain rectangle.
- The patch agent sits below the frame, under the security agent. The code security container
  dips through the frame's bottom edge to wrap it, passing beside the ground-truth strip.
- ops wall · evaluate sits below the frame, under the ground-truth strip.
- Container colours (outline, swatch and a faint tint; label text stays in the text colours):
  web-gateway blue `#338ced`, payments green `#0aac23`, checkout magenta `#e24d8b`, code
  security cyan `#1aa3c9`. They stay clear of the agents' amber `#F5B544` and the external
  agent's purple `#C4A7FF`. Blue, green and magenta pass the dataviz palette validator as a set
  (dark surface, all pairs), although since D-073 only web-gateway and payments overlap. Cyan
  passes against magenta, its only neighbour.
- Fonts: Geist and Geist Mono, embedded. Background `#08090B` with the wall's 24 px dot grid.
