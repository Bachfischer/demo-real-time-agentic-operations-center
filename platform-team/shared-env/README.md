# Shared workshop environment: one environment for every team

Read this if you run a **team workshop** of the Self-Healing IT workshop in **one shared
Confluent Cloud environment**: as the platform team that builds it, as a participant, or as
the presenter. The per-developer guide, [`../README.md`](../README.md), is the other way to run
the workshop; this guide links to its checks rather than repeating them (D-079).

## What this is

This Terraform root builds **one environment for every team**: one Kafka cluster, one set of
the fourteen tables, one model and one progress `INSERT`, the running score. Each team gets its
own Flink compute pool for its own statements, and every participant is **EnvironmentAdmin**
on the environment. Each team takes one use case and writes that use case's labs.

|  | Per-developer (`platform-team/`) | Shared (`platform-team/shared-env/`) |
|---|---|---|
| Environments | One per email, named `<local part>-<4 hex>_env` | One, named `environment_name`, as given |
| Kafka clusters | One per person | One, `RIVER-OOPS-DEMO-CLUSTER` |
| Flink compute pools | `RIVER-OOPS-DEMO-pool` per person | The platform pool, `RIVER-OOPS-DEMO-pool`, and one team pool per team, `RIVER-OOPS-DEMO-<team>-pool` |
| Tables, model, progress `INSERT`, RTCE topic | One set per person | One set for everyone; the statements run on the platform pool |
| Role bindings | Each person on their own environment | Every participant on the one environment |
| `deploy_labs` (a demo) | Yes, in the `demo` workspace | No |
| Lab 6.2's connection to the patch agent | Each developer creates it (or `deploy_labs`) | Terraform creates it, with `patch_agent_url`, to the presenter's patch agent |
| Who runs `ops-sim` | Each developer | The presenter only (`--presenter`) |
| Starting over | `uv run reset` | `uv run reset --use-case <service>` |
| Outputs | `handout`, `validation` | `workshop`, `validation` |

**Use the per-developer root** when everyone does every use case and runs their own
generator, for the instructors' rehearsal, and for the presenter's demo environment. **Use
this one** for a team workshop, such as the hackathon on 2026-12-08 with three teams.

**Why one set of tables is enough.** The use cases already have their own output tables and
their own row in `progress`, keyed by service. The only table two use cases share is
`remediation_decisions`, between web-gateway and payments, and each writes its own keys there.
So teams don't need tables of their own, only a way to clean up a single use case:
`uv run reset --use-case <service>`. Per-team clusters were rejected: reset lists statements
across the whole environment, so it would need that filter anyway. Each cluster would also need
its own `ops-sim`, because the generator reacts to its own cluster's decisions, and the ops wall
and the deploy would have to handle several clusters.

**Isolation between teams is by convention only.** Every participant can see and change every
team's work, the platform's statements included. Terraform knows neither who is in a team nor
which use case it takes: you tell the teams.

**Three commands change in a shared environment.** The deploy notices the team pools and writes
`AIOPS_SHARED_ENV=1` into the participant's credential card. With that line in the card:

- live `uv run ops-sim` refuses without `--presenter`, because a second generator would double
  every team's source data;
- `uv run reset-all` refuses without `--presenter`, because it stops every running statement in
  the environment, the progress `INSERT` included;
- a plain `uv run reset` refuses, because it would delete every team's statements, agents and
  decisions. `uv run reset --use-case <service>` is the way to start over.

Nothing else is guarded. `setup-rtce`, `destroy`, `evaluate`, `ops-wall` and `patch-agent` touch
nothing shared, and `ops-sim --dry-run` needs no card.

## The platform team

| When | Step |
|---|---|
| A week or more before | [1. Check the prerequisites](#1-check-the-prerequisites) |
| | [2. Write `terraform.tfvars`](#2-write-terraformtfvars), with the patch agent's URL once its tunnel is up |
| | [3. Run the offline checks](#3-run-the-offline-checks) |
| A few days before | [Rehearse elsewhere](#rehearse-elsewhere) |
| Shortly before | [4. Apply](#4-apply) |
| | [5. Check the environment and hand it out](#5-check-the-environment-and-hand-it-out) |
| During | [A late participant, a removed team](#a-late-participant-a-removed-team) |
| Afterwards | [6. Tear down](#6-tear-down) |

The cluster and the pools bill from the moment they're created. The environment gets **one
fresh apply** shortly before the workshop and isn't touched before then.

### 1. Check the prerequisites

The per-developer guide's checks apply here, with a few differences:

- **Tools and key:** its [step 1](../README.md#1-install-the-tools-and-sign-in) and
  [step 2](../README.md#2-get-an-organizationadmin-global-api-key). This root runs with the same
  Global key, owned by an `OrganizationAdmin`. It creates no service accounts and no API keys:
  that one key is the provider credential and signs every Flink statement.
  `terraform init` downloads the same providers, minus `hashicorp/random`.
- **Every participant is a user in the org,** instructors and the presenter included: its
  [step 3](../README.md#3-check-that-every-developer-is-a-user-in-your-organization). An email
  that isn't a user fails the plan; this root never invites anyone.
- **Quotas:** its [step 4](../README.md#4-check-your-quotas), with N = 1: one environment and
  one cluster. **Also check the Flink limits.** Each pool gets `max_cfu = flink_max_cfu`
  (default 10), and there are `len(teams) + 1` pools in one environment and region: with three
  teams, that is 4 pools with a ceiling of 10 CFUs each. Check the org's quotas on compute pools
  and CFUs for that environment and region before the apply. Not checked yet: which quota codes
  cover these. If `confluent service-quota list organization` doesn't show them, ask Confluent
  Support or your account team.
- **Region:** its [step 5](../README.md#5-check-the-region). Participants skip sections 7–9 (the
  Real-Time Context Engine and Lightning), but the apply still turns the Real-Time Context Engine
  on for `patch_decisions`, so the region must support it.
- **Networking:** its [step 6](../README.md#6-check-networking-and-access). The generator and
  the patch agent's tunnel run on the presenter's laptop only, so outbound 9092 and the tunnel
  matter there first. Participants' bindings must still be direct, never through an SSO group
  mapping: API keys don't carry group-mapped permissions.
- **The presenter's patch agent and its tunnel, up before the apply** (D-079). This root
  creates lab 6.2's connection, `patch_agent_connection`, to the tunnel's URL, so the presenter
  starts `uv run patch-agent --public-url <tunnel URL>` and its tunnel first, the same way as
  for the demo environment: the per-developer guide's
  [A demo environment](../README.md#a-demo-environment), step 1. No tunnel product is required.
  If you use a cloudflared quick tunnel, read the `--protocol http2` note in its
  [step 6](../README.md#6-check-networking-and-access): on a network that blocks outbound UDP,
  cloudflared's default QUIC never connects. The presenter keeps both running for the whole
  workshop ([The presenter's runbook](#the-presenters-runbook)).

### 2. Write `terraform.tfvars`

Run everything from this folder, `platform-team/shared-env/`. It has its own state and its own
`terraform.tfvars`, separate from the per-developer root's.

```bash
cd platform-team/shared-env
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars`:

- `confluent_cloud_api_key` / `confluent_cloud_api_secret`: the Global key (or export
  `TF_VAR_confluent_cloud_api_key` / `TF_VAR_confluent_cloud_api_secret` and delete the lines).
- `environment_name`: the environment's display name, used as-is, with no suffix: letters,
  digits, `_` and `-`, starting and ending with a letter or digit. It is also the Flink catalog
  every statement uses, and the name the presenter passes to `uv run deploy --environment`.
- `teams`: one name per team, at least one. Each team gets a pool, `RIVER-OOPS-DEMO-<team>-pool`,
  so a name is letters, digits, `_` and `-`, starting with a letter or digit. Names are compared
  case-insensitively, so `Red` and `red` are the same team twice.
- `participant_emails`: everyone, instructors and the presenter included, as `confluent iam user
  list` shows them. Emails are compared case-insensitively, so list each person once. Nothing is
  named after an email here, so there is no name to sanitize.
- `patch_agent_url`: the URL of the tunnel in front of the presenter's patch agent. **Start the
  patch agent and its tunnel first** ([step 1](#1-check-the-prerequisites)), then paste the URL
  as the tunnel prints it, with its scheme and no trailing slash, such as
  `https://example.trycloudflare.com`. The example file's `<tunnel URL>` fails the plan until
  you do. With it, the apply creates lab 6.2's connection, `patch_agent_connection`, as the
  platform team, and the code-security team runs only 6.2's `CREATE TOOL`. It is optional:
  delete the line, and there is no connection, so a later apply with the URL set adds it
  (`1 to add, 0 to change, 0 to destroy`).
- Optionally `region`, `flink_max_cfu` and `csp_hosted_model`, with the per-developer defaults.
  `flink_max_cfu` is the ceiling for each pool, the platform pool included.

There is no `deploy_labs`: the participants write the labs. Lab 6.2's connection is the one
exception, so that the whole code-security team shares the presenter's patch agent without
needing its URL.

### 3. Run the offline checks

```bash
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
terraform test
```

They touch nothing in Confluent Cloud: `terraform test` runs `tests/shared_env.tftest.hcl` with
every provider mocked, and needs Terraform 1.7 or later. It checks one environment and one
cluster, `len(teams) + 1` pools with the agreed names, one EnvironmentAdmin binding per
participant, every platform statement on the platform pool, no lab statement without
`patch_agent_url` and only lab 6.2's connection with it, the `workshop` output, and the input
validations.

### Rehearse elsewhere

Instructors rehearse in the per-developer root, in their own environments or in its `demo`
workspace ([A demo environment](../README.md#a-demo-environment)), **never in the shared
environment.** A rehearsal's source data, decisions and score would sit in the shared topics
from the start. Only `reset-all` empties the sources, and it stops the progress `INSERT` until
the next apply.

**The per-developer stacks need recreating.** The workshop's resources moved into
`modules/workshop_stack` (D-079), and no `moved` blocks were added. So an existing
per-developer stack, the `demo` workspace included, is recreated under new addresses on its
next apply. Destroy it and apply again rather than applying over it
([Updating stacks you built earlier](../README.md#updating-stacks-you-built-earlier)).

### 4. Apply

Shortly before the workshop:

```bash
terraform init
terraform plan -out=terraform.tfplan
terraform apply terraform.tfplan
rm terraform.tfplan
```

**`terraform plan`** ends with `Plan: N to add, 0 to change, 0 to destroy.`, where **N is 21,
plus one per team and one per participant, plus one with `patch_agent_url`**:

1. One environment, with the Stream Governance Essentials package
2. The 20 resources of `modules/workshop_stack`: the cluster, the platform pool, the 60-second
   pause, the sixteen platform statements and the Real-Time Context Engine topic (items 4 to 23
   of the per-developer [list](../README.md#7-create-the-instructors-environments))
3. One Flink compute pool per team, `RIVER-OOPS-DEMO-<team>-pool`
4. One `EnvironmentAdmin` role binding per participant, on their user directly
5. With `patch_agent_url`, one more Flink statement: lab 6.2's `CREATE CONNECTION`,
   `create-patch-agent-connection`, on the platform pool

With `terraform.tfvars.example`'s three teams and two emails, that is 27 with its
`patch_agent_url` filled in, 26 without it. The count is worked out from the code, not from a
live plan.

It fails before creating anything if your key or secret is wrong, an email isn't a user, the
same person or team appears twice, a team name doesn't fit in a pool name,
`environment_name` isn't a valid display name, or `patch_agent_url` has no scheme or ends in
`/`.

**`rm terraform.tfplan`:** the saved plan contains your API secret in plain text. So does the
state, `terraform.tfstate` in this folder: protect it as the per-developer guide says
([Terraform state](../README.md#terraform-state)).

**If the apply stops,** follow the per-developer guide's
[If the apply stops](../README.md#if-the-apply-stops). Addresses in this root have no
`module.developer["<email>"].` in front: the progress `INSERT` is
`module.workshop_stack.confluent_flink_statement.insert_progress`.

### 5. Check the environment and hand it out

```bash
terraform plan                       # must report: No changes.
terraform output -raw workshop
terraform output -raw validation
confluent flink statement list --environment <env-id> --cloud aws --region <region>
```

`workshop` is everything you hand out, in one block. There is no row per person: everyone gets
the same environment and picks their team's pool by hand.

```text
Environment:   river-oops-workshop (env-a1b2c3)
Console:       https://confluent.cloud/environments/env-a1b2c3
Cluster:       lkc-x1y2z3
Patch agent:   https://example.trycloudflare.com (lab 6.2's patch_agent_connection points here)

Flink compute pools, the platform's first, then one per team:
  RIVER-OOPS-DEMO-pool         lfcp-p0p0p0
  RIVER-OOPS-DEMO-team-1-pool  lfcp-a1a1a1
  RIVER-OOPS-DEMO-team-2-pool  lfcp-b2b2b2
  RIVER-OOPS-DEMO-team-3-pool  lfcp-c3c3c3

Participants, each EnvironmentAdmin on the environment (2):
  jane.doe@example.com
  john.smith@example.com
```

`validation` prints one Console link to the `service_metrics` topic's **schema** tab. The topic
must exist and have a registered schema: the topics stay empty until the presenter starts
`ops-sim`, so a registered schema, not messages, is what proves the `CREATE TABLE` ran.

Of the seventeen statements, sixteen should be `COMPLETED` and `insert-progress` `RUNNING`, all
on the platform pool. The `COMPLETED` ones include `create-patch-agent-connection`, lab 6.2's
connection. Without `patch_agent_url` there are sixteen, no connection, and `workshop` says
`Patch agent:   none`.

Then tell everyone the environment's name and Console URL, and tell each team its pool's name
and the use case it takes ([the use cases](#the-use-cases)).

### A late participant, a removed team

- **Someone joins late:** add their email to `participant_emails` and re-run the
  `plan -out` / `apply` / `rm` commands. The plan says `1 to add, 0 to change, 0 to destroy`:
  their binding. Then they run the deploy.
- **Removing an email** destroys only that person's binding. Each binding belongs to its exact
  email string, so changing an entry replaces its binding.
- **Removing a team destroys its pool, and whatever runs on it.** Renaming a team does the same
  and creates a new, empty pool. Don't do either during the workshop.
- **The patch agent's URL, later:** set `patch_agent_url` and re-run the same commands. The plan
  says `1 to add`: the connection. A *changed* URL is different, because `CREATE CONNECTION`
  fails while the connection exists: see [If the tunnel URL changes](#if-the-tunnel-url-changes).

### 6. Tear down

1. The presenter stops `ops-sim`, the patch agent and its tunnel.
2. **Each participant runs `uv run destroy`.** It deletes the three API keys their deploy minted
   and their local card; the environment stays.
3. **You run, from this folder,** `terraform destroy`. It lists everything it will delete and
   asks you to type `yes`.

## Participants

1. **Sign in and deploy.** Sign in to the Console, run `confluent login`, then, from the
   workshop repository:

    ```bash
    uv run deploy --track pre-provisioned
    ```

   It mints a Global, a Kafka and a Schema Registry key for your own account and writes them to
   your credential card. With one environment visible, it picks that one. **If your key sees
   more than one environment,** because you also have your own per-developer environment, or
   you are an OrganizationAdmin, add `--environment <name>`. Otherwise the deploy may pick your
   own `<name>-xxxx_env` by its name, or ask.
2. **Check that the card says shared.** The deploy prints `Shared: yes, it has team pools beside
   the platform pool`, and at the end: "This is a shared environment: the presenter runs the
   generator; watch the ops wall on the shared screen." Your card's `.md` has a "Shared
   environment" section, and its `.env` ends with `AIOPS_SHARED_ENV=1`. If none of that shows,
   you landed in another environment: see [Troubleshooting](#troubleshooting).
3. **Use your team's pool** for every statement you start, `RIVER-OOPS-DEMO-<team>-pool`: pick
   it in the Console or in VS Code. The card's `AIOPS_COMPUTE_POOL_ID` is the platform pool,
   which runs the platform's statements, the score among them. Statements of yours on it would
   share its CFUs with the score.
4. **Don't run `ops-sim`.** The presenter runs the only generator; a second one would double
   every team's source topics. The deploy doesn't offer to start it, and `ops-sim` refuses
   anyway. `uv run ops-wall` is fine on your own laptop: it only reads.
5. **Start over with `uv run reset --use-case <service>`** ([The scoped reset](#the-scoped-reset)).
   The labs' own notes say the same, with their use case filled in. A plain `uv run reset`
   refuses here.
6. **Never run `uv run reset-all`.** It would stop every team's statements; it refuses anyway.
7. **When you're finished,** run `uv run destroy`.

Several people in a team may run statements. Not overwriting each other is the team's job.

### The use cases

Participants do sections 2 to 6. Sections 7 to 9 (the Real-Time Context Engine and Lightning)
are out. Each team takes one use case. **Payments is the joker,** left for a team that finishes
early, and a fast team can take more than one. The names are the ones in `progress`, on the ops
wall, and in `--use-case`.

| Use case | Labs | Output tables | Lab objects |
|---|---|---|---|
| `web-gateway` | 2.2, 4.2's release agent, its 4.3 `INSERT` | `service_error_rate`; its own keys in `remediation_decisions` | `release_agent` |
| `payments` (the joker) | 2.3 to 2.5, 4.2's health agent, its 4.3 `INSERT` | `service_health`; its own keys in `remediation_decisions` | `health_agent` |
| `checkout` | 5.1 to 5.3 | `p1_tickets`, `ticket_triage`, `ticket_decisions` | `ticket_classifier`, `ticket_responder` |
| `code-security` | 6.1, 6.2's `CREATE TOOL`, 6.3, 6.4 | `critical_cves`, `patch_decisions` | `patch_agent_tool`, `security_agent` (the platform's `patch_agent_connection` stays) |

**code-security uses the presenter's patch agent.** The platform team's apply has already
created lab 6.2's connection, `patch_agent_connection`, to the presenter's patch agent, which is
already running. So the team runs only 6.2's `CREATE TOOL` (one person: the environment holds
one tool), then 6.3's agent and 6.4's `INSERT`. 6.2's `CREATE CONNECTION` would fail, because the
connection exists. One patch agent serves the whole team: it keeps no per-user state.

### The scoped reset

```bash
uv run reset --use-case web-gateway      # or payments, checkout, code-security
```

It does what the plain reset does, for one use case only:

| Use case | Statements deleted (any phase) | Objects dropped | Topics |
|---|---|---|---|
| `web-gateway` | `INSERT INTO service_error_rate`; the `INSERT INTO remediation_decisions` that names `release_agent`; `CREATE AGENT release_agent` | `release_agent` | empties `service_error_rate`; tombstones web-gateway's keys in `remediation_decisions` |
| `payments` | `INSERT INTO service_health`; the `INSERT INTO remediation_decisions` that names `health_agent`; `CREATE AGENT health_agent` | `health_agent` | empties `service_health`; tombstones payments' keys in `remediation_decisions` |
| `checkout` | the `INSERT`s into `p1_tickets`, `ticket_triage` and `ticket_decisions`; both `CREATE AGENT`s | `ticket_classifier`, `ticket_responder` | empties `p1_tickets` and `ticket_triage`; tombstones all of `ticket_decisions` |
| `code-security` | the `INSERT`s into `critical_cves` and `patch_decisions`; `CREATE TOOL` and `CREATE AGENT` | `security_agent`, `patch_agent_tool` | empties `critical_cves`; tombstones all of `patch_decisions` |

- **It cleans up your team's work on that use case, and your teammates' too,** by design:
  statements are matched by their SQL, whoever started them. It prints each statement's SQL
  before it deletes it, then the statements to run again, in lab order.
- **Everything else stays:** the other use cases' statements, objects and topics, the sources,
  `answer_key`, `progress`, the progress `INSERT` and the presenter's `ops-sim`.
- **code-security's connection stays too.** In a shared environment (`AIOPS_SHARED_ENV=1` in the
  card) no reset drops `patch_agent_connection` or deletes Terraform's
  `create-patch-agent-connection` statement: the platform team's apply created it. The reset
  prints `patch_agent_connection: kept`, and its next steps say to run 6.2's `CREATE TOOL`, then
  6.3 and 6.4. In a per-developer environment, it drops the connection as before.
- **The score:** that service's row drops back. `correct`, `wrong_action` and `false_alarms` go
  to 0, and `anomalies` keeps counting. They climb again as your re-run statements replay from
  the earliest offset, over the up to 24 hours the source topics keep.
- **An `INSERT INTO remediation_decisions` that names neither agent belongs to no use case,** so
  a scoped reset leaves it running. Write each 4.3 `INSERT` with its own agent, as the labs do.
- `--use-case` works in a per-developer environment too.

## The presenter's runbook

You run the only live `ops-sim`, the ops wall on the shared screen, and the patch agent behind
its tunnel. Your email must be in `participant_emails`. The patch agent and its tunnel come
first, before the platform team's apply, because the apply points lab 6.2's connection at the
tunnel's URL.

1. **Keep the laptop awake,** from before the apply to the end of the workshop. Plug it in and
   keep the lid open. In a terminal of its own:

    ```bash
    caffeinate -dis
    ```

   `pmset -g assertions` lists its assertions while it runs. When the Mac sleeps, `ops-sim` runs
   only in short dark wakes and fills the gaps with past event times, and the tunnel dies, so
   every patch fails. On a long run on 2026-11-29 the Mac idle-slept on battery and most `PATCH`
   decisions came back `FAILED`. After a stall, check `pmset -g log | grep -E 'Sleep|DarkWake'`
   before you blame Flink: lag measured against event time can't tell a sleeping generator from
   a slow statement.
2. **Before the apply, start the patch agent and its tunnel,** as for the demo environment (the
   per-developer guide's [A demo environment](../README.md#a-demo-environment), step 1). Open a
   tunnel in front of port 8001, then, in a terminal of its own:

    ```bash
    uv run patch-agent --public-url <tunnel URL>
    ```

   No tunnel product is required. If you use a cloudflared quick tunnel, read the
   `--protocol http2` note in the per-developer guide's
   [step 6](../README.md#6-check-networking-and-access). Hand the URL to the platform team for
   `patch_agent_url`. **Keep both running for the whole workshop:** Flink fetches the patch
   agent's card on every call to the security agent, so without them every critical finding's
   decision fails. The code-security team needs nothing from you: the connection is in place
   after the apply.
3. **Deploy into the shared environment by name:**

    ```bash
    uv run deploy --track pre-provisioned --environment <name>
    ```

   As an OrganizationAdmin you see every environment. Without `--environment`, the deploy would
   pick your own `<name>-xxxx_env` demo environment by its name. If you still have a card for
   another environment, such as the demo's, the deploy stops with "run `uv run destroy` first":
   run `uv run destroy`, then deploy again. Check that the deploy prints `Shared: yes`.
4. **Start the generator** after the apply, and leave it running for the whole workshop:

    ```bash
    uv run ops-sim --presenter
    ```

   It fails on its first `answer_key` record until the apply has registered that topic's schema.
5. **Open the ops wall on the shared screen:** `uv run ops-wall`. Add `--host 0.0.0.0` to show it
   on a second device.
6. **Never run `reset-all` during the workshop.** It stops every running statement in the
   environment, every team's and the progress `INSERT`, drops every agent and the tool, and
   empties all fourteen topics. It keeps lab 6.2's connection and says so
   (`patch_agent_connection: kept`), and the connection's `COMPLETED` statement survives too.
   `uv run reset-all --presenter` is for afterwards only. The platform team then re-applies,
   which starts the progress `INSERT` again. If it had gone `FAILED`, add
   `-replace='module.workshop_stack.confluent_flink_statement.insert_progress'` to the plan.
   Your own plain `uv run reset` refuses too: it has no `--presenter`.

### If the tunnel URL changes

A quick tunnel gets a new URL each time it starts, for example after the laptop slept. `ALTER
CONNECTION` can't change an endpoint, and `CREATE CONNECTION` fails while the connection exists,
so the connection is dropped and created again, and the tool and the agent with it, since each
uses the next:

1. **Drop them, in this order,** in a Flink workspace on the platform pool, or the team's:

    ```sql
    DROP AGENT `security_agent`;
    DROP TOOL `patch_agent_tool`;
    DROP CONNECTION `patch_agent_connection`;
    ```

   No reset does the last one in a shared environment. Not checked live: whether `DROP AGENT`
   succeeds while 6.4's `INSERT` is running. If it fails, stop that `INSERT` first.
2. **The platform team puts the new URL in `patch_agent_url`,** then, from this folder:

    ```bash
    terraform plan -out=terraform.tfplan \
      -replace='module.workshop_stack.confluent_flink_statement.create_patch_agent_connection[0]'
    terraform apply terraform.tfplan
    rm terraform.tfplan
    ```

   The new URL changes the statement, so Terraform would replace it anyway; `-replace` says so
   explicitly. The plan says `1 to add, 0 to change, 1 to destroy`.
3. **The code-security team creates the tool and the agent again** (6.2's `CREATE TOOL`, then
   6.3), and restarts 6.4's `INSERT`: stop it, then run it again. It replays from the earliest
   offset, and a second run overwrites each decision (D-076). Findings decided while the tunnel
   was down were written unpatched; the replay decides them again.

## Troubleshooting

The three guards print their reason on the first line and the way out on the second.

| You see | What it means |
|---|---|
| `Error: this card is for a shared environment, where a second live ops-sim would double every team's source topics.` | `ops-sim` was started with a shared card. A participant: don't; the presenter's generator is already running. The presenter: add `--presenter`. |
| `Error: this card is for a shared environment, where reset-all would stop every team's statements (insert-progress too) and empty all 14 topics.` | Start your use case over with `uv run reset --use-case <service>` instead. The presenter, after the workshop only: add `--presenter`. A separate check stops `reset-all` while a local `ops-sim` runs; only `--force` gets past that one. |
| `Error: this card is for a shared environment, where a plain reset would delete every team's statements, agents and decisions.` | Add `--use-case <web-gateway\|payments\|checkout\|code-security>`. There is no way past this guard: the full wipe is `reset-all --presenter`, after the workshop. |
| ``Error: your card points at <name> (<id>), not <wanted>; run `uv run destroy` first.`` | `--environment` names another environment than the card you already have, for example the presenter's demo card. A re-run keeps its card's environment, so run `uv run destroy`, then the deploy again. |
| `No environment you can see has the ID or the name '<name>'.` | A typo, or you aren't bound yet: your email isn't in `participant_emails`, or the apply hasn't run. The message lists the environments your key sees. |
| `<n> environments you can see are named '<name>'` | Pass the environment's ID to `--environment` instead. `terraform output -raw workshop` shows it. |
| `Your Global key sees no environment you're directly bound to.` | Your email is missing from `participant_emails`, the apply hasn't run, or you signed in with another account. |
| The deploy prints no `Shared: yes` line, and the card has no "Shared environment" section | You landed in another environment, most likely your own per-developer one. Run `uv run destroy`, then `uv run deploy --track pre-provisioned --environment <name>`. |
| Lab 6.2's `CREATE CONNECTION` fails: the connection already exists | In a shared environment the platform team's apply created it. Run only 6.2's `CREATE TOOL`. |
| 6.4 writes `INVALID` decisions whose answer starts "Exception while initializing A2A client" | Flink can't reach the presenter's patch agent: it or its tunnel is down, or the tunnel's URL changed ([If the tunnel URL changes](#if-the-tunnel-url-changes)). |
| `✗ table <name> is missing — ask your platform team to re-run their apply` | A statement didn't complete. The platform team re-runs the apply ([If the apply stops](../README.md#if-the-apply-stops)). |
| The ops wall's score table shows 0 anomalies while `ops-sim` runs | The progress `INSERT` isn't running: someone ran `reset-all --presenter`, or it went `FAILED`. The platform team re-applies, with the `-replace` above if it `FAILED`. |

The deploy's other messages are in the per-developer guide's
[When a developer comes to you](../README.md#when-a-developer-comes-to-you).

<details>
<summary>Reference</summary>

### Cost

One Standard Kafka cluster, and Flink compute on the platform pool and the team pools, CFUs on
demand up to `flink_max_cfu` each, from the apply to the destroy. The progress `INSERT` runs all
the time. The agents' model calls follow the one generator: each running copy of an agent
`INSERT` calls the model about as often as in one developer's environment (the per-developer
[Cost](../README.md#cost)). Two people running the same agent `INSERT` double its calls.

### Files

| File | Purpose |
|---|---|
| `versions.tf` / `providers.tf` | The per-developer root's version pins, minus `random`; the Confluent provider configured with your Global key |
| `variables.tf` | Key/secret, `environment_name`, `participant_emails`, `teams` and their validations, `region`, `flink_max_cfu`, `csp_hosted_model`, `patch_agent_url` |
| `main.tf` | Key-owner and user lookups, the environment, `../modules/workshop_stack` (with lab 6.2's connection when `patch_agent_url` is set), one pool per team, one binding per participant |
| `outputs.tf` | The `workshop` block, with the patch agent's endpoint, and the `validation` link |
| `terraform.tfvars.example` | The inputs, to copy to `terraform.tfvars` (gitignored) |
| `tests/` | Offline `terraform test` checks (every provider mocked) |

The statements themselves are in `../modules/workshop_stack/statements.tf`, the one copy both
roots use.

</details>
