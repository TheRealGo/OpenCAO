# OpenCAO

An open-source, local-first control plane for supervising Codex Workers on macOS.
The Control Plane is the single canonical authority for Work, Worker lifecycle,
delivery, review, and effects.

## Architecture decision

For multiple agents running on one trusted host, the preferred layout is one loopback-bound durable daemon:

```text
user ↔ existing CAO conversation
        │
        ├── MCP 2026-07-28 (current, stateless)
        └── A2A 1.0 JSON-RPC, HTTP+JSON and SSE
                         │
                         ▼
              CAO Control Plane daemon
              ├── SQLite source of truth
              ├── WorkItems and Attempts
              ├── ordered inbox/outbox + ACK
              ├── goal versions and immutable history
              ├── evidence, artifacts and reviews
              ├── runtime leases and durable deliveries
              ├── safe retry, unknown-outcome fencing and push delivery
              ├── append-only event log
              └── exact effect-authority ledger
                         │
                         ▼
               managed Workers
           Codex App Server / Claude Code
```

The normal operating path is `user ↔ existing CAO conversation ↔
cao_control_plane MCP/A2A ↔ Worker`. MCP/A2A is the sole steady-state
agent-control path, not the durable state store or wake-up mechanism. The
daemon owns persistence and delivery. Managed Workers report progress,
questions, blockers, artifacts, and completion through `cao_report`; the daemon
queues the resulting CAO message and Boundary for a fenced CAO disposition.
A2A is the optional peer-agent boundary. This separation prevents an MCP client
session, an LLM context, or a terminal screen from becoming the source of
truth.

## Invariants

- CAO remains the holder of user intent, delegation judgment and independent review.
- A Worker completion claim is declared evidence, not verified completion.
- CAO review and the requester decision recorded from the existing CAO conversation are separate transitions.
- `WorkItem` is stable; retries and corrections create new `Attempt` records.
- Messages use crash-safe durable delivery with a pre-handoff state, unknown-outcome fencing, sequence numbers, idempotency, explicit ACK, and handled evidence; uncertain handoffs are never blindly retried.
- Each CAO decision lease is bound to one exact unresolved Boundary; every actual expiry or incomplete turn creates one durable successor wake, while unchanged scans create none.
- The database has one authority mode, `canonical`; no alternate scheduler,
  migration writer, or fallback ledger may dispatch Work or effects.
- Immutable Goal and Task packet digests follow an assignment through Worker acknowledgement, Boundary/Reasoner handling, completion claim, CAO review, and the exact requester decision CAO records from its conversation.
- A stale Worker cannot report against a newer goal version.
- A Worker is not assignable until its exact launch has exchanged a one-use
  enrollment ticket, discovered the required MCP tools, and sent a
  generation/sequence-bound heartbeat. Principal bootstrap tokens cannot use
  Worker context, inbox, ACK, handled, or report operations.
- Remote and destructive effects are authorized only at the actual effect boundary.
- Failure of a runtime adapter does not discard durable messages or disable reads.

## Included capabilities

- SQLite WAL, `synchronous=FULL`, foreign keys, schema migrations, atomic backups, integrity checks and retention pruning
- scoped CAO, Worker, user, external and dashboard principals
- scrypt-hashed credentials, one-use Worker launch tickets, short-lived
  launch-bound Worker bearers, and encrypted callback credentials
- versioned WorkItems, immutable goal revisions and multiple Attempts
- ordered messages with correlation, causation, idempotency and receipts
- structured progress, question, blocker, artifact and completion-claim reports
- one current stateless MCP protocol on the single `/mcp` endpoint
- stdio-to-HTTP MCP bridge so all agents share one daemon
- A2A 1.0 Agent Card, JSON-RPC, HTTP+JSON, Task listing, streaming and push configuration
- bounded concurrent runtime dispatch with leases, safe pre-dispatch retries, outcome-unknown fencing, and dead-delivery visibility
- managed Codex App Server and Claude Code Workers with scoped MCP enrollment
- separate exact/standing effect grants with unresolved-outcome protection
- versioned Worker business purposes and fixed acceptance evidence across task revisions
- queued task revision, durable notification reconciliation and bounded state reads
- optional owner-local preference capture tools with private feedback receipts
- [case evidence](docs/security.md#case-procedures-and-delegated-effects) recorded by
  an attached supervisor with `cao_record_case_evidence`. Use opaque labels.
  Recording or withdrawing evidence leaves effect grants unchanged.

## Install on macOS with Codex Desktop

This distribution targets **macOS and Codex Desktop**. Install Python 3.11 or
later, Git and Codex Desktop, sign in to Codex with your own account, and keep the
app running. The managed runner uses the Desktop app's bundled Codex executable
before a separate CLI on `PATH`. The host must support the experimental
persistent thread queue, including `thread/queue/add`. Check compatibility
on your Mac with the opt-in live test below. Check [model access](#model-access)
before assigning work.

Clone the repository and install it:

```bash
git clone https://github.com/TheRealGo/OpenCAO.git
cd OpenCAO
python3 -m venv .venv
source .venv/bin/activate
python -m pip install .
cao-a2a setup
cao-a2a run-local
```

`setup` creates a new, private installation. It refuses to overwrite an existing
configuration or state directory. Keep the terminal running; Ctrl+C stops the
Control Plane and Dashboard together. Restart them later with `cao-a2a run-local`.
Wait for the ready message before connecting Codex. A first installation needs
no existing daemon, service manager, Cloudflare account, tunnel or remote server.
Do not pre-copy `config.example.toml` to the destination. It describes manual
configuration and leaves the Dashboard disabled. For an existing installation,
keep the private config and state, stop its foreground launcher before updating,
reinstall the package in the same environment and restart with the same config.
Back up private state before upgrading. Do not rerun `setup` over it.

| Created locally | Purpose |
| --- | --- |
| `~/.config/cao-a2a/config.toml` | This installation's settings |
| `~/.local/state/cao-a2a/` | Private database, credentials, output and runtime state |
| `~/.local/state/cao-a2a/codex-mcp.toml` | Secret-free Codex MCP configuration with an absolute executable path |

The installer uses owner-only directories and files. Keep the entire state
and configuration directories private. Share the source checkout, not these
runtime directories. Keep the virtual environment at the installed location;
if you move it, regenerate the MCP command paths for that installation.

For another installation or occupied default ports, select fresh paths and
ports. Use the same `--config` with every later command:

```bash
cao-a2a --config "$HOME/.config/cao-test/config.toml" setup \
  --state-dir "$HOME/.local/state/cao-test" --port 8878 --dashboard-port 8879
cao-a2a --config "$HOME/.config/cao-test/config.toml" run-local
```

## Connect the existing Codex conversation

In another terminal, activate the same virtual environment and display the
configuration generated for your installation:

```bash
source .venv/bin/activate
cat "$HOME/.local/state/cao-a2a/codex-mcp.toml"
```

Open the cloned OpenCAO repository as your supervisor project in Codex. Review
the project before trusting it. Start the supervisor conversation here so Codex
can load [AGENTS.md](AGENTS.md) and the [project hooks](.codex/hooks.json).
A conversation in an unrelated project can reach the same server without
receiving these instructions or the polling protection.

Merge both generated sections into this project's local
`.codex/config.toml`. Preserve other settings and update any existing
`cao_control_plane` entry in place. The generated file includes the following
[project setting](.codex/config.example.toml). Add it manually for older
snippets. Do not paste a second copy of either table or register the same
server at both user and project scope.

```toml
[features]
mcp_connection_sharing = false
```

If `[features]` exists, add or update only the key. This gives each supervisor
conversation its [own connection](docs/attachment-bootstrap-capability.md#replaceable-connections-and-bounded-failure).
A shared connection can cause a second conversation to fail at `cao_start`.
Keep machine-specific paths out of Git. Reload the connection after saving.

The generated command contains the absolute Python executable and the exact
CAO configuration file. This also works when the desktop application's `PATH`
does not include the virtual environment. The ordinary bridge starts without
a bearer; it obtains a conversation-scoped credential through the owner-local
attachment socket and holds it only in memory.

### Finish supervisor setup

`cao-a2a setup` creates the local service configuration. It leaves Codex trust
decisions and the following steps to you. Run commands from this checkout
with its `.venv` active.

**Prevent polling while a Worker is working.** The checkout includes a
`PreToolUse` hook for Bash. In the Codex CLI for this project, open
`/hooks`, inspect the command and trust the project hook if it matches the
checkout. It uses Git to locate `.venv/bin/python`. Keep the checkout and
virtual environment together. During a delegated task it blocks checks such as
`git status` in that Worker's directory. The supervisor can still read other
reports and inspect Git objects pinned to immutable commit IDs. To read the
supervisor conversation ID in a shared directory, run exactly
`printenv CODEX_THREAD_ID` on its own. The hook checks the whole command.
Extra arguments, redirects and chained commands do not qualify for this exception.

**Check case procedures.** Trust the two project `cao_control_plane.case_intake`
commands in the same checkout. They use the project MCP configuration and
an active supervisor connection. When a requester agrees on a continuing
procedure or temporary restriction, follow the case checks in the operator runbook below
even if they did not ask to save it. Clarify ambiguous changes. The hook
does not write the agreement or grant approval.

**Enable notification supervision.** Generate the two additional commands
using the same virtual environment and absolute config path as the bridge.

```bash
cao-adaptation --control-plane-config "$HOME/.config/cao-a2a/config.toml" hooks-config
```

This prints JSON without installing it. Review the paths. For a fresh
installation, put this JSON in `~/.codex/hooks.json` or append each generated
group to the matching array under `hooks` if the file exists. Keep the
project file intact. Codex combines both scopes. Never commit local paths,
trust decisions or state.
In [Codex `/hooks`](https://learn.chatgpt.com/docs/hooks), inspect both scopes
and trust each intended command once. Reload the project and check the list.

| Event | What it prevents |
| --- | --- |
| Project `PreToolUse` matching Bash | Stops the supervisor polling an active Worker's directory while the Worker owns the task. It reads the project's MCP config and is independent of the generated hooks. |
| Project `UserPromptSubmit` | Prompts the supervisor to assess a recognized case change, including discussion that needs no edit. |
| Project `Stop` | Requests correction when the same turn lacks the required check or current readback. A repeated failure reports the unresolved check. |
| Generated `UserPromptSubmit` | Matches the exact delivered notification and active attachment before binding a supervision turn. Pasting a similar label cannot claim a delivery. A prior unresolved failure can surface on a later input. |
| Generated `Stop` | Checks the bound turn against outstanding decisions and can request continuation so actionable gaps are not silently dropped. It never dispatches Work itself. |

**Upgrade from four events.** Check project and user files before merging.
Identify commands, not just event names. Remove only obsolete
`cao_control_plane.adaptation` handlers for `SessionStart` and `PostCompact`.
For `UserPromptSubmit` and `Stop`, replace stale `cao_control_plane.adaptation`
commands with the newly generated ones. Keep one notification command per
event across both scopes. Remove duplicate copies, including old project
registrations if moving them to user scope. Keep one shipped project
`cao_control_plane.case_intake` command **alongside** each notification
command. Restore missing project groups from the updated checkout. Keep
the Bash hook and unrelated handlers, even in shared groups. Regenerating
JSON does not merge or deduplicate registrations.
Recheck trust after changes. Leave existing private receipts in place.

No personal skill is required. Ordinary prompts are not saved as preferences
by these hooks. The operator runbook linked below covers optional
explicit preference management and project memory.
For a local regression without provider turns, install the development
dependencies below and run `python -m pytest tests/test_local_setup.py tests/test_case_intake.py tests/test_supervisor_shell.py tests/test_personal_adaptation.py`.

### Check the supervisor connection

In the supervisor conversation, ask CAO to use this sequence:

1. Read the current `CODEX_THREAD_ID`, call `cao_start` with that exact ID, and
   confirm attachment with `cao_list_managed_workers`. Repeat in a second
   conversation using its own ID. Both lists must remain usable. A ready
   server or working Dashboard alone cannot confirm either attachment.
2. Use `cao_new_worker_thread` with the existing project directory you selected.
   The default runner is Codex. Private placement configuration is generated
   locally on first use. To group Codex Workers, supply a public `project_label`
   with the first `working_directory` and `idempotency_key`. In the same
   supervisor and project scope, reuse the exact label with a fresh key for
   each additional Worker. You may then omit the directory. Specify each
   relative work folder in its instruction. A label grants no permissions.
   See the [Worker protocol](docs/protocols.md).
3. Define the Worker's business purpose with `cao_set_worker_purpose`, including
   its target outcome, acceptance evidence, scope, completion condition, authority
   and action when outcomes remain unmet (`contract.unmet_action`).
   Describe actual use in `contract.future` with `beneficiary`, `situation`,
   `action` and `observable_result`. Use `expected_purpose_version=0` for a new Worker.
4. Give that exact `worker_thread_id` a bounded instruction using
   `cao_instruct_worker_thread` and the current `expected_purpose_version`.
   Include acceptance conditions, scope limits and a `prediction` of the
   observable result under stated conditions. For multiple purpose criteria
   supply `purpose_contribution.criterion_ids` and its `reason`. To revise an unclaimed queued
   task, use `cao_revise_task`; this preserves executing Work and its evidence.
5. Read all complete final outputs. In `cao_review`, assess each
   `review_criteria` ID with a verdict and evidence. Compare the prediction
   with observations in `prediction_check` (verdict, outcome, observed and a
   lesson for a miss or direct failure). A proxy alone cannot establish actual
   use. At acceptance assess the linked purpose criteria in `next_action`,
   using their business IDs. Record the requester's explicit decision separately. Finish or delete the exact disposable Worker when appropriate.

For a first check, use an empty directory and ask a Worker to reply with one
fixed marker without editing files or using external services. Verify that the
result appears in the conversation and Dashboard. A queued instruction or a
Worker completion claim alone is not evidence of accepted completion.

### Model access

**Worker.** With the built-in profiles, omitting `model` and `reasoning_effort`
in `cao_new_worker_thread` uses the provider's defaults. An explicit model ID
or alias takes precedence for that Worker only.

**Independent review.** OpenCAO runs a separate Codex review even when the
Worker uses another model. With the built-in Codex profile
(`default_model = "default"`), the reviewer requests `gpt-5.6-terra`.
Changing the Worker's model does not change the reviewer.

If your account cannot use that review model, edit your local OpenCAO
`config.toml` created by `setup`. Copy the following table once or update
the existing table in place. Replace `your-model-id` with an exact Codex model
ID your account can use for review.

```toml
[runtime.managed_worker_profiles.codex]
adapter = "codex-app-server"
default_model = "your-model-id"
reasoning_efforts = ["default", "low", "medium", "high", "xhigh", "max", "ultra"]
```

This also sets the model for new Codex Workers that omit `model`. The profile
table replaces the built-in set, so keep any other profiles you need, including
the Claude table from [config.example.toml](config.example.toml) if applicable.
If set, `CAO_A2A_MANAGED_WORKER_PROFILES` supplies the full profile map as
JSON and takes precedence over TOML. Restart your local `run-local` process
with the same config after changing the effective settings.

See [managed Worker provisioning](docs/managed-worker-provisioning.md)
for profile and lifecycle details. Administrative `agent create`, `runtime
register`, and `work assign` commands are advanced interfaces; ordinary Work
uses the attached conversation route above.

## Open the local Dashboard

In the activated terminal:

```bash
cao-a2a dashboard-link
```

Open the printed one-use link in your browser. The Dashboard is at
`http://127.0.0.1:8769/dashboard/`; the sign-in link establishes a read-only
session without exposing the upstream credential. Generate a new link when a
link has been consumed or expired. Do not share sign-in links or cookies.

The Dashboard shows objectives and structured reports in full, with folding,
current work and scrollable history. The supervising Codex conversation reads
full captured provider answers. Authentication is required for Dashboard data
endpoints even on localhost. The Control Plane listens on `127.0.0.1:8768`; `/health` and `/ready`
are available for diagnosis. API documentation remains disabled by default.

Optional remote access is configured with **your own** infrastructure and
credentials; see [Dashboard operator edge](docs/dashboard-operator-edge.md).
It is separate from this local quickstart. The repository includes no account,
domain, access policy, tunnel credential, or deployed Dashboard belonging to its
author.

The Dashboard opens on **Worker一覧**. Select a Worker to see its progress
and tasks. In **プロジェクトロードマップ**, choose a project and follow the
paths from your current position to the agreed outcome. Select a goal to
see its tasks and the effect of each next step. The forecast is separate
from confirmed progress. Open **作業の履歴** to find earlier work and decisions.

### Dashboard features that need separate setup

- **Request Worker closure.** This requires a session with request permission.
  The local read-only link cannot submit requests. For a met goal, choose
  **片付け**, review the selection and choose **関連ワーカーをクローズ** to
  submit up to 50 requests. **兼務を除いて選択** replaces your selection
  with eligible Workers who have no other unfinished goal and no remaining
  work indicated. It also excludes Workers with incomplete status data.
  **すべて選択** includes all eligible Workers, even those with other goals.
  **選択解除** clears the selection. Review individual checkboxes before
  submitting and check the resulting Worker states separately.
  See [project and goal controls](docs/dashboard-read-model.md#project-index-and-futura-diagrams).

- **Open a Worker conversation.** On the Mac that owns the installation, run
  `cao-dashboard install-session-opener` once. For a custom installation append
  `--config PATH`. For Claude sessions, install Claude Code first and sign in
  to Claude Desktop. Select a retained Work under **作業の履歴**, click
  **このセッションを開く** and verify that the matching conversation opens.
  See [session opener setup](docs/dashboard-read-model.md#open-a-worker-session-on-the-cao-mac).
- **Access the Dashboard from Codex.** Open the local Dashboard with
  `cao-a2a dashboard-link`. The generated MCP configuration omits the optional
  read-only snapshot server. The `cao_show_dashboard` check requires a
  configured HTTPS deployment and `enable_dashboard_access_probe = true` in
  the `[dashboard]` section. Local-only installs can return
  `dashboard_access_not_configured` while the browser works normally.
  See [Dashboard access](docs/dashboard-operator-edge.md#supervision-independence-invariant).
- **Keep services running after the terminal closes.** `run-local` runs in
  the foreground. For managed startup and remote access, follow the
  [service deployment guide](docs/dashboard-operator-edge.md#owner-local-service-and-exposure-lifecycle)
  with your own credentials.

## Verify and distribute the source

Run these commands from the Git checkout root with Git on PATH. Create
`.venv` with Python 3.11 or later as above, then activate it in each new shell.
For development and the ordinary offline-model checks:

```bash
source .venv/bin/activate
python -m pip install -e '.[dev]'
python tools/check_repository_hygiene.py
python tools/check_publication.py
ruff check .
mypy src/cao_control_plane
pytest
```

The opt-in [real Codex release check](tests/test_public_codex_install.py)
starts a fresh local installation and an actual managed Worker. It uses your
subscription capacity, has no file-changing objective, and verifies captured
output, independent fixture review, requester acceptance, Dashboard access and
Worker cleanup. A skipped live test leaves compatibility unverified.
With the development dependencies installed, Codex CLI on `PATH`, ChatGPT
subscription authentication and Codex Desktop running, opt in for this test
alone. It explicitly requests `gpt-5.6-terra` for both the disposable
conversation (high effort) and the Worker (low effort). It requires access
to that model even if you configured another review model locally. It uses
a fresh installation and a deterministic MCP client for the supervisor.
The [multi-provider test](docs/runtime-adapters.md#live-vendor-acceptance)
has additional Claude requirements.

```bash
env -u OPENAI_API_KEY -u ANTHROPIC_API_KEY CAO_RUN_LIVE_VENDOR_E2E=1 python -m pytest tests/test_public_codex_install.py
```

[tools/check_publication.py](tools/check_publication.py) scans tracked working
files and non-ignored untracked files for unexpected paths, links, private
file types and credential patterns. This check can block an export even when
the offending file would be excluded. Review fixtures and docs manually too.
Pattern checks cannot detect every kind of private information.

For distribution, commit the reviewed source first and verify that HEAD is
the intended commit. From the same activated checkout, run:

```bash
git rev-parse HEAD
python tools/check_publication.py --archive ../OpenCAO-source.zip
```

Export repeats the working tree check and independently checks the committed
files. Only HEAD supplies ZIP paths, bytes and executable modes. Staged edits,
unstaged edits and untracked files never supply archive content. The two file
counts can therefore differ. The tool refuses an existing output file.

Unlike an automatic GitHub source download, this tool adds
`OpenCAO/PUBLICATION-MANIFEST.json` with
SHA-256 hashes of the archived sources. It omits Git history and the virtual environment.
Use an extractor that preserves Unix executable bits for runtime hooks.
Use a Git clone for installation and export. An unpacked ZIP lacks the Git
checkout used by the Codex hooks, and a fresh `git init` has no reviewed HEAD.

## A2A behavior

- A2A protocol version: `1.0`
- The A2A client surface requires a CAO principal; it is not a user-to-Worker bypass.
- `SendMessage` blocks until terminal state or input is required unless `configuration.returnImmediately` is `true`.
- `SendStreamingMessage` and `SubscribeToTask` use SSE.
- A2A Task identity remains stable across internal Attempt retries.
- Task listing is authorization-scoped, cursor-paginated and ordered by latest status timestamp.
- Push callbacks receive an A2A `StreamResponse` with `Content-Type: application/a2a+json`.

See [docs/protocols.md](docs/protocols.md).

## Operations

```bash
cao-a2a status
cao-a2a doctor
cao-a2a backup
cao-a2a prune
cao-a2a dispatcher status
cao-dashboard lifecycle restart --help
```

An explicit CAO system restart or update is an owner-local lifecycle effect,
not a conversation close. `cao-dashboard lifecycle restart` is the discoverable
alias of the controlled upgrade executor: it takes the reviewed offline
backup, fences the exact old Control Plane and Dashboard process groups,
starts both services, and verifies the target release, schema, MCP catalog,
and read surfaces. It still executes when the target release already matches;
identity equality alone is not restart evidence. Print the plan first and
execute the same arguments only with exact owner authorization. See
[Dashboard operator edge](docs/dashboard-operator-edge.md#shared-system-restart-is-not-conversation-close).

See:

- [CAO documentation map](docs/index.md)
- [CAO operator runbook](docs/cao-operator-runbook.md)
- [Architecture](docs/architecture.md)
- [Protocols](docs/protocols.md)
- [Runtime adapters](docs/runtime-adapters.md)
- [Dashboard operator edge](docs/dashboard-operator-edge.md)
- [Security](docs/security.md)
- [Operations](docs/operations.md)

## Validation

CI collects the full suite on each isolated runner for Python 3.11 and 3.13.
The plugin in `tools/ci_shard.py` splits each version into eight shards. Shard 0 runs every eighth sorted node ID
starting at the first. Each runner uses two concurrent pytest processes for
alternate items in its shard (indices i and i+8 out of 16). They share the
checkout but have separate home, temporary and pytest cache directories.
Both must exit successfully. Reproduce the first runner with
`uv run python tools/run_ci_shard.py --ci-shard 0 --ci-count 8`.
Keep collection deterministic across runners of the same version.
Both test checks require every shard to succeed. Local `pytest` runs the
suite with opt-in checks skipped by default. Install Node.js on PATH to
exercise the Dashboard runtime tests. The [offline Playwright check](docs/dashboard-browser.md)
runs once alongside pytest. Both Python jobs require it to pass. For
additional [transport diagnostics](docs/dashboard-operator-edge.md), run
`tests/dashboard_delta.mjs` separately as described in that guide.

```bash
python -m compileall -q src
python tools/check_repository_hygiene.py
pytest
ruff check .
mypy src/cao_control_plane
python -m build
```

Before distribution, run `python tools/check_repository_hygiene.py` in each candidate.
The check follows imports and two separate Python hook launches. It pairs
`runtime.dispatch` with `claude_edit.py` through `CAO_WORK_EDIT_CHECK` and
`claude_update.inject` with `claude_update_hook.py` through `CAO_WORK_UPDATE_HOOK`.
For a missing reference, check the environment binding and command in the
same method. For a missing module, check the packaged sibling file. Keep
the static patterns and `tests/test_repository_hygiene.py` in sync with launch
changes. Hooks remain subject to reachability from an entry point.

The hygiene check also rejects raw `sqlite3.connect(...)` transaction contexts
in runtime code, tools and tests: they commit or roll back but do not close the
connection. Use `closing(sqlite3.connect(...)) as connection, connection` when
both transaction handling and deterministic release are required. Keep resource
warnings enabled; Python 3.13 can report a leaked connection during a later test.

## License

OpenCAO's own code is licensed under [Apache-2.0](LICENSE). Every package
also includes an adapted Microsoft Memora MemoryBuilder subset under MIT,
even without the optional `memora` extra. See [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt)
for the upstream revision, changes, copyright and full permission notice.
The combined distribution declares `Apache-2.0 AND MIT`. Keep both files when
redistributing it. In a wheel, look under `.dist-info/licenses/`.

Python dependencies are installed separately under their own terms. See
`pyproject.toml` for runtime requirements, optional ChromaDB (`memora`),
development tools (`dev`) and build requirements. The source ZIP includes
`uv.lock` with direct and transitive versions across environments. A regular
`pip install .` may select different versions. The separate index builder
also needs upstream Memora and OmegaConf. Python, Codex Desktop and any
other external tools are not bundled. Before shipping an environment,
check the exact packages and native libraries for notices and source
requirements, including any MPL-covered files.

### Verify release packages

Use a clean checkout at the reviewed commit, a fresh empty dist directory,
and the development build dependencies. Run the following on the same HEAD.

```bash
python -m build
python tools/check_publication.py --archive dist/source.zip
python tests/check_distribution.py dist
```

The standard build uses the setuptools command in `setup.py` to write the
sdist with empty user and group names and zero numeric IDs on every file
and directory. Keep this file in the source tree when rebuilding. The
distribution check inspects the original tar headers before applying PAX
overrides and permits only path, size and modification time in PAX metadata.
If ownership checks fail, discard that build and rebuild from the reviewed
sources. Do not publish the original archive or print its member details.

The checks reject unexpected members, changed package sources, executable
mode drift and suspected sensitive metadata. A path-id is the first 16 hex
digits of SHA-256 of the UTF-8 relative path without the outer archive
directory. Identify it locally, remove private records or correct packaging,
then rebuild in a clean directory. Inspect generated metadata and free text
manually for sensitive information before release.
