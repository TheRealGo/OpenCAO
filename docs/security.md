# Security

## Network boundary

The default server binds to `127.0.0.1`. Non-loopback binds require explicit configuration; insecure HTTP on such a bind requires a second explicit opt-in. Host headers and browser Origins are allowlisted.

A2A push targets must resolve entirely to loopback unless remote callbacks are
deliberately enabled. Redirect following is disabled, preventing validation
bypass after the initial URL check.

## Identity and authorization

CAO, requester, and administrative principals receive distinct bearer tokens.
Managed Workers use a separate launch credential lifecycle: CAO creates a
high-entropy one-use ticket, SQLite stores only its scrypt verifier and launch
generation, and the raw ticket remains only in CAO process memory. A one-shot
Unix-socket broker releases the resulting short-lived runtime bearer only
after the kernel-reported peer PID matches the exact launched runner generation
or one of its current descendants. The bridge retains that bearer only in
memory. There is no public HTTP ticket-exchange endpoint.
Runtime bearers are also stored only as scrypt verifiers. Callback credentials
are encrypted with a private local key. Role and launch-generation checks live
in the domain service, not only in HTTP routes.

- Workers read and report only their own Attempts.
- Only CAO principals assign, revise, retry, or instruct Workers.
- Users see only WorkItems where `requester_id` matches their identity.
- Users can accept or reject only after CAO verification and can cancel only their own request.
- The A2A client surface is CAO-only; it cannot be used as a user-to-Worker bypass.
- Dashboard principals are read-only.
- A Worker principal token cannot rotate itself or use context, inbox, ACK,
  handled, report, or heartbeat operations. Those calls require the current
  runtime credential and, except for discovery/first heartbeat, a fresh ready
  enrollment bound to the exact runtime.
- Worker heartbeats cannot persist caller-supplied metadata. They renew only
  the fenced runtime state and lease, preventing a Worker from storing a
  credential or rewriting a later launch command through heartbeat metadata.
- Worker reports are recursively checked for CAO principal, runtime, or
  enrollment credentials before any Attempt, Artifact, Boundary, Message,
  Event, or idempotency result is written.
- Durable instruction recording may bind the exact active Worker thread and
  lifecycle generation to its current connection epoch while that runtime is
  starting or awaiting its handshake. This admission grants no runtime
  authority: actual dispatch and Worker reporting fail closed until the exact
  enrollment has authenticated, discovered the complete MCP tool contract, and
  heartbeated ready. A failed or missing connection may advance to a fresh
  connection epoch, and its pending Delivery may rebind, only after proven
  pre-MCP failure. A dispatched or unknown Delivery is never rebound or retried,
  and a pinned Delivery never falls back to a sibling runtime.

Never place bearer tokens or enrollment tickets in prompts, task metadata,
artifacts, A2A history, runtime configuration, argv, environment, adapter
output, events, or logs. The non-secret capability-socket locator is a transient
launch input and is redacted before any adapter result becomes durable.
REST, MCP, and A2A validation responses omit invalid submitted values and
attacker-controlled nested locations; credential-shaped diagnostics are
redacted again at the final protocol error serializer.

The shared credential detector also recognizes concrete proxy-token assignments,
including prefixed names in HTTP query strings. Command capture withholds a
sensitive stream before writing its body, while retaining its byte count and
digest. Verified artifact reads scan the full text before returning any chunk;
descriptive credential words alone remain valid.

Task packets and Worker reports reject concrete private locators. They preserve
numbered comparisons such as `Run1(baseline)/Run2` and annotated alternatives
such as `Sheet(manual)/CSV(imported)` through submission and readback.
Annotations, filename extensions and following path components remain subject
to the private locator check.
An explicit HTTP method and application route remain ordinary business text
when they follow Japanese prose directly. Private filesystem roots remain
locators even after an HTTP method.
The standalone command in `対話用 /usage`, `スラッシュコマンド /usage` or
`slash command /usage` is preserved on the same line. A bare `/usage`,
file extensions, subpaths and separate path arguments still undergo locator checks.

## Goal and evidence integrity

Every Worker report includes the expected goal version. Stale reports fail closed. Completion claims remain `declared`; CAO review moves evidence to `verified`; user acceptance is separate.

## Runtime execution

Managed Worker launches execute argument vectors without shell interpolation.
Runtime output is drained continuously and retained only up to a configured
bound. Timed-out launch process groups are terminated. Codex approval requests
are denied by default and cannot derive authority from task prose.

## Effect authority

Remote and destructive operations use a separate ledger keyed by principal, kind, target, action and optional content/argv/workdir digests. One-time grants are consumed atomically. A started or unknown operation blocks blind retry until remote state is verified and the record is resolved.

This is an application boundary, not an operating-system sandbox. Run the daemon and Workers as appropriately restricted OS users.

### Case procedures and delegated effects

Schema 55 adds case procedures, delegation conditions and case reservations.
It imports no grants from memory or from old task text. The administrative
supervisor records verified requester decisions and current procedures through
separate authenticated inputs. Only administrators maintain executable
procedures, assessments, pauses and grants. Administrative source labels
identify evidence that the administrator checked. The service does not authenticate the underlying
business document or interpret arbitrary prose as a policy.

Schema 56 adds `case_evidence` without importing any permissions. Only an
authenticated conversation can call `cao_record_case_evidence`. The server
checks the active conversation credential inside the write transaction and
derives the principal and project from its attachment. Other conversations in
that same scope can read and revise the records. Neither a Worker nor a runtime
credential can write them. Store opaque labels only. Do not include excerpts,
credentials, private paths, identities or document URLs.

The two revision streams describe what the conversation reports. Neither
authenticates the requester. Neither enters grant matching, validates a
condition, consumes a use, changes a stop or modifies the registered route.
The review input separates `conversation_evidence` from `supervisor_effect`.
A matching step or source label does not prove approval. A withdrawal here
does not revoke a grant. Stop acting and use the administrative controls
below to reconcile a changed authorization. See `tests/test_case_evidence.py`.

* `POST /api/v1/effects/practices` takes an active `attachment_id` and a `step`.
  Use an opaque case ID unique to this supervisor, bound to the attachment's
  project scope. The step includes `case_id`, `revision` (1, then increment by
  one), `stage`, `kind`, `target`, `action`, `source` and any exact content,
  argv and workdir digests. Use safe identifiers. For paid work include positive
  integer `cost` and `unit`. Record `paused`, `valid`, `assessment_source` and
  optional timezone-aware `valid_until` alongside the step when applicable.
  Record the next stage only after checking its prerequisites. The ledger
  compares the latest recorded stage and does not infer advancement from a
  successful submission. Changing a procedure cannot create a grant.
* `POST /api/v1/effects/grants` or administrative `cao_grant_effect` accepts
  `delegation` with `case_id` (or `*` for common authority), requester
  `source`, `strength` (`allow`, `ask`, `deny`, `stop`), optional
  `require_valid`, and optional `budget` and `unit`. Use the supervising
  principal. Keep existing kind, pattern, digest, expiry and standing checks.
  A single-use permission should bind the exact case, target, operation and
  payload. Active stops and denials override positive rules. Otherwise the
  case precedes common authority, digest-bound entries precede broader ones
  within that scope, then the newest matching entry wins. Expired, consumed
  and revoked selections cannot silently fall back. Revoke with
  `POST /api/v1/effects/grants/{grant_id}:revoke`. Preserve historical
  operations. A replacement budget is an independent authorization, so
  explicitly account for existing commitments before granting one.
* Pass the same `case_step` plus exact execution fields to `cao_check_effect`,
  `POST /api/v1/effects:check` and `POST /api/v1/effects:start`. Only start
  reserves the cost and consumes one-time authority, in the same transaction
  as the operation. Budget is shared across all uses of that grant and is
  conservatively reserved even on failure. No automatic refund occurs.
  Started or unknown results also fence a changed destination in that case
  until resolved. For the same supervisor, target and action, exclude an
  unsettled operation only when both case IDs are recorded and different
  and both content digests are known and different. Otherwise verify the
  prior result first. Never resolve another case to reveal a local stop.
  Legacy checks retain their existing path outside registered
  routes. The same principal cannot omit the case for a recorded target and
  action, including an old route. Case grants never enter legacy matching.

The [operator procedure](cao-operator-runbook.md#check-a-business-case-before-setting-purpose-or-issuing-work)
and `tests/test_case_policy.py` cover the decision and reservation paths.
