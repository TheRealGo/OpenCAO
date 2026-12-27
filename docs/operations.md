# Operations

CAO model operations start with the [CAO operator
runbook](cao-operator-runbook.md). This document is the deeper owner/operator
reference for process, database, backup, and deployment effects.

- Owner: Control Plane maintainers
- Lifecycle state: current
- Primary validation: `test_api.py`, `test_cli_doctor.py`, and lifecycle tests
- Review trigger: readiness fields, dispatcher cadence, diagnostic conditions,
  authority mode, backup, or deployment behavior changes

## Private state

Default directory: `~/.local/state/cao-a2a` (`0700`). Database, WAL, shared-memory, token export and callback key files are kept at `0600`.

## Health, readiness, and diagnosis

Readiness verifies historical requester decisions against their original sealed
Attempt and Review, allowing an older Work generation after correction or task
revision. A historical rejection does not become invalid when the Work advances.
New decision admission and current completion acceptance still require the current
Work generation; historical decisions cannot accept a later task.

These surfaces answer different questions and are not substitutes:

| Surface | Authentication | Meaning |
| --- | --- | --- |
| `/health` | none | Process and protocol identity only. HTTP 200 does not prove that CAO can safely accept work. |
| `/ready` | none | Bounded serving-readiness projection. HTTP 200 requires database integrity, canonical authority, a healthy kernel projection, and a live Dispatcher with a recent error-free cycle. |
| `cao-a2a doctor` | owner-local CLI | Deeper integrity, permissions, lease, effect, Delivery, and push-delivery diagnosis. Its process exit status follows `ok`, while `degraded` preserves nonblocking conditions that still need operator attention. |

### `/ready` Dispatcher contract

When a recovery supersedes the source of an assignment review, verify the
original recipient and attachment and the event order. The recipient must
have acknowledged the delivered source before the review was created, and
supersession must follow creation. This preserves the original notification's
provenance without reopening the source or authorizing another delivery.

The unauthenticated response contains a safe `dispatcher` projection, never an
owner token, credential, private path, or raw error. `ready=false` with HTTP
503 names one or more bounded issues:

- `dispatcher_not_running`: the background Dispatcher is stopped;
- `dispatcher_cycle_error`: its latest cycle has a sanitized error code;
- `dispatcher_cycle_stale`: no valid cycle timestamp exists, or its age exceeds
  `max(60 seconds, 2 * dispatcher_recovery_scan_seconds + 5 seconds)`; or
- `dispatcher_status_unavailable`: the bounded Dispatcher status projection
  could not be read, so readiness fails closed without returning raw details.

The projection includes `running`, `last_cycle_at`, sanitized `last_error`,
`cycle_age_seconds`, `stale_after_seconds`, and `issues`. It also exposes only
bounded counts for queued, leased, active, and unknown-outcome Deliveries plus
pending push deliveries. Those counts support unauthenticated readiness
diagnosis; they reveal no owner capability and do not, by themselves, make the
Dispatcher cycle unhealthy. Use `cao-a2a doctor` for the deeper outcome gate.

A live idle Dispatcher waits for an actual commit, native event, or persisted
deadline without periodic scans. That wait remains healthy even when the last
cycle is old. Resuming it updates `last_cycle_at` before cancellation cleanup
and the next scan, so those steps receive the same existing stale-time budget.
A stalled resumed cycle still becomes unhealthy when that budget expires;
stopped Dispatchers and recorded errors remain unhealthy independently.

### `cao-a2a doctor` outcome contract

Doctor reads one committed SQLite snapshot through the existing read-only
connection path. It remains usable while another WAL writer is active and
never initializes or migrates the database, creates missing state, repairs
permissions, expires runtime leases, or schedules recovery. Permission faults
are reported as observed; lease expiration remains the Dispatcher/runtime
lifecycle's responsibility. A missing database is a diagnostic failure.

`ok=false` and exit status 1 mean at least one blocking condition, integrity
failure, or permission failure exists. `ok=true` returns exit status 0, but
`degraded=true` still requires the named conditions to be understood before an
operator describes the system as fully healthy.

| Durable observation | Condition | `ok` | `degraded` | Operator meaning |
| --- | --- | --- | --- | --- |
| Effect status `unknown` | `unknown_effect_outcome` | false | true | Preserve the unknown effect and reconcile authoritative evidence; never retry it blindly. |
| MessageDelivery status `dispatched` | `unknown_delivery_outcome` | false | true | The handoff may have occurred; resolve from target evidence before any retry. |
| A2A push delivery status `dead` | `dead_push_delivery` | false | true | A required notification exhausted delivery and needs explicit repair or reconciliation. |
| Effect status `started` | `effect_in_progress` | unchanged | true | Work is still in progress, not yet an unknown outcome; inspect before shutdown or close. |
| Ordinary MessageDelivery status `dead` | `dead_delivery_history` | unchanged | true | Terminal delivery history is visible for diagnosis but does not alone block `ok`. |

The result keeps separate counts for started and unknown effects, unknown
Delivery outcomes, dead ordinary Deliveries, and dead push deliveries.
`unresolved_effect_operations` remains their started-plus-unknown compatibility
total; operators must use the split fields and condition arrays for decisions.
Do not reinterpret a blocking condition as user-owned work merely to obtain a
green diagnostic.

## Backup and restore

`cao-a2a backup [destination]` branches before `Database` construction, so it
never creates or migrates the source schema. It validates the owner-only CAO
application/schema identity and integrity, uses SQLite online backup into a
private temporary file, verifies the backup identity, fsyncs it, atomically
replaces the destination and fsyncs the containing directory. The
default destination is `backups/control-plane-latest.sqlite3`: an explicit
backup replaces that one file instead of accumulating timestamped copies.
An explicitly supplied destination remains an operator-selected backup.
The controlled Dashboard lifecycle upgrade uses the same primitive with replacement disabled
for its plan-bound temporary rollback copy. After all service readiness gates
and any requested Codex reload succeed, it verifies the exact file identity
and SHA-256, deletes only that copy, and returns `backup_retained=false`.
A failure or unknown outcome before that point preserves the copy for an
explicitly reviewed recovery. Unrelated or replaced files are never removed.
Upgrade preflight also requires the loaded
Control Plane arguments to match the reviewed plist and its single explicit
owner-only config to contain an absolute `state_dir` resolving to that same
plan-bound database; defaults, tilde-relative values, and environment
overrides cannot redirect the restart to an unprotected database.
Before that final backup, the lifecycle controller binds the complete Edge and
Control Plane process groups to macOS audit tokens, proves every exact root and
child execution has exited, and requires both groups to be empty. A stalled
graceful shutdown is escalated only through those tokens; unknown new members
fail closed before the database can be migrated or a replacement daemon can
start.

Restore only while the daemon is stopped:

1. preserve the existing state directory;
2. replace `control-plane.sqlite3` with a verified backup;
3. remove stale `-wal` and `-shm` files;
4. run `cao-a2a doctor`;
5. start the daemon and check `/ready`.

## Retention

Retain the minimum state required for current authority, exact replay fences,
unfinished work, and concise failure diagnosis. Prefer a targeted read from
the canonical source to an additional transcript, report dump, or database
copy. Development evidence must not retain whole database snapshots after a
successful update or copy logs into multiple evidence directories. Do not
export organization records to cloud storage without explicit authority for
the exact data and organization. Provider selection alone is not export authority.

`cao-a2a prune` removes handled old messages and old events only after excluding
durable authority that remains executable. The exclusions are deliberately
narrow: a canonical recovery notification for an open
`system_reconciliation` Boundary; the path- and content-free
`artifact.content_read` record that enforces exact chunk-read replay; an event
sequence still referenced by a provider circuit; and the exact conversation
close authority chain needed for a later ordinary or provider continuation.
Both current and legacy close receipts retain that chain. Copied or malformed
recovery messages, unrelated handled messages, ordinary cancellation/stop
history, and unrelated events remain eligible for normal retention pruning.

## Dispatcher

The Dispatcher leases and processes up to `dispatcher_concurrency` runtime
MessageDelivery and push-delivery records per cycle. An expired pre-dispatch
lease is safely requeued. A post-dispatch uncertainty remains `dispatched` and
must be resolved from target evidence before retry. This distinction prevents
duplicate prompts after a crash between runtime handoff and database
acknowledgement.

Delivery ordering serializes only an active handoff. A Worker's unknown
Delivery or effect remains a blocking unknown outcome. For an attached CAO
wake, however, a `dispatched` predecessor whose serialization lease is absent
or expired and no longer has active Dispatcher/runtime ownership remains
immutable unknown evidence but cannot permanently hide a later, independently
committed state-change wake on the same conversation. The exact unknown
Delivery is neither retried nor rewritten. It is also excluded from the
attachment inbox and cannot be acknowledged by ID; a later CAO turn must not
accidentally convert it to handled history while draining the lane. A handoff
still owned by the running Dispatcher or a busy CAO runtime blocks the lane
even if its short claim lease elapsed during a longer model turn. Therefore a
completion queued behind active ownership may be transient; one still hidden
after ownership ended and a fresh successful Dispatcher cycle indicates a
stale or unhealthy Dispatcher and must not be repaired by retrying the unknown
Delivery.

Routine Worker progress and captured output are retained without creating a
CAO Delivery. A report answering an exact pending status request still wakes
CAO once; later unsolicited progress returns to history-only. Questions, blockers,
completion claims and settled provider turns
without a report still create an actionable Boundary. Before claiming CAO wakes,
the Dispatcher also coalesces an older unclaimed queued informational wake
(structured `progress` or automatic output availability)
when the same sealed task, Work and Attempt already has a later question,
blocker, completion, or recovery Boundary on the same attachment. Only the
wake Delivery becomes terminal history with
`cao_progress_wake_superseded_by_boundary`; the original progress Message,
Event, Attempt, and all Worker evidence remain immutable. This prevents a
stale progress turn from delaying the actionable Boundary without turning
silence or elapsed time into lifecycle evidence.

Accepted native notifications have a separate execution lifetime. A CAO may
read and settle a Delivery during an already active conversation turn while
its wake still waits in Codex's persistent queue. The Dispatcher reconciles
that queue on relevant committed state changes and on its bounded recovery
scan, including after restart. Existing successful queue-admission evidence,
the exact attachment, logical Delivery identity, current generation and
unchanged notification input must all match before it uses the official
`thread/queue/delete` operation on that exact queued submission.

Handled and terminal-dead Deliveries retain all their recorded state; only
their obsolete native wake is removed. An accepted informational wake may be
superseded only after the provider confirms deletion and a later Boundary
notification for the same sealed task still exists. An accepted purpose wake
may also be superseded when its exact durable continuation has advanced to a
recorded next action, observation/input wait, pause, achievement, or revised
purpose. This includes an older-generation wake while a newer decision is
pending; the current-generation pending wake remains actionable. The same
queue admission, unchanged input, exact identity and confirmed-deletion rules
apply. Worker output receipts,
message payloads, purpose, Review and disposition records remain intact; queue
cleanup never manufactures a read, ACK, handled receipt or acceptance. Current
unread output, actionable boundaries, unknown dispatches, other attachments,
user input and edited queued notifications are outside this operation.

If queue consumption wins the race, `deleted=false` preserves the active turn
and its Delivery. Each removal intent is recorded before the provider call,
and its exact response is recorded separately. A failed or missing deletion
response leaves a durable unresolved outcome, exposed as
`cao_notification_queue_unknown_outcomes`, including after a process restart;
the next scan reads the queue again before considering any effect. Queue
absence alone is never proof of consumption or CAO completion. Cleanup failure
is reported separately as `cao_notification_queue_error` with bounded
`cao_notification_queue_failure_counts` for timeout, authorization, missing
runtime/adapter, provider operation and reconciliation failures. Raw exception
text and private locators are never returned. A later scan with no obsolete
notifications clears the transient diagnostic; durable unknown removal evidence
remains intact. Cleanup failure does not block ordinary Worker delivery,
attachment, or lifecycle authority.

An exact provider response that a historical native thread is archived or has
no retained rollout means its queue cannot currently be reconciled. The
Dispatcher preserves that Delivery and any unknown removal outcome without
reporting a live provider failure, restoring the thread, or replaying input.
Other provider failures retain their bounded diagnostic. Only an actual queue
deletion response can record a cancellation receipt.

HTTP authentication runs in FastAPI's worker pool, as do integrity and
projection reads. A database wait in one authenticated request must not hold
the event loop or delay an independent health request. Credential validation
and protocol, role and conversation-scope restrictions remain per request.

`cao-a2a effect run` computes the exact argv and working-directory digests,
reserves authority, executes without a shell, and records only an exit code and
output digest. `cao-a2a effect recover` marks reservations left `started` by a
prior process as `unknown`; matching effects remain blocked until verified.

An expired CAO ReasonerTurn or proven incomplete provider turn admits one
repair wake for its exact Boundary. Both paths share the same durable recovery
identity; switching between them cannot restart the repair loop. If that repair
also ends without a decision, the system records a `wait_user` disposition and
queues requester consultation in the same transaction. Its completed synthetic
turn has explicit `system_supervision_recovery` provenance: it is neither an
LLM judgment nor purpose verification. Work, purpose, unknown effects and the
same-Work continuation remain intact. No periodic scan can convert this into
another identical reasoning wake, task success, or unowned failure.

An authenticated Continue/Correct disposition denied by unsettled execution
likewise returns an actual `wait_user` result. No Worker command is sent. The
original request digest makes retries return that same consultation outcome.
Callers must inspect the returned kind instead of treating any successful API
response as execution of their requested operation. Stale authority, invalid
leases and malformed requests remain errors with no escalation side effect.

Requester communication has its own recovery: one proven incomplete notice
may be reissued, but interruption of its replacement records
`requester_communication_unavailable` with a terminal failed Delivery. The
consultation remains visibly unresolved in Work, inbox and Dashboard; it never
replays Worker work or recursively invokes the model. A subsequent explicit
requester response can continue the same Work. Transport failures retain their
existing exact-connection recovery path. This is escalation of an unmet duty,
not an automatic stop or acceptance condition for the entrusted purpose.

## Canonical authority

The Control Plane database is the sole authority. Its only supported mode is
`canonical`; domain writes, effects, runtime dispatch, and supervisory
decisions all pass through the same transaction boundary. An alternate writer,
shadow scheduler, or operational fallback is a deployment error, not a mode
that the running system can enter.

## Token rotation

`cao-a2a agent rotate-token <principal-id>` invalidates the previous token immediately. Update client configuration atomically when uninterrupted operation is required.

## Logging and audit

The Control Plane and Dashboard disable routine Uvicorn HTTP access logging.
Process and application error logging remains enabled. Domain history, message
delivery, task transitions and effect authority are durable database records
and should be inspected there rather than duplicated in log text.
