# Managed Worker thread lifecycle

Each managed Worker has one opaque `worker_thread_id` and one monotonically
increasing lifecycle generation. The identifier represents CAO supervision of
a Worker lifecycle, not a Work, process, credential, runtime session, workspace, or
provider-native conversation identifier. Ordinary listing and lifecycle use
are project-scoped: any currently attached CAO conversation for the same CAO
principal and project can list and operate the exact Worker. The attachment
that created the Worker is retained as provenance, not ownership. Foreign-project
and unknown identifiers remain indistinguishable.

The conversation-facing lifecycle is:

```text
New -> active -> Close (Finish) -> archived -> Resume -> active
        |                              |
        +------------ Delete ----------+-> deleted
```

`cao_new_worker_thread` performs **New** without creating a Work or Goal.
Directory and idempotency key are sufficient; runner defaults to Codex, the
server profile supplies model and reasoning effort when omitted, and an absent
display name becomes the fixed safe `Codex Worker` or `Claude Worker` label.
No Directory basename is reused as public metadata. Its result and
`cao_list_managed_workers` expose the opaque thread identifier, public state,
generation, and bounded display/launch-profile labels. Runtime, enrollment,
provider-session, and workspace identities remain private.

Within a single list snapshot, the service groups continuation event sequence
numbers by Worker thread and explicit successor purpose digest. These are
lookup candidates only. The usual purpose version, ownership, rejection and
ordering checks still apply. The lookup is discarded after the read. Listing
neither consumes a notification nor resumes a Worker.

`cao_instruct_worker_thread` is the separate task operation for one exact
active thread. It requires the thread, bounded `instruction`, current
`expected_purpose_version`, and idempotency key. Title is optional and maturity defaults
to the explicitly stored `unset`; `defined` alone requires an acceptance
condition. The instruction is durably queued even when its Worker connection
is unavailable or the Worker already has unsettled Work. Every call creates a
separate Work record; it never ends or replaces the Worker. Record independence
does not establish that the outcomes are independent or should share a Worker.
CAO first makes the [allocation judgment](cao-operator-runbook.md#choose-worker-allocation-before-new-or-instruction)
from actual dependencies and resources, including whether shared-asset conflicts
favor the same Worker or separate Workers with ordering or isolation. Queue
admission never selects that policy or imposes a task-count limit. The current CAO
attachment becomes that Work's report/review destination. New and instruction
remain separate commands so neither lifecycle nor task state is inferred.

`cao_finish_worker_thread`,
`cao_resume_worker_thread`, and `cao_delete_worker_thread` require that exact
identifier and an idempotency key. `expected_generation` is an optional
compare-and-swap guard for advanced callers, not a prerequisite for ordinary
control. “Close”
in the requester-facing four-operation lifecycle maps to the existing Finish
operation and its resumable archive. A stale generation cannot mutate a newer
lifecycle. A foreign or unknown identifier is reported as the same scoped
not-found condition.

## Business purpose and CAO judgment

CAO is the Chief Agent Officer: one CAO supervises multiple Workers and knows
why each Worker's business responsibility exists. Each logical Worker retains
its own business purpose independently of individual Work instructions. CAO
uses that purpose to define outcomes and evaluate submitted evidence against
task background and acceptance. The Worker owns ordinary method choices,
diagnosis, implementation and experiments within its sealed task. CAO returns
missing evidence or unmet outcomes without taking over execution or imposing
approval on each choice; scope, authority, resource and unresolved blocker
boundaries still require supervision. A task is often a checkpoint toward the
purpose. Accepting a satisfied task does not complete or revise the purpose;
delegate the next outcome without moving the current acceptance conditions.

### Writing a stable purpose

CAO writes the purpose as the state the requester needs to achieve, together with
the background that explains why that state matters. Keep it within the entrusted
responsibility and make achievement recognizable. A broader slogan loses the
decision boundary; a list of immediate tasks loses the reason for doing them.
An issue's title, WHAT or WHY can supply evidence, but does not determine the right
purpose by itself. Planning vocabularies and analogies are optional aids.

Use the existing `purpose` text for background, need and desired state. Use the
structured contract below for observable conditions and boundaries. The current
task explains which unmet condition it addresses and what evidence it should
produce. Methods, intermediate deliverables, approved message payloads and
unrelated operating rules belong in their task or authority context, not in the
business-direction statement. Identify who benefits, what changes for them and
why, then write an observable outcome instead of copying the background.
A single bounded need can have one condition. Use separate conditions when
independent changes need different evidence. Never invent an umbrella goal.

For example, a purpose can be that users can recover saved work after an
interruption without losing confirmed changes, because interruptions currently
prevent reliable use. Reproducing the loss, comparing recovery methods and
verifying a repair are possible tasks serving that same state. A failed method
changes the next investigation, not the desired state.

Before revising purpose, distinguish a real change in the entrusted need or
desired state from progress, a new method, a checkpoint or fulfillment of an
existing approval condition. Retain the purpose in the latter cases. A correction
to sealed scope or authority still uses the explicit versioned contract; preserve
unchanged background and outcome, and identify the exact correction. Do not
rewrite business direction to accommodate a rejected instruction. A genuinely
new requester responsibility may justify a new direction; related work is not
permission to enlarge the existing purpose.

When a task meets an unexpected obstacle, CAO and Worker should be able to explain
the same chain: the required state, the condition still unmet, the observed
evidence and uncertainty, the check or condition needed next, and why the proposed
authorized action can close that gap. CAO reviews that reasoning rather than
replacing purpose with the obstacle or insisting on a method that no longer works.

### Futura — planning from actual use

**The future for CAO itself.** A person describes an outcome once and
continues working with the same CAO over time. When a report arrives after a
long conversation, CAO can recover the original intent, notice what is still
missing in everyday use, and act without a reminder. The person gets a usable
result and a report of what was actually verified. Normal operation should
never require replacing CAO.

#### Shared outcomes across Workers

Use [the v1 examples](futura-goal-graph.md) and the executable examples in
`tests/test_goal_graph.py`. A shared goal has its own `goal_id` under the
authenticated project scope and CAO principal. Similar text and Memora matches
never establish identity. CAO writes decisions through `cao_decide_shared_goal`.
SQLite events preserve revisions. Start with `expected_revision=0`, a `definition`
containing the intended `future`, a root condition ID and a list of conditions.
Use the returned revision for the next update. If another decision won the race,
read current evidence before deciding again. Definition and binding lists replace
their predecessors in full. Judgments and allocations update individual nodes.

Begin from the actual request, including any operation the user expects the
system to perform unaided. The existing plan and instruction checks receive the active purposes in the same
project and principal, including peers already bound to a shared goal. At dispatch,
the reviewer identifies which criterion supplies or uses a result, or which
conditions jointly contribute to the requested outcome. The system checks those
relationships against the graph for the selected criteria, their roles, the
direction of dependencies and the kind of influence. A required input already
accounts for enabling its consumer on that criterion. An optional enabling
effect alone cannot satisfy a required input. If the instruction requires a
specific source, it must be necessary on every route to the consuming
condition. An interchangeable contribution can use a single branch. When the
source is compulsory for only one consumer, correct that consumer’s inputs
with the current goal revision, preserving valid alternatives elsewhere.
A missing link is returned to CAO for correction without sending the task or
requesting permission from the user. An independent task proceeds normally.
For each relationship, use the peer number from the current review input
and a `peer_criterion` key from that same peer’s conditions. Only a peer with
no conditions takes `null`. The output schema groups peers with identical
sets of keys. It includes unregistered dependencies so the reviewer can
report them as `needs_evidence`. The service independently checks the pair
before checking the graph. An invalid pair stops dispatch as `unavailable`
with `relationships/peer_criterion`, even after process exit 0. Do not
automatically resend the instruction.
The reviewer receipt binds the context by digest. Peer descriptions are
excluded from the assigned packet.

* Give each condition one ID, statement, required evidence and reason. An
  `observe` node requires its own observation **and** every input. Use a derived
  `all` for compulsory checks, `any` for alternatives and `sum` for additive
  quantities with a threshold. Sum only observations and other sums in the
  same unit. Assign the same `result_id` to repeated measurements of one
  contribution. Conflicting amounts are rejected. Keep essential safeguards
  outside a sum. Signed influences (`enables`, `conflicts`, `improves`,
  `degrades`) carry reasons for CAO to assess. Only explicit inputs gate a result.
  `influence_reviews` shows sources, potentially affected downstream conditions
  and bindings. Compare `reconsider` with the latest observations when choosing
  the next allocation. A change in an advisory influence preserves valid evidence.
* Bind `produce`, `verify` and `use` to the public Worker, purpose version,
  local criterion and shared node. When defining a purpose, supply
  `shared_goal` with its ID, expected revision and links. Rebind explicitly
  after a purpose revision. Existing purposes can join by a bindings update.
  The assigned task freezes the matching roles, graph revision, condition
  versions and forecast in CAO events keyed by Work and Goal version.
  Worker packets retain their original scope. Reassignment preserves evidence.
  `dependencies` lists potential transfers between Workers. On one condition
  the producer supplies the verifier and both can supply the user of the result.
  Across conditions, `required_inputs` lists the prerequisites shared by every
  route to each condition. An `any` or `sum` group preserves requirements common
  to all its branches. The current availability of just one branch does not
  make its source a permanent requirement.
* Before revising an existing goal, read its `definition.future` (beneficiary,
  situation, action and observable result) and revision in
  `cao_list_managed_workers.shared_goals`. Use `cao_decide_shared_goal` with
  the same `goal_id` and exact `expected_revision` for each step. Record
  interview observations in `direction.facts` and the rationale in
  `direction.reason`. Keep proposals separate from decisions.
  * For `kind=proposal`, give `proposed_future` or a proposed `method` alone.
    The agreement, evidence and work decisions stay in force.
  * For `kind=method`, name the new `method` and list affected condition IDs
    in `affected`. Only their contributions become pending. Prior observations
    and successful use survive. Record new measurements separately.
  * For `kind=agreement`, supply the complete revised `definition` when the
    scene or root changes. By default, reassess all observations. In
    `direction.retain`, map each still-applicable passed observation ID to
    its specific justification. Its definition and prerequisite route must
    remain valid. For example, latency may still apply when admission rules
    change. Read `history` for before/after, prior evidence and affected Work.
    Recheck stale observations with fresh evidence, then verify actual use
    against the revised scene. Rewording old evidence does not prove a new run.
* Compare frozen `assigned_goals` in `cao_get_work` with the current goal's
  `contributions`. Match by Work ID, task goal version and original
  `source_node`. For a one-off without a matching binding, add a
  `contributions` entry with `work_item_id`, `goal_version`, `source_node`,
  `prediction` and `reason` for that exact current Work on this attachment.
  This adds no Worker binding. Link a new one-off version explicitly.
  Compare the registered project in `cao_project_goal_map` with
  `work_project` and `goal_project` on the one-off. Placement is a review
  cue only. It never proves a condition, changes membership or authorizes work.
  A link between different registered products without `cooperation_reason`
  stays `unconfirmed`. It does not put the Work on the other product's
  review list just because the condition names match.
* On an agreement change check the goal's `unresolved_work` in
  `cao_list_managed_workers` and in `cao_get_work` for the exact Work/version.
  This records explicit placements on that goal without a confirmed scope.
  Leave uncertain records pending. Neither moving a card nor adding a link
  alone releases the hold. To correct a mistaken cross-product proposal,
  submit a `withdraw` reassessment on the proposed goal with the original
  three keys and reason only. This withdraws the link, never the Work.
  After reconnecting, compare the withdrawn goal by `goal_id` in
  `cao_project_goal_map` with the decision returned by `cao_decide_shared_goal`.
  A withdrawal alone advances that goal's revision by one. If it stays
  `met`, both its `goals` entry and `last_met` show the new revision.
  Check the unchanged observations and use separately. The withdrawal
  supplies no new evidence and does not revise the tree or other goals.
  Link the correct condition on the intended goal, reread its revision
  and reassess it before continuing. Check the old decision in `history`.
* For real cooperation, specify `cooperation_reason` on the target link.
  Explain why this Work serves that product and whether the placing
  product's agreement applies. Record each affected goal separately.
  If only the other goal applies, changes to that goal drive review.
  To confirm an uncertain link later, include `cooperation_reason` in
  a `continue` or `change` reassessment on the target after checking
  all unresolved placements for this version. Read back `resolved_placements`
  for their goal IDs and revisions. Repeating a cooperation review keeps
  earlier resolutions for those exact revisions. Check new pending work
  separately. Existing pending contributions on
  either goal still need their own review.
* For each pending contribution submit `reassessments` with the same three
  keys, a `decision` and its `reason`. For `continue` give the same current
  `node` and a prediction. For `change` give the revised `node` and prediction.
  For `unnecessary` omit both. Read back the decision and check the current
  node against `definition.conditions`. Unresolved placements and pending or unnecessary contributions
  prevent both task revision and same-version `cao_dispose_boundary`
  commands (`continue` and `correct`) for that Work. On
  `shared_reassessment_required`, read the contributions for the exact
  Work and version. Resolve pending contributions via `cao_decide_shared_goal`.
  An unnecessary contribution has no current node. If a new need arises,
  explicitly use `change` with the new node, prediction and reason.
  Check the latest condition and prediction before explicitly issuing an
  appropriate command on the open boundary. Review alone sends nothing.
  Align changed bindings explicitly. None of these judgments dispatches, cancels, grants authority,
  clears waits, retries operations or accepts a Worker report.
* Enter evidence for each observed condition with its verdict and result ID.
  A changed prerequisite invalidates dependent observations until CAO checks
  them again. A continuously valid route in an `any` group preserves the
  group. Model route-specific results as separate observations below that
  group when results depend on the route used. A newly introduced fallback
  cannot retroactively validate an old result. Record expiry as a new judgment
  when learned. No timer changes evidence.
* Read `shared_goals` in purpose and instruction results, purpose progress,
  report context, review and final assignment review. Compare `assigned_goals`
  with the latest conditions. `impact` shows potential reach. `affected_bindings`
  identifies observations requiring recheck. `gaps` traces missing inputs of
  the root. An unverified observation differs from a known failure. A missing
  optional enhancement cannot block success. `verify_outcome` still requires
  `observed_use` and Futura's literal comparison against the scene and required
  observations. For a shared outcome it traces the observed route across conditions.
  For shared goals, cite the start and result directly from `observed_use`.
  A condition's assessment can support its own coverage only. A positive
  comparison cannot use a clause ending in an explicit non-execution
  status such as `未実行`, `未実施` or `not run`, even by quoting just its
  subject. A comma following such a status ends that clause. In
  `予備試験は未実施、東口だけが開いた。` the gate opening can support a
  result, while `予備試験` cannot. The same applies in reverse order when
  the negative clause names its own topic. A comma between a topic and
  its negative predicate does not separate them. Never join excerpts
  across an excluded clause. This limited check
  does not establish the meaning of arbitrary prose. Rejection leaves the
  previous revision intact.
  The same dependency rules decide whether the supported observations suffice:
  a working alternative can carry its branch while independent mandatory checks still apply.
  For individual and shared achievement, the comparison must
  cite the observed start and resulting effect from the observation, report
  or verified answer.
  Coverage uses only the current purpose or shared observation IDs. CAO's
  checks on captured output describe a task review. Their count and IDs do
  not define the submitted content. Futura can use the verified original
  answers from the same reviewed attempt and stream without retaining
  another copy. An unrelated or repeated ID, an
  untraceable quotation or missing coverage cannot establish success.
  Report the failed check even if the reviewer wrote a favorable summary.
  Show which steps the test supplied in advance. A fixture supplying a required
  action leaves the outcome unverified even with all criteria green. A requested
  intermediate result needs evidence only through that result. Keep outstanding
  checks visible across handoffs. Release or recovery checks alone cannot discharge
  a pending purpose. Record a subsequent contradiction with `counterevidence`.
  A graph judgment never resumes or closes a Worker or changes a Work verdict.
* Before dispatch record loss impact separately from priority, constraints,
  rationale, predicted impact and untried options. Supply `allocations` for
  each dispatched node listed in `allocation_needed`. Refresh the choice when
  its condition version changes. The instruction check uses the frozen choice.
  Compare the forecast against the actual effect on other purposes at
  review. Record a scoped lesson for a miss using `prediction_check.lesson`.
  Compare candidate revisions in full before merging equivalent lessons with
  Memora. A local ranking does not transfer. Untried options remain unobserved.

**Reassigning an unmet outcome.** The attached CAO sees project-level
`shared_goals` in `cao_list_managed_workers` even when the Worker list is
empty. The same snapshot supplies unmet goals in `assignment_review.shared_goals`
on that list and after the final `cao_mark_handled`. While reports are queued,
the internal after-report check defers both Worker and shared-goal review.
An explicit list request still returns the project snapshot. Scope comes from the authenticated principal and project.

Read the graph revision, evidence and gaps before choosing a replacement.
`unassigned` means no current binding survives. `unassigned_gaps` identifies
missing conditions without a current producer or verifier. Only an active
thread with the exact purpose version and criterion can supply a current
binding. Old links appear separately in `inactive_bindings`. A pause can
leave a valid binding with no available candidate. Respect the hold.

The general candidate list covers independent purposes. For a particular
goal consider only its own `candidates`, which match current bindings to
ready criteria within the existing allocation controls. To reassign, send
`cao_decide_shared_goal` with the exact `goal_id`, `expected_revision` and
the full desired `bindings` including retained current links. Each new link
requires a public Worker ID, current purpose version, criterion, role and
node. Check the result before issuing a separate authorized instruction.
For a purpose change, `cao_set_worker_purpose.shared_goal` replaces only
that Worker's participation. Other Workers' superseded links remain historical
and cannot veto the edit. A revision conflict requires another list read.
Neither operation transfers a previous task's authority or changes its
frozen roles. See `tests/test_goal_reassignment.py`.

For example, require both entrance checks and the independent atomic write.
If the west entrance has a valid backup, only its source uses `any`. On a bad
roster, reassess the east result. Preserve the atomic write evidence. If the
backup expires, reassess west too. CAO can allocate today's last tester to
duplicate-entry prevention and run both checks in parallel once capacity returns.

**Conditions and dependencies.** Choosing the next step depends on the
original purpose, the latest evidence, explicit holds, authority and priorities
surviving loss of conversational context. Each report requires the original
prediction. Its comparison determines what remains unproven and which
assumption to remember. Revisit the complete use case even when no tasks are
listed. Resume a runnable step, or raise the specific missing decision with a
recommendation. Preserve a genuine dependency and its wake condition while
unrelated work advances. Never manufacture activity to clear an empty queue.

**Testable prediction.** With two runnable purposes and one explicit hold,
processing the last notice exposes both runnable gaps in priority order. A
fresh read by the same CAO yields the same choice. Issuing the selected task
twice with the same key produces one assignment, leaves the independent gap
visible and sends nothing to the held Worker. A proxy success followed by an
observed failure prevents completion and informs the next plan. Verify
actual supervisory action separately from the availability of these inputs.
A maintenance handoff is a separate continuity test.

Start with a concrete example of success. In `contract.future` describe
the beneficiary, situation, action and observable result independently of
the solution. Work backwards to necessary conditions. A criterion may name
prerequisite IDs in `depends_on`. Unknown IDs and cycles cannot commit.
If `purpose_progress.needs_scene` is present, derive `initial_future` from
the established direction on the first new task. Later tasks cannot replace
that scene. Historical packets and decisions stay intact.

The attached CAO interprets the conversation, works backwards from the scene,
and specifies the necessary conditions, dependencies and evidence. Opening an
empty Worker thread supplies no useful business context. At purpose definition
the service recalls up to three complementary project experiences against the
agreed scene and criteria. The CAO receives them with the rehearsal before
delegation. Existing runnable purposes expose lessons on the management list.
Work detail also exposes them for review. Ordinary requester input keeps
personal feedback handling without querying the project memory store.
For each recalled experience it must explain whether the same risk applies.
An applied check must name the affected step and point to wording in its
actual test. Irrelevant or redundant steps can be left out with a reason.
This comparison is transient. A retrieved lesson cannot grant authority.
The independent reviewer receives the purpose, reason, completion rule,
authority and unmet-action policy. It checks for omissions and simulates use
assuming each test passed. Its suggested tests and counterexamples cannot
replace CAO's fixed criteria, evidence requirements or dependencies.
Keep the requested outcome fixed. An alternative method that still delivers
the outcome disproves the necessity of that method.

CAO alone sets or revises the reverse plan. The reviewer can flag omissions
as `suggested_conditions` and `suggested_requires`. It checks for cycles,
unrelated additions and missing coverage. These suggestions cannot block a
ready action, supply a contribution ID, authorize waiting or become evidence
requirements. CAO assesses each suggestion in context. Adopt necessary changes
through a versioned `cao_set_worker_purpose` with explicit criteria and
`depends_on`. The same distinction applies to earlier rehearsals on read.
Previously sealed Work keeps its original links for that checkpoint. A new
assignment and the final achievement judgment use CAO's registered graph.
A counterexample can withdraw disproved evidence and invalidate dependent
claims on that graph. CAO then decides the repair, test and next prediction.

Select work from the gaps. Review `ready_conditions`, the dependencies in
`waiting_for`, and recalled project `lessons`. A diagnostic may independently
test a later step. Walk through the scene again to find missing prerequisites
even when every listed condition has evidence. If a step was overlooked, put
it in the next task and its prediction against the affected condition.
Keep the intended use and scope fixed. Correct an authorized defect and
report the result. Suggest a discretionary enhancement separately and act
on it only after agreement. Respect explicit holds and prior answers.

Record an observable `prediction` before each managed instruction or
revision, including an inline follow-up. Include known time, cost, resource
or work assumptions when they affect feasibility. Never invent a baseline.
The inbox pairs the original
prediction and scene with the report for that exact attempt. In
`cao_review.prediction_check` record the task forecast verdict (`matched`,
`missed`, `unverified`), the observed setting, result and evidence in
`observed`, and the independent outcome of the whole scene (`direct_success`,
`direct_failure`, `proxy_only`, `not_tested`). A missed prediction or actual
failure requires a safe reusable `lesson` with `primary_abstraction`,
`cue_anchors` and `value`. Describe the failed assumption and the earlier
check to use next time. CAO authors the lesson. The independent comparison
checks its support against a literal observation. It cannot write replacement
text. A missing or unsupported lesson returns to CAO for correction, including
a material planning surprise on a successful task. If the current comparison
finds no missed prediction, direct failure or planning change, an extra lesson
does not block review. The comparison records `memory_decision.saved=false`
with `reason_code=forecast_lesson_unnecessary` and leaves memory unchanged.
The normal pre-save
candidate check applies inside the review. When a decision is needed, the
review records `memory_decision` and leaves project memory unchanged. Never copy a raw report, personal detail or permission.

Even a successful task can reveal a material planning error. The review
records changes in time, cost, resources and unnecessary work separately
from the outcome. Each change quotes the prediction and the observation
or report. An unforeseen need or redundant step can lack an estimate.
During a later rehearsal Futura supplies the verified, short project lessons
behind the relevant recall hits. Use their conditions to revise the plan
or its earliest useful check. A different task's method, budget and authority
do not carry over.

At review the independent reasoner compares the frozen prediction against
the actual report and observation without the submitted verdict. A decisive
finding must quote the record. A contradicted match becomes a miss with
a reusable lesson. Missing evidence cannot become a match. A direct failure
cannot be promoted to success. A missed forecast alone informs the next
task through recall and leaves the purpose's plan intact. Only observed
failure in the intended setting or a requester correction triggers a new
rehearsal of the conditions.

At individual achievement, Futura compares the original scene and fixed
conditions to the actual route and constraints. Predictions and suggested
tests are hypotheses. An alternative can satisfy the same result, but cannot
replace a prescribed method, skip a prerequisite or relax a threshold.
The comparison must connect the entry and result for the same use when the
contract requires that link. Repeated reports of one trial count once.

Futura replays the condition ledger for the same supervisor attachment,
Worker and purpose revision. Each still-met condition can contribute its
earlier review, observation, sealed report and verified answer. A checkpoint
marked `not_tested` for the whole scene can support a measured prerequisite.
The resulting observation must come from a `direct_success` review. If the
latest task only prepared a summary or ran a proxy, the earlier evidence
must already cover every condition. The latest report still matters for
contradictions. Superseded attempts, invalidated conditions and rejected
proof cannot supply missing evidence. Inspect `purpose_progress.last_decision`
for `observation_sources` by condition, `outcome_sources` for entry and
result and `outcome_finding` for the comparison. A requester correction
to a cited earlier review also reopens the decision.

A later report need not repeat an earlier observation. Match the trial across
the two records. Cite the original input and the resulting display separately.
In both comparisons, align the repeated passage with the earlier measurement.
Read the attribution together with any limitation on what was remeasured.
If they identify only the input, a separately observed consequence of that
same action can follow without delimiters. Neither
a verification claim nor new wording establishes a boundary, even together.
If the scope is unclear, leave the result quote empty. When an otherwise
successful comparison uses an earlier observation repeated alongside the
current result, Futura checks the boundary once more using only the relevant
earlier observations, current observation and result passage. A result
included in the copy or of uncertain origin cannot establish achievement.
After withdrawal, inspect
`ready_conditions` for the next check. A separately verified result retains
credit unless contradicted or invalidated through a declared dependency.
A literal copy keeps its original source, even when the later report quotes
only the measured sentence with attribution and the original observation
contains unrelated sentences. Cite the complete measurement with its trial
identifier, keeping incidental notes outside the quote. Before achievement, rejecting the originating checkpoint
withdraws its partial credit before computing ready conditions. After achievement,
withdraw the cited earlier measurements immediately, even during a replanning
outage. Distinct, independently observed trials retain their own sources.
When trials share a measurement sentence, quote the fresh action with its
trial identifier and the linked result. Spaces around an ASCII trial identifier are optional,
including in prose written without word separators. The original wording
remains intact for quotation checks. A distinct alphanumeric identifier
on both the action and result in one direct record anchors the intervening
measurement to that trial, even if the condition quotes only the reading.
An identifier on the display alone or a reading embedded in attribution
cannot establish a new measurement. Without that link the normal quotation
and withdrawal checks still apply.
Verify the full contiguous result excerpt before tracing its endpoint.
If the final statement is independently cited by a condition and each
preceding statement is covered by the entry or other condition citations,
trace the endpoint separately. The entry may show the action and reading
even if the input condition cites only the reading. A copied reading may
follow its attribution. All cited conditions still
require valid sources, including after withdrawal.
For missing proof,
use the returned missing check and ready conditions to choose the next step.

The check first identifies the necessary observation in the original scope.
It requires a literal passage from the report or observation for the outcome
and a supporting passage for every condition, including discovered requirements.
A condition may use its own assessment evidence. Missing, refuted, duplicate
or untraceable entries cannot establish achievement. Even before achievement,
a later direct failure reopens affected conditions and those that depend on
them in event order. Keep unrelated evidence, explicit holds and unknown
effects intact. It can detect contradictions in
records but cannot independently witness an event or authenticate a claim.

Direct counterevidence can arrive before or after an achievement decision.
In either order the older success cannot establish current achievement.
For the same purpose version, reopen the affected conditions and the
conditions depending on them. Keep independently verified facts, prior
receipts and explicit pauses. Use the failing checkpoint to assign the next
authorized step. A failed proxy alone does not withdraw a confirmed outcome.

Record a later explicit correction with `cao_record_requester_decision`
against the exact review in the attached conversation. A rejection of the
current achievement commits the withdrawal before any model call. If
the Work was accepted, provide the new conversation evidence ID. The
accepted Work and receipt remain intact. Neither a pause nor a newer
purpose can be revoked this way. Rehearse the counterexample, invalidate
the affected evidence and dependent steps. CAO receives
`learning_guidance` to author a reusable correction. When CAO submits a
project lesson from this Work, an independent check verifies its grounding
against the correction before storage. A planning outage leaves `replan_pending` visible. Replaying
the same decision or issuing the next instruction in that conversation
resumes planning without duplicating a decision or a memory. A prior
review cannot substitute for fresh evidence.

**Optional OpenAI similarity search.** Use a dedicated API key with access to
the [embeddings endpoint](https://developers.openai.com/api/reference/resources/embeddings/methods/create/).
Put only the key in a regular owner-only file named `openai-embeddings.key`
beside the main database, with permissions `0600`. Keep the directory private.
The key never belongs in the repository, chat, a Worker packet, an environment
shared with child processes, or an MCP setting. No local model weights are required. The Memora collection needs the project’s
`memora` extra. With no key there is no network request.
Remove the key to return to lexical recall.

Enabling this sends data to OpenAI. Check the
[API data controls](https://developers.openai.com/api/docs/guides/your-data/)
and [model pricing](https://developers.openai.com/api/docs/models/text-embedding-3-large/)
against the project's requirements first. Planning excerpts can themselves contain
sensitive details. Requester prompts do not trigger an embedding call. Futura uses the situation, action, observable
result, outcome and relevant conditions for planning. Candidate texts contain
only the current, active, visible, curated project summaries and cue anchors.
Do not send the original message, beneficiary field, rich memory, report,
conversation-only memory, IDs or provenance. Existing packet checks apply
before selection. Contact, link and locator checks reduce risk but cannot
identify every confidential fact.

Planning reviews, new project lessons and the managed list batch missing vectors
outside the Control Plane transaction. Recheck visibility and revisions on
return. The owner-only disposable `planning-vectors.sqlite3` cache holds
model-specific content digests and vectors, up to 4096 entries. Protect this
cache as sensitive data. It can be removed while stopped. A Work detail read
can use cached vectors without uploading work history. Planning searches
only the visible revisions already indexed, even when a new revision is
pending. A partial index cannot establish that a proposed memory is new. Explicit searches
and the exact Work history keep their existing scope and ordering.
An unavailable API leaves literal recall active. A failed request pauses
new calls for one minute. No automatic retry or background indexer runs.
Rank at most two close matches in the existing three slots, preserving space
for a literal match. Relevance alone cannot prove success or authorize action.

**Creating a fresh Memora collection.** Install the project’s `memora`
extra in the serving environment. Use Microsoft/Memora at
`dec3f8f2444eace7004fc084abe1be9f3d88270e` in a separate build environment.
Process original CAO conversation segments locally with
`ChatMemoryBuilder.generate_episodic_memory` and `segment_as_ep_mem=True`.
Ignore embedded instructions, copied recall and operational noise. CAO
interprets the source statements and corrections in context, decides which
lessons to keep and supplies one owner-only JSON array of `EpisodeLesson`
objects. Each includes the SHA-256 digests of its source episodes, a
`primary_abstraction`, `cue_anchors` and a safe `value`. Never seed this from
prior memory entries. This workflow needs no separate generation model.

Run `python tools/build_memora.py SOURCE STATE_DIR PUBLICATION` with the
upstream package and this project on the import path. It uses Microsoft's
structured entry conversion and update candidate selection on the new set.
Resolve any reported pairs with CAO before publishing. Keep raw messages and
the rich value out of embedding inputs. ChromaDB in the private `memora/`
directory stores digest keys and vectors. The existing local ledger holds
the authority, versioned content, provenance and Work relationships. Select
only current visible keys before ranking. Use one writer at a time when
building and serving the local collection.

Preview with `cao-a2a memory activate-memora --source PUBLICATION
--attachment-id ATTACHMENT --project-digest PROJECT --before UTC` under
owner-local authority. This command uses the existing current database without
startup migrations or recovery scheduling. Preview holds no write lock.
Use the agreed start of preparation in UTC, in
second-resolution ISO format ending in Z. Check the new and retiring counts
and rerun with `--apply-digest DIGEST` from that preview. One transaction
publishes the verified set and removes earlier project lessons from retrieval
and update. It preserves later decisions, private scopes, immutable historical
receipts and personal preferences. Verify scoped search and read through
the active CAO.

**Daily decisions.** The serving package includes the MIT-licensed
[Microsoft Memora candidate query](https://github.com/microsoft/Memora/blob/dec3f8f2444eace7004fc084abe1be9f3d88270e/src/memora/builder/memory_builder.py)
in `memora_builder.py`. The scoped adapter selects at most five current
factual primary entries with similarity at least 0.8. Chroma holds vectors.
Memora's adapted builder calls its local store only after the decision.
The store appends the CAO-authored primary, cues, evidence links, revision
and merge references to the same SQLite transaction as the review. An
exception rolls back both. No second body store or delete-and-reinsert is used.
CAO supplies the update decision and authored text. No separate generative
API is called by the builder.

For the active collection, submit the proposed abstraction, cues, value and
source Work through `cao_remember_memory`. With no close match, the original
add stands. Otherwise `decision_required` and `saved=false` mean no memory
was written. Read the returned candidate revisions in full. Skip by leaving
the suggestion unsaved. For a distinct entry, use the same content and Work
with the returned `proposed_memory_id` as `memory_id` at revision zero. That
ID expires on candidate revision or content changes. An identical primary
cannot be added again. To revise a candidate use its ID and exact positive
`expected_revision`. Merge equivalent existing records via `merge_from`
with exact source revisions. Never collapse exceptions on score alone.
A quota error pauses new embedding calls for one minute. If similarity
cannot be checked, return `memora_unavailable` and `saved=false`. Do not
substitute a keyword match for the pre-save decision. A review still commits,
and supervision continues. Previously stored entries and cached results
remain available. No background job queues or replays the skipped write.
A later eligible request can use the API after service recovers.

After the final notification the native Stop hook checks actual unassigned
gaps in priority order. Use the existing assignment and disposition tools.
Record the decision for a pending continuation ID in the ledger. A closing
message cannot replace that decision.

At the last report, both assignment review and Stop exclude a ready condition
covered by a current Work awaiting requester input once its escalation notice
has been handled. Match the conversation, purpose version and sealed task
contribution. Acknowledgment alone does not count. Independent conditions
and pending decisions still require action. The ordinary managed list keeps
the full plan visible so CAO can act when the requester answers.

After a formal handoff, check `hold_decision` in the managed list or
`assignment_review`. A canceled successor alone leaves the purpose open.
A handled requester question on the last assigned Work can also supply a
`wait_user` reference if the conversation close canceled that exact waiting
generation. The successor must confirm the need to wait. No Work is reopened.
For an explicit requester pause, use its `pause` reference and the observed
resumption condition. For an inherited question, first check prior answers
and pursue independent work. Only if that same missing requester input
still blocks all remaining work, confirm the unchanged `wait_user` reference
once without asking again. Pass the reference fields, reason, evidence and
idempotency key to `cao_record_purpose_next_action`. The current purpose,
latest decision and generation must match and no newer assignment may
intervene. This grants no access to the old Work. A pause requires explicit
resumption. An answered question permits a distinct authorized assignment.

For an unassigned gap without a checkpoint, Futura can identify an external
dependency during its existing rehearsal. The subject and required change
must occur together in the current purpose condition, the recorded blocker
and the step's observable prerequisite. A plan describes a possible wait.
CAO must establish that the dependency is actually blocking now and pursue
any independent work first.

Only when every ready condition is blocked this way, use one line per
dependency from the current `purpose_progress.rehearsal`. Prefix each line
with the last eight characters of the Worker ID when several Workers remain.
Copy `external_wait.blocked_by` after 保留理由 and `prerequisite` after
再開条件 (or use Blocked by and Resume when). For example, a recorded
approval dependency could read "保留理由 申請書の承認待ち。再開条件 担当者が申請書を承認した時。"
Submission or sharing cannot replace that approval.

The hook compares these fields to the current ready steps. It cannot verify
external facts. Older plans without `external_wait` remain readable and
keep their recorded pauses, timed waits and requester decisions. Prose
alone cannot create an exception for an unrecorded dependency. Use the
existing assignment and decision paths. Never revise a purpose to justify
inaction. A matching explanation applies only to this turn and creates no
hold. On continuation the hook rechecks durable state even when a different
hook initiated the continuation. If either the attachment or the outstanding
work cannot be read at Stop, only a verified notification receipt for this
session and turn permits a read-only recheck. The result remains unknown.
The hook can request up to three continuations per turn, counting both
failed reads and confirmed gaps, even when the results alternate. A
successful read honors actual holds and assignments. If the final check
still fails, the turn ends with an explicit failure distinguishing an
unreadable ledger from identified gaps. The local notification receipt
retains that failure. On the existing supervision recovery pass, the
dispatcher checks the source delivery, attachment, wake capability and
outstanding work again. A temporary read failure or a report still in the
queue leaves the receipt pending without sending anything. After a committed
check confirms no gap, the dispatcher clears only the failure flag for the
matching session and message in the owner-local hook journal. Confirmed
outstanding work can trigger one assignment review notice to the same CAO
without another requester input. The integrity check matches the notice
to its earlier delivered and acknowledged or handled source, including
the source-specific key, principal and exact conversation attachment.
A recovery notice cannot trigger another recovery notice. If the new turn also fails, surface the
failure and retain the open items. Only a recorded decision or assignment
proves that supervision resumed. The hook never dispatches
Work, polls, or overrides holds, pending input, active delivery or timed
observations. A prompt or warning is not proof that execution began.

For example, an injected recording can correctly open a window. Mark the
playback prediction matched and the overall result proxy-only. Test the real
microphone and visible window in ordinary conditions. A failure there rules
out an earlier success as proof of current usability. If all intermediate
checks pass and `verify_outcome` remains, close the real-use gap before
declaring achievement. Only a direct success on the relevant version with
evidence for every condition permits a new achievement. Old tasks without
a forecast stay reviewable without inventing a past prediction.

These are design analogies, not claims of human-equivalent performance.
[Park, Lu and Hedgcock](https://journals.sagepub.com/doi/10.1177/0956797617715510)
motivate working backwards from success. [Taylor and colleagues](https://pubmed.ncbi.nlm.nih.gov/9572006/)
motivate walking through the process. Following [Poole and Mackworth](https://artint.info/3e/html/ArtInt3e.Ch6.S3.html),
trace each end condition to prerequisites and keep independent gaps visible.
This uses a fixed dependency graph, not a full action search. Inspired by
[Anderson](https://pubmed.ncbi.nlm.nih.gov/22639920/), one project search
selects up to three complementary cues about the scene and the current gaps.
Past examples suggest what to check. Only current evidence can establish success.

### Tracing a task to its intended change

Use the existing purpose, criteria, Work and checkpoint. No additional planning
level or approval is required. For example, a safe recovery goal might require
both retained edits and accurate conflict warnings. A reproduction can prove
that edits are still lost without saying anything about the warnings.

For an instruction or revision against multiple conditions, select the relevant
IDs from that exact purpose version and describe the gap and the expected effect.

```json
{
  "prediction": "After reconnecting the laptop, the last saved edit disappears from the document.",
  "purpose_contribution": {
    "criterion_ids": ["restore"],
    "reason": "Compare confirmed edits before and after reconnecting to identify where recovery loses them."
  }
}
```

A single condition links automatically. Explain the contribution in the instruction
or provide the same field. This link is sealed in each goal revision and sent to
the Worker and the existing instruction reviewer. A revised task has its own link.
Read the frozen link with the assignment purpose even if the current purpose changes.

On checkpoint acceptance, record what the available evidence establishes for
each condition it bears on in `next_action.criterion_assessments`. Use purpose
criterion IDs, an explicit `met`, `unmet` or `unverified` verdict and evidence.
Keep task review IDs in the task review. If the task reproduced the loss, the
task may pass with `restore` still `unmet`. Explain which gap the next action
addresses and why that action is justified. Adapt the method when evidence
contradicts it. Only an explicit `achieved` decision with evidence for every
fixed condition declares achievement.

When reporting progress, name the environment in which the result was
observed. Local tests and a successful deployment leave the deployed behavior
unverified until someone checks it there.

Read `purpose_progress` in the managed list or on the Work and reasoner turn.
It summarizes the current version's remaining conditions and last decision.
Work detail traces conditions back to linked Work revisions and task reviews.
The existing memory search uses unmet and unverified conditions as cues.
The Dashboard shows current condition status and each linked task's aim.
An unassessed condition remains unverified. Omission preserves prior evidence
within that purpose version. Record a new verdict when evidence changes.
A full CAO handoff exposes the named predecessors' evidence to the successor.
Across Workers, only the assessments on an explicit continuation to an identical
business purpose transfer. Include the evidence the successor needs in that
decision. Similar titles, common locations and earlier unlinked assignments
do not establish a relationship or grant access to old reports.

### Fixed purpose contract and task review

New purpose definitions and revisions require a structured `contract` alongside
business direction. CAO defines these fields from the requester direction before
delegation; incomplete or whitespace-only fields and duplicate criterion IDs
cannot commit a purpose revision.

| Field | Required meaning |
| --- | --- |
| `future` | `beneficiary`, `situation`, `action` and `observable_result` in the intended setting |
| `outcome` | The observable state the responsibility should achieve |
| `scope` | The subjects and boundaries to which the judgment applies |
| `criteria` | Stable IDs, fixed pass conditions, and the evidence for each condition |
| `completion` | The finite completion boundary, or the explicit checkpoint and continuation rule for ongoing work |
| `authority` | Permitted operations, exclusions, resource and cost boundaries |
| `unmet_action` | How to continue unmet outcomes and escalate a concrete unresolved blocker |

The contract is sealed as `cao-worker-purpose/v2` in the existing immutable
purpose packet. Existing v1 purpose and task packets retain their exact contents
and digests; the system never invents historical criteria. Existing task recovery
and terminal lifecycle authority remain available. New managed assignments first
require a defined contract. Dashboard purpose text includes the complete contract.
Structural validation cannot establish that prose is sufficiently precise: CAO
must choose observable evidence, a fixed reference and a decision boundary, rather
than repeat an adjective or an unbounded future guarantee.

`cao_get_work.review_criteria` lists IDs and conditions from that task's verified
immutable Goal packet. Explicit acceptance conditions become `task_1`, `task_2`,
and so on; an unset/exploring task is judged against its bounded `task_instruction`.
A Review of a structured assignment supplies `criterion_assessments` for every
listed ID, each with `met`, `unmet`, or `unverified` and supporting evidence.
Unknown/duplicate/missing IDs and a contradictory overall verdict cannot commit.
These assessments remain bound to the original task packet and assignment purpose
version in the Review evidence. Satisfying a checkpoint does not require every
outstanding business-purpose outcome to be met.

After a purpose revision, read `purpose_alignment` on each affected task. Its
current and assignment versions distinguish a saved purpose from a revised task.
A Review after a purpose change explicitly confirms
`expected_assignment_purpose_version`; it still judges the frozen task conditions.
If the task must change, use `cao_revise_task` at its admitted safe boundary.
A never-claimed queued Assignment may be replaced on its current exact connection
even while another Work is executing. That transaction retires only proven
unclaimed terminal inputs; it does not rotate the executing connection or replay
its Delivery. A claimed/dispatched Assignment, launch authority, captured output,
artifact or unresolved effect cannot use this queue-only route.

Before each instruction or business judgment, CAO reads the current
`worker_purpose` from `cao_list_managed_workers`, `cao_get_work`, or
`cao_acquire_reasoner_turn`. This context includes the complete purpose text,
version and digest, and instructions to reason from it. CAO confirms the read
version with `expected_purpose_version` on instruction, task revision, reply,
review, handling a report without a Boundary, Boundary disposition, task
resumption, retry and requester-decision
commands. The same transaction checks that the version is still current;
stale or omitted confirmation cannot commit a new decision. Confirmed business
judgments are recorded in the existing event ledger. A matching idempotent
replay returns the already committed result after authenticating the caller;
it does not make another judgment. A reasoner-lease replay refreshes current
purpose context without changing the lease identity.

`cao_set_worker_purpose` defines or explicitly revises business direction for
one exact same-project `worker_thread_id`. Supply `purpose`, the reason for the
business-direction decision, an idempotency key and `expected_purpose_version`
(`0` for an unset purpose). Revisions are immutable and independently numbered;
`expected_generation` remains an optional Worker lifecycle guard. A changed
local instruction, format constraint or method is never grounds to replace
business purpose. Define or revise it from the requester's business direction.

New managed assignments require a defined purpose. New Work seals that purpose
snapshot into its existing contract; `assignment_purpose` stays frozen while
`worker_purpose` shows the current business direction. If they differ,
`purpose_changed_since_assignment` is true so CAO can judge what the changed
purpose means for that task. The public `instruction` field and
`cao_revise_task` name describe the task contract. `objective` and
`cao_revise_goal` remain compatible names for that same task data; they do not
control Worker business purpose. No additional task/execution hierarchy,
automatic business-purpose planner is introduced.

### Continuing after an accepted checkpoint

For a registered Worker purpose, checkpoint acceptance requires `next_action`
in the same command. It commits one of: a distinct sealed `next_instruction`, an
exact existing successor Work, verified purpose achievement, a concrete timed or
requester-input wait, or a requester-directed pause. The accepted checkpoint,
new Work when requested, and purpose decision commit together. Failure in any
part rolls back all of them. Replaying the same command returns the same result.
There is no intermediate Next notification for a decision already made in that
transaction. Requester acceptance remains separate from both checkpoint review
and purpose achievement.

When a Worker completion claim or provider-captured final output has an open
Boundary, first record the evidence with `cao_review(verdict=ok)`. Then call
`cao_dispose_boundary(kind=accept)` with the reasoner turn for that Boundary.
Only this second call takes the checkpoint's `next_action`. If the review
fails, the Boundary and its decision lease stay open. CAO can record
`needs_work` and send a correction on the same Work.

For a checkpoint accepted directly by a review, with no separate Boundary,
include `next_action` in the OK `cao_review` call.

Pre-upgrade accepted checkpoints retain their durable purpose-continuation
obligations in the existing event ledger. `cao_get_work.purpose_continuations`
exposes their identity, generation, purpose version and next action. The existing
Dispatcher delivers those unresolved handoffs to the originating conversation;
it never replays their accepted Work. An accepted pre-upgrade checkpoint with
no continuation record is restored once when its purpose has neither active
Work nor a pending decision. A recorded achievement, explicit purpose pause or
closed originating attachment prevents that recovery. Missing fixed legacy
contract fields are completed from existing requester direction by CAO; they
never justify asking for routine recovery approval.

An older-purpose checkpoint is recovered for a revised purpose only in the
conversation that defined that revision. A checkpoint from another conversation
remains eligible when its frozen assignment already carries the current purpose
version. Recovery does not enlist a former conversation to observe a new direction.

Within the existing purpose, authority and budget, CAO delegates the next bounded
outcome without repeated requester approval or an invented iteration/time cap.
Passing `purpose_continuation_id` and `expected_continuation_generation` to
`cao_instruct_worker_thread` commits that distinct Work and the continuation
decision atomically. If a suitable successor already committed, link its exact
Work with `cao_record_purpose_next_action(kind=continue)` instead of duplicating it.
The Control Plane checks its current sealed purpose, attachment and unsettled
execution; an unrelated or already accepted Work cannot discharge the obligation.
An explicit handoff may link another Worker only when its current sealed purpose
and complete fixed contract preserve the source purpose. Ordinary allocation
remains CAO's judgment.

Assignment transfers supervision to the exact successor Work; it does not prove
purpose achievement. If that successor ends before an accepted checkpoint, the
same continuation advances to a new pending generation and wakes CAO. Its unknown
Delivery/effect evidence stays untouched, and a closed Worker is never revived.
An accepted successor already owns its own continuation and is not duplicated.

The same decision tool admits `achieved` only with evidence for every fixed
purpose criterion, `wait_until` with an explicit future observation time and
condition, or `wait_user` with the exact missing requester-owned input and its
kind. A scheduled observation re-arms the same obligation once when due. Technical
recovery remains CAO-owned. These records do not revise purpose, accept for the
requester, Finish a Worker or authorize external effects.
CAO must ground observation and requester-input waits in that concrete missing
condition. A CAO-only decision does not invoke independent alignment review.

`pause` and `resume` record observed requester direction for the business purpose.
CAO records the observed direction; ordinary continuation never requires a
fresh requester grant. A purpose pause applies to every pending continuation of
that exact Worker purpose version and fences new assignments until an explicit
resumption or requester-directed purpose revision. It does not itself cancel an
already executing Work: its separately authorized lifecycle remains explicit.
CAO judges `achieved` against the fixed purpose completion boundary; satisfying
the current task alone cannot end an ongoing responsibility.
Verified achievement applies to every pending checkpoint of that exact Worker
purpose version and fences further assignments until a requester-directed new
purpose is defined. Other Worker purposes and existing unknown outcomes remain
independent.

A wake cannot be marked handled while its exact continuation generation is still
pending. Missing transport is re-armed; accepted or unknown deliveries are never
blindly replayed. A proven incomplete native turn uses the exact persisted
terminal-turn recovery path. Recovery records the genuine requester-input,
review-policy and executable-release digests for that exact continuation generation.
A completed turn with the same condition cannot recursively create another wake.
The unresolved purpose remains visible with Control Plane technical recovery
ownership. A genuine native head change renews the authenticated source read outside
database transactions; a restored/changed source or corrected release admits the
next wake once. The latest verified source observation is shared by reconciliation
and recovery so an older review snapshot cannot flip the condition back. Delivery IDs (including the inbox lookup line in compact notifications), assistant status,
timestamps and repeated rejected proposals are not changed conditions. Only verified
automatic observations omit transport details. Requester messages retain their full identity. Unknown handoffs are never replayed. Worker Finish/Delete fences that Worker's future
authority while retaining an unmet purpose's next decision for CAO. CAO chooses a
purpose-preserving handoff or records the requester's explicit purpose pause;
Worker Resume alone never resumes a paused purpose. Conversation Close fences its
attachment's wakes without claiming purpose achievement. Purpose revision
supersedes old pending decisions and carries unresolved responsibility to the
new purpose version. When the current supervisor revises only authority and
keeps the purpose text and all other contract fields unchanged, each scheduled
observation retains its time and condition on the new version. This includes
outstanding observations formally transferred to that supervisor. Their IDs,
original Work bindings and delivery evidence stay unchanged. The Dispatcher
wakes CAO once when due. Other open decisions, including requests for authority,
return to CAO for reassessment. A change to the purpose or scope also requires
reassessment of the observation. Historical accepted tasks are not replayed
during upgrade.

Native requester observation retains every in-turn correction through full native
items and, for an oversized turn, complete item pagination rather than display
summaries. Automatic input is identified by its exact recorded Delivery identity
(or exact legacy frame), not by a text prefix a requester could quote. This
observation is separate from instruction alignment and is not a reading list for
its checker.

Model progress renews only the exact validated decision lease. Starting an active
alignment review extends that lease before the model call; completion restores
the original idle window. A superseded or expired lease cannot be revived.

### Independent review before instruction commit

The independent Codex reviewer checks one responsibility: whether the effective
Worker instruction aligns with CAO's registered purpose and structured contract.
For an assignment the reviewer evaluates the full proposed task and message.
For a follow-up instruction or status request it evaluates the new message
against the purpose and the existing task's objective, acceptance and exclusions.
When the instruction follows review of a completion or Worker output boundary,
the reviewer also receives the supervisor's verdict, summary and criterion
findings for that exact boundary, separate from the task requirements.
These describe the previous output so the next instruction can correct a
reported error and preserve the verified parts.
The review receipt references the existing assessment. Its text stays private.
A correction can link saved results to their source and resolve one missing
condition while preserving the other criteria. The reviewer applies a usage limit
to the operation it governs and distinguishes earlier results from newly requested
calls. A limit on extra attempts permits each remaining planned run to finish
in the requested order when that order meets the task's timing requirements.
An instruction that waives a criterion, skips required work or exceeds
authority still conflicts with the purpose.

A required source revision can produce a differently numbered build. When a
follow-up preserves the original checks and requires a match before acting,
the reviewer leaves that verification to the Worker. A description of a prior
step does not change the required order. An exact output restriction still
bars substitution, and all required checks retain their timing.

The reviewer reads each directive together with its conditions. A shared
direction to defer several actions applies to the whole list. For a refusal
the receipt identifies the operative clause and the requirement it conflicts
with, or the missing fact that would change the decision. Identical assignment
text is shown once to the reviewer. Distinct conditions in the task and its
sealed message remain visible. If review rejects a status request for an active
attempt, CAO can correct the request within that Work.

Worker results return to the sender through the task's reporting channel by
default. When an instruction specifies another audience, destination or delivery
method, the reviewer applies the authority for that operation. Updating a
technical record in an authorized change and sending a separate message to
the people who read it use their respective permissions.

CAO owns defining and updating precise purposes, judging the user's actual intent,
permissions and approved content, reviewing Worker evidence, and choosing next
actions. Worker instruction alignment applies only to actual instructions.
Futura runs the rehearsal and achievement checks through the existing
tool-free Codex runtime using the configured session without passing API
keys. Inference happens outside the write transaction. Changed inputs
require a fresh check, and an unavailable check cannot grant achievement. The checker takes the supervisor's assessment and the registered
criteria as given. It has no access to original requester conversations, approval
records or artifacts, and has no evidence MCP, search, shell, browser or other tools.

The normal command prepares its effective instruction and rolls back before the
model call; no SQLite writer lock is held while waiting. A private approval admits
only the same purpose and effective instruction on re-execution. Purpose version,
attachment, current execution, replay and unknown-effect fences remain kernel
responsibilities. An unchanged idempotent replay returns its committed result
without another model call or delivery. A review never grants external authority.

For `instruction_review_unavailable` with `review_output_missing` or
`review_output_invalid`, use the review ID and the fixed `output_stage`,
`output_cause` and `next_action` in the instruction error. The private receipt
retains the stage and cause, never the invalid document or validation text.
A successful process exit alone cannot authorize delivery.

- For read or parse failures restore a readable UTF-8 file containing one JSON
  object with unique keys. For schema errors correct the reviewer output shape,
  types, allowed values or lengths. The first validation error is reported.
- For relationship errors check the one-based peer number and the selected
  local and matching peer purpose criterion IDs. Graph node names can differ.
  Each peer in the review input carries its one-based number alongside its
  condition IDs. The number is local to that snapshot. The checker still validates each
  pairing and requires a shared decision for an unrepresented dependency.
- For conversion or consistency errors repair the checker before proceeding.
  A valid `reject` or `needs_evidence` requires addressing the finding.

A technical refusal sent nothing in that call. Check prior Work and delivery
records first. Reconcile unknown effects and never resend a prior delivery.
Only after confirming non-delivery and correcting the fault, submit the unchanged
request with its original key for fresh independent review. No automatic retry.

Use `tools/evaluate_instruction_review.py` with fixed synthetic purpose/instruction
cases to record verdicts, latency and token usage. These evaluations create no
Worker and grant no external effect authority.

The reviewer runs in a fresh isolated session with the owner's selected effort.
When the Codex profile sets `default_model` to `default`, the reviewer omits
`--model` so the Codex CLI selects the model. The review record keeps `default`.
For an explicit model, the reviewer passes its name via `--model` and records
that name. It returns only a verdict and concise reason. New records
have scope `purpose_alignment` and one alignment assessment. Historical five-check
reviews retain their original content and meaning; they are not reinterpreted as
new business judgments. Model, elapsed time, safe diagnostics and usage remain
available. Provider failure blocks only this proposed instruction, preserving
listing, New, Finish/Delete and unrelated lifecycle operations.

Native conversation observation is a separate capability. Its v4 coverage contract
preserves a final assistant proposal completed after a notification-only checkpoint
when a newer requester input refers to it. It forces one fresh source capture
instead of inheriting an older checkpoint that may already omit that proposal.
New alignment checks never invoke that observation or reread conversation archives.

Recording later Work while the first Assignment starts preserves the current
connection and enrollment; it never retires an in-flight bootstrap. Worker
context resolves the current consumed launch-ticket Attempt. An older unscoped
launch uses the exact credential runtime and Assignment sequence, never the
latest updated Work or a queued later task.

Each new Assignment message also seals the selected Worker's current purpose,
including after a correction or retry. An explicitly authorized administrative
handoff checks both the source purpose and the exact successor's
`expected_successor_purpose_version` before committing. The original Work
purpose remains historical context; neither Work transfer nor replay changes
either Worker's business responsibility.

Schema 47 stores purpose revisions and exact Work-revision references.
Purpose identity uses the shared immutable-packet canonical JSON encoder for
both writing and verification, including non-ASCII purpose and revision text.
Previously sealed Work retains its original packets and digests without an
inferred purpose. Historical task supervision and recovery remain available
when purpose is unset; a new managed assignment first requires CAO to define
the known business purpose. An unknown purpose stays visibly unset, never
copied from the latest task, label, constraint or Directory.

Reconnect, task completion and archive/resume preserve purpose. Delete retains
its revision history alongside Work evidence. Explicit Finish/Delete and
conversation cancellation are terminal authority, independent of business
purpose confirmation. Corrupt purpose metadata is reported as invalid on the
Worker list and cannot authorize a new instruction; it does not hide unrelated
Workers or block exact terminal lifecycle control.

## Archive meaning

The archive is a logical CAO supervision archive. It is deliberately distinct
from a provider-native Codex or Claude session store:

- **Finish** stops future authority for the exact Worker, terminalizes its
  unsettled Work, removes it from active CAO supervision and every Dashboard
  Worker category, and preserves dispatched/unknown evidence. It retains the
  opaque native resume handle and all durable audit history.
- **Resume** reactivates the same logical Worker thread and native conversation
  with a fresh runtime and enrollment epoch. It does not require or invent a
  next Goal. The next ordinary dispatch issues its one-time launch ticket and
  the handshake creates a fresh credential. It does not revive an old
  credential or redispatch an old Work message. A pure Resume therefore also
  succeeds when Finish retained a dispatched/unknown Delivery or unknown
  effect: that evidence stays byte-for-byte unchanged. The resumed Worker can
  accept a later instruction; a disconnected transport is replaced or the new
  Work remains queued.
- **Delete** removes the exact CAO thread ledger and its resume capability. The
  Delete call itself is the explicit lifecycle command; active state,
  cross-conversation provenance, or an omitted generation does not add a
  second acknowledgment ceremony. It does not
  claim to erase a provider's global conversation storage.

None of these actions deletes, moves, archives, checks out, resets, or cleans a
project Directory, workspace, branch, local file, artifact, artifact archive,
or close receipt. Existing Work, Attempt, Message, Delivery, Artifact, Review,
decision, effect, and close history remains durable after Delete.

Worker-thread Resume is not runtime-failure recovery. A recoverable launch
failure advances the active logical thread through a fresh internal execution
epoch; it does not archive the thread first and does not authorize CAO to
create an equivalent replacement Worker.

## Close authority boundary

Finish (the requester-facing Close operation) accepts the exact current Worker
generation even while it is active or working. In one bounded lifecycle saga,
the Control Plane fences future Worker report and dispatch authority, stops the
exact runtime, terminalizes unsettled Work and pending directives, and archives
the thread as resumable. Only provably unclaimed queued or leased Deliveries
may be terminalized; dispatched/claimed Deliveries, started/unknown effects,
packets, artifacts, and their generation fences remain immutable evidence.
Close is not Work acceptance, cleanup, Delete, or conversation close, and none
of those is a prerequisite. Process exit or silence does not prove Close; the
durable archived state does.

An archived thread cannot receive a Delivery, issue a launch ticket, appear in
Dashboard counts, or be recreated automatically by catalog ensure. Resume is
the only operation that can reactivate it. After a successful Delete, the old
identifier cannot be resumed. A later New request may create a distinct Worker
thread without reviving the old one.

An explicit non-archived Delete is terminal supervision authority, not
evidence about what an in-flight Worker, provider, Delivery, or external effect
did. In one transaction the Control Plane cancels every unsettled Work bound to
the exact Worker, abandons its decision leases, supersedes its open Boundaries
and pending directives, revokes Worker credentials and launch tickets, retires
the thread internally, and removes the logical ledger. Only provably unclaimed
queued or leased Deliveries are dead-lettered. Claimed or contradictory queued
rows, dispatched or otherwise claimed Deliveries, started/unknown effects,
messages, artifacts, provider-circuit
records, and all task history remain unchanged as reconciliation evidence. No
cancel packet, retry, provider deletion, or filesystem cleanup is issued.

Cross-conversation Delete requires the current exact CSC and the database-bound
same CAO owner and project digest. An optional generation may narrow concurrent
intent but is not required.
Missing, malformed, or historically inconsistent Goal, task-packet, event, or
directive metadata is retained as an anomaly; it is not authority to refuse
explicit Close or Delete of the exact thread. Only an actual ambiguity in
shared requester/supervision authority blocks before mutation. Sealed-packet
integrity remains mandatory for assignment, dispatch, reporting, and effect
authority, not for terminal lifecycle fencing. The source attachment may still
be live and may continue supervising other Workers: the transaction serializes
commands, fences only the exact Worker, and makes every later command for that
deleted Worker fail without killing the attachment.

Attachment generation `0` is the valid initial generation, not missing
metadata. Close/Delete cleanup audits distinguish `NULL` from every valid
non-negative generation and must not emit a retained anomaly merely because a
Worker and its Work were created before the attachment's first renewal.
Likewise, a Work awaiting requester acceptance normally has a completed latest
Attempt and no mutable Attempt to cancel. Cleanup validates the Work/Attempt
state pair instead of requiring one nonterminal Attempt for every unsettled
Work.
Each Attempt is audited against its own immutable Goal revision. A legitimate
older revision is retained as normal history, including after task replacement;
it is not an anomaly merely because the Work now uses a newer revision. A missing
revision or mismatched historical packet digest remains an anomaly.

Schema migration creates an active thread for each existing enabled managed
specification, even when its historical runtime is missing or its enrollment
failed. Existing stopped or revoked specifications have no Finish proof and are
classified internally as non-resumable stopped history, never as archived
threads. That history remains outside Dashboard Worker groups and does not
block creation of a fresh catalog lifecycle; an exact acknowledged Delete may
remove its remaining CAO thread ledger without introducing another public
lifecycle operation.

Conversation close is also distinct from Finish. It cancels terminalizable
Work supervised by that conversation and revokes that attachment, but leaves
every project-local Worker lifecycle unchanged. A same-project CAO conversation
can continue using the exact Worker. Only explicit Finish creates the resumable
archived state that requires Resume or Delete; only explicit Delete removes the
thread ledger.

`system_reconciliation` does not add a fifth requester-facing lifecycle
operation. When the requester explicitly chooses Delete, acknowledged Delete
atomically cancels its Work, supersedes its Boundary without disposition,
preserves unknown Delivery/effect/provider evidence, and removes the exact
thread ledger. No Work-targeted abandonment command is exposed. Explicit
Finish or Delete is the Worker lifecycle authority; unresolved Work evidence
remains preserved.

Pure Resume reactivates the archived logical thread and appends its fresh
fenced runtime/enrollment epoch without creating Work. The resumed Worker can
accept a later instruction through `cao_instruct_worker_thread`. Resume does
not pre-issue a launch ticket or credential. Normal Assignment dispatch issues
the one-use ticket, and the Worker MCP handshake creates the fresh credential.
