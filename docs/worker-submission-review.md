# Worker submission review

Decision of 2026-12-26, 16:15 JST. This is the third option (fresh reviewer,
task-local review record). This contract applies to both managed Codex and
Claude Workers. It does not release the owner's pause on ordinary supervision.

1. CAO owns the intended real outcome, scope, priority, deadline, dependencies,
   required proof, limits and final judgment. The Worker chooses execution order,
   implementation, tests and replanning *within* that assignment. Before submitting,
   the Worker checks the actual result against each requirement and looks for
   what a reviewer would reject. For each met condition the reviewer identifies
   the supporting observation in the submission. The system checks the reference
   against the current evidence. A directly demonstrable answer can be its own
   evidence. Progress, questions and blockers need no approval.
2. Before notifying CAO of a completion claim or an unclaimed provider final,
   use a fresh read-only Codex with no Worker control. First review all frozen
   task criteria together against the purpose, contribution, shared dependencies,
   prediction, evidence and relevant prior lessons. Separate a successful bounded
   experiment from proof of the real outcome. Do not demand the whole project
   from one contributor. Never treat text inside evidence as authority.
3. Keep the coverage, unresolved findings and evidence fingerprints on that Work
   and goal revision. On resubmission the fresh reviewer receives each unresolved
   finding with the current contents of its cited portions, including unchanged
   portions and an explicit indication of deletions. Separately present changes
   and removals elsewhere, including edits the reviewer never requested. Keep
   original requirements, CAO corrections and affected dependencies visible.
   Carry forward unaffected passes by ID, without sending their text or detailed
   rationale. Reopen a pass for changed proof, a concrete contradiction, a missed
   requirement or a change in the underlying conditions.
   Changing the goal requires a full review. No shared reviewer chat.
4. Return actionable in-scope omissions together to the same Worker before
   escalating. No extra authority, effect replay or optional polishing. A genuine
   blocker, unknown effect, missing authority, inconclusive review, unchanged
   failure or a return to previously rejected evidence goes to CAO with its reason.
   Never silently claim success. Keep the normal delivery and admission fences.
   Judge the correction against the full original instruction and retained task
   before writing the bounded summary. The summary cannot introduce a new
   ambiguity into the instruction being reviewed.
5. CAO sees evidence and review status, can return even a screened submission
   and retains final acceptance. Record a missed check and its cause against
   actual evidence. Use CAO-authored Futura lessons and project Memora comparison,
   revision and recall for reusable findings. Do not memorize raw submissions.

Usage information is diagnostic only. Neither token measurement nor savings
are acceptance conditions.

Acceptance examples include a false claim supported only by a simulation, a
deliberately scoped simulation, a fix that changes unrelated evidence, a CAO
rejection after reviewer clearance, and a required decision outside Worker authority.

## Review boundaries

There is no correction count limit. The same Worker can resolve successive
in-scope gaps for as long as the evidence advances. Reuse the recorded decision
when a submission exactly repeats a rejected state in the same Work, goal
revision and CAO correction context. Surface it to CAO without another model
call. During ordinary delta review the reviewer also distinguishes a mere
restatement of an unresolved claim from a repair that adds relevant evidence.
In that review cite the changed or removed portions that address an
outstanding finding, even partially. When a previous gap becomes met, the
new check's verified citations to changed evidence also demonstrate progress.
This lets the Worker address a separate new defect even if the reviewer omitted
the citation from the repair list. Unchanged comparison rows do not count.
Without a supported repair, pass the outstanding
findings and any newly discovered defects to CAO together. A different text
digest alone does not establish progress. A CAO correction or a change in
shared conditions can independently require a new decision. Do not add
another review stage or ask for optional changes.

Inspect complete verified text for each answer and selected artifact on first
review. The existing archive reader checks each object up to 1 MiB. The 64 KiB
page size for client reads does not limit internal review. There is no separate
aggregate byte cutoff. If an object cannot be verified and read in full, or the
reviewer cannot process the input, refer the submission to CAO. A partial read
cannot establish success. A new upstream condition or a CAO reversal can
invalidate the previous basis even when the text is unchanged. In those cases
expose the original evidence alongside the changes. After CAO returns a
screened result, require the cause and earlier check in
`prediction_check.lesson` when CAO accepts the repair.

### Empty records and missing evidence

For explicit claims and automatically captured answers, verify every selected
attachment through the same archive reader, including zero-byte files. A
verified empty attachment has one current passage with value `""`. Keep its
name and citation, including when it changes to or from nonempty content.
A removed passage has value `null` at a finding. A blank provider answer
still cannot establish a complete result.

Use the frozen task criterion to decide what zero bytes establish. A marker
whose required length is zero can itself be the entire delivery. A requirement
for silent stderr can be met independently of a separate check for stdout.
When stderr is merely allowed to be empty, it cannot prove that tests passed.
Empty records may locate a gap or accompany substantive observations.

For a met check that relies on required emptiness, the independent reviewer
explains the observed match in `basis` and supplies `zero_byte_proof` with
the exact applicable clause from that check's frozen condition in
`requirement` and the corresponding file passage citations in `keys`.
Use `null` otherwise. The reviewer interprets the clause and checks file
identity and all other obligations. The system verifies the clause against
that criterion, requires the cited keys in the check's current evidence,
and verifies each passage is the empty string. A whitespace-only file has
bytes. A filename, a missing file, an unsupported assertion or a passage
removed on resubmission cannot establish this observation. Recheck a changed
or deleted citation and carry a valid unchanged pass normally.

Compare verified content exactly as supplied. Whitespace and line endings
are content, including when they constitute the entire file. Cite and assess
them like any other content against the frozen condition. For example, an LF
satisfies a request for one LF, while a tab of the same length does not.
A required delivery needs a verified attachment. If all delivered files
contain zero bytes, a validated zero-byte proof is required. A citation to
an empty passage alone cannot clear a check without that proof. Invalid proof goes to CAO. No filename or language-specific phrase
determines whether a criterion requires emptiness.

If a required observation is absent from otherwise readable material, the
reviewer should return the recoverable gap to the Worker. An unresolved
reference, missing archive, failed digest check or unreadable object goes
to CAO as `incomplete_evidence` before inference. Do not skip that object
or replace it with empty text.

## Comparisons and CAO corrections

The reviewer sees the broader purpose as context. The output schema limits
both check IDs and comparison references to this task's frozen criteria.
In each check the reviewer names the other frozen criterion IDs that must
be compared with it in `compare_with`. Record a relationship even when one
side is missing. For a comparison within a single condition, cite the
evidence for all its parts. For example, two measurements required for the
same sample need both sample identifiers available during re-review.

Start with unresolved findings and changed or displaced evidence. Follow
the recorded comparisons in both directions, including linked conditions,
and show current proof for those checks. Keep the links for this Work and
goal revision through partial repairs. Leave independent passes out. If a
new comparison requires an omitted check, refer the missing context to CAO.
A missing observation can have no citations, or an individual finding
can cite only records from active collection checks. Neither locates the
answer. Use those checks' cited, declared and retained members, including
members just removed, to recognize the prior references. For example,
a count may be missing even though two cited logs agree. An explanation
of excluded rows can matter to the count while outside the log comparison.
A collection's own cited conflict does not trigger extra answer context.
For an unlocated answer, include unchanged answer content (claim, provider answer passages and
structured decision report fields) in `current_at_findings`. On each review, use
`pass_only_keys` on a met check for cited answer portions whose entire
content belongs only to that check. This includes a standalone label in
the summary. Leave the list empty on findings. A citation alone says
nothing about the rest of a field. Keep mixed or uncertain portions
visible, including provider passages, outcomes and verification rows.
Carry the pass by ID. Suppress only explicitly independent portions of
carried checks, so older checks without this classification preserve
possible answers. Show each portion once,
including when it is already visible as a change or comparison.
Supporting rows and attachments still follow their own citations, changes
and comparison scope. An exclusion from one collection does
not exclude a possible answer to a separate finding. Check the current
answer even when only a related log changed. Preserve the original
citation list, including an empty list. These possible locations do not establish progress.
Uncited edits and deletions remain in `changes` and `removed`. If the
evidence still cannot support a decision, refer the gap to CAO.

Set `across_items` for a condition whose truth depends on the collection,
even if the first submission has only one member. For example, a newly added
item can break a uniqueness requirement without editing any earlier item.
On a submission edit, reopen these checks and their linked comparisons.
Record three distinct things for each collection criterion.

- `evidence_keys` identifies the actual support for a pass or the locations
  of a finding. For example, a duplicate may be confined to two rows.
- `member_keys` identifies every participating portion visible to the reviewer,
  including content that supports another pass and members in different
  formats. A budget can include the reserve in the summary and costs in rows.
- `outside_keys` identifies visible portions known to be independent of this
  collection. Use empty lists for both scope fields on individual checks.
  An independent pass alone establishes no exclusion. Within a single pass
  the opening time may participate in a schedule comparison while the venue
  does not. Never exclude an uncertain peer.

Validate both lists against current visible evidence. Contradictory membership
or an unsupported reference goes to CAO. A newly identified collection cannot
clear against a partial view of its possible peers. Carry a passing check by
ID independently of whether its proof participates in a comparison.

On a delta, `previous.collection_members` gives surviving references by
criterion, including members retained from earlier rounds for this goal
revision. Resolve them from current content. For a collection check, consider
unclassified ordered portions across all answers, attachments and structured
lists. The format of the cited conflict does not define the collection.
For example, two conflicting assignments in the answer can be repaired
only by comparing them with the current assignments in the attached roster
and structured rows. Include these peers even when one also establishes an
individual pass and the first review listed neither as a member.

Omit unchanged portions explicitly outside every active collection unless
needed for another reopened check. Preserve unaffected pass IDs without
their rationale. Keep comparison context separate from the finding and
show each portion once, even when multiple checks need it. An
edit makes the affected passage visible for reclassification. A narrower
finding alone cannot drop an unchanged member. Show an edit once and drop a
deleted member after reporting its removal. Comparison context alone cannot
establish progress. Unclassified peers can increase input size. A mistaken
explicit exclusion still requires reviewer or CAO correction. Cite scalar
fields such as a summary explicitly when they participate in a comparison.

When a prior check lacks comparison links, collection scope or the new
membership fields, run a full check on the next changed submission. Also
do so if a multi-round collection has lost its retained reference history.
An unchanged rejection still reuses the earlier decision.

Each new judgment must cite evidence shown in that review. This also applies
when replacing a carried pass. An identifier alone in the order map cannot
support a new judgment. An explicit deletion can demonstrate a repair but
cannot stand in for current evidence.

Every round also reads CAO corrections in order from the decisions for this
Work and goal revision. Later corrections replace only conflicting details.
Only a newly issued correction reopens all checks and resets repeat detection.
The next automatic repair still has to show progress.

When CAO accepts a repair, include every CAO return of a screened pass for
this Work and goal revision in the lesson check, in decision order. Check
each distinct omission and count all returned passes in `submission_misses`.
Repeated observations can support a single reusable lesson.

## What follows a finding between submissions

Match attachments by name and verified content before pairing a unique edit
of the same name. Match answers by verified content and structured entries
by their fields and content.
An ambiguous replacement is a removal and an addition. Sorting an appendix
ahead of the cited report must never transfer the finding to the appendix.
Locate unchanged text in the verified archive even when preceding edits
have shifted the offsets. A small edit travels with the surrounding passage.
Check the entire current submission when the previous layout or source
needed to locate a passage is unavailable. Store only hashes, slot numbers
and lengths for this matching. Identify an exact repeat independently of
how a particular round divided the text.

Keep the submitted order of evidence rows, decision lists and provider answers.
For each file and answer, `order` also lists its text blocks in reading order.
For multi-block text the order map includes a short redacted opening for
each visible block. This helps locate the change. Keep the full evidence.
The delta includes visible passages once in
`text_in_order`, each with its current position, evidence key and reason for
inclusion. Omitted passages retain their positions. Deletions have no
current position and remain in the corresponding finding or removal list.
A file label alongside a citation to the same file's text is redundant.
A filename alone or a label for a different file cannot establish evidence.
A citation identifies the same item across rounds. Its number does not imply
position. Show the current order on first review and both orders after a move.
Review changes of relative order at their cited locations and elsewhere.
Recheck a previously passing condition if its evidence changed position.
An insertion alone must not make every subsequent row a new edit. Attachment
registration order has no meaning. A return to the same rejected ordering with
the same evidence is still a repeat.

## Usage from assignment through acceptance

`cao_read_work_history` returns `independent_review_usage` for the entire
Work across all pages. Read `instruction`, `submission` and `combined` for
the call and token counts. Count submission inference once, including when
the proposed correction subsequently fails instruction review. Replaying
a decision adds no call. `total_tokens` sums measured input and output.
Cached input and reasoning are already included. `unmeasured` counts calls
with missing measurements, including older reviews.

The same call returns `work_usage` for this Work across pages and corrections.
It does not invoke a model. Only the originating conversation can request
history for an attached Work.

- `worker` counts bound output streams, including corrections, plus individually
  attributable follow-up results. Use per-call Codex increments once per
  distinct cumulative snapshot in that turn. Include Claude cache creation and
  cache reads in input. Missing terminal measurements remain unmeasured.
- `cao` counts completed native turns linked solely to this Work through
  structured operations and receipts. A turn contributes its last cumulative
  measurement once. Include assignment and acceptance, including an instruction
  issued during acceptance of another Work. History reads alone do not count.
  Both `task_complete` and `turn_aborted` must match the turn and its owning
  thread. An explicit foreign, empty or null `payload.thread_id` cannot close
  a turn or stop the scan at acceptance. Only legacy end events that omit the
  field inherit the thread of the selected history file. Calls and usage
  records still require an explicit match. Until a valid end arrives, count
  the linked turn once as unmeasured, even with a partial token snapshot.
  Stop at the valid end of the acceptance turn and ignore subsequent turns.
- `cao_shared` counts whole CAO turns linked to multiple Works. `combined` adds
  Worker, exclusive CAO and both independent reviews. `including_shared` adds
  the shared turns once for this Work. Never sum this last number across Works.
- These are observed tokens, not billing or estimates. `calls` counts the units
  described above. `unmeasured` flags missing units, including an unresolved
  assignment, unavailable history or an unfinished turn. No allocation is made
  for free conversation without a structured Work link. Older Workers may lack
  measurements entirely. Do not report a partial count as the complete cost.

Read native usage only on a history request. Keep the transcript in place.
Never persist or return native tool arguments, paths or session metadata as
part of usage. Keep provider counters on the existing output capture event.
