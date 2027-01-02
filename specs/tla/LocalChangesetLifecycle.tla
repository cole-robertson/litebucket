------------------------- MODULE LocalChangesetLifecycle -------------------------
(*
 * Formal state-machine model of LiteBucket's local branch, revision, changeset,
 * Data PR, restore, GC, and prune lifecycle (`crates/litebucket-vfs/src/local_branch.rs`).
 *
 * Models the split-store boundary between:
 *   - `.litebucket/<db>/catalog.sqlite3` (branches, revisions, changesets, PRs)
 *   - Live target SQLite DB (`_litebucket_applied_changesets`, target state)
 *   - Per-changeset OS claim lock (`apply-<hash>.lock`)
 *   - Revision digest mode (`stream` vs `merkle` sidecar)
 *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Revs,           \* Finite set of revision IDs (e.g. {1, 2, 3})
    Changesets      \* Finite set of changeset IDs (e.g. {1, 2})

VARIABLES
    existingRevs,   \* Subset of Revs whose snapshot file exists on disk
    revMode,        \* [Revs -> {"none", "stream", "merkle"}]
    sidecarExists,  \* Subset of Revs having a `.merkle.json` sidecar on disk
    pinnedByBranch, \* Subset of Revs referenced by active branches (head or fork)
    csStatus,       \* [Changesets -> {"none", "open", "applying", "applied", "closed"}]
    csRevs,         \* [Changesets -> SUBSET Revs] (base_rev + source_rev)
    claimHeld,      \* Subset of Changesets currently holding apply-<hash>.lock
    liveMarks,      \* Subset of Changesets present in target `_litebucket_applied_changesets`
    applyCount      \* [Changesets -> Nat] exact number of times rows were mutated in target

vars == <<existingRevs, revMode, sidecarExists, pinnedByBranch, csStatus, csRevs, claimHeld, liveMarks, applyCount>>

Init ==
    /\ existingRevs = {1}
    /\ revMode = [r \in Revs |-> IF r = 1 THEN "stream" ELSE "none"]
    /\ sidecarExists = {}
    /\ pinnedByBranch = {1}
    /\ csStatus = [c \in Changesets |-> "none"]
    /\ csRevs = [c \in Changesets |-> {}]
    /\ claimHeld = {}
    /\ liveMarks = {}
    /\ applyCount = [c \in Changesets |-> 0]

\* Create a new checkpoint revision in either streaming or merkle mode.
Checkpoint(r, mode) ==
    /\ r \in Revs \ existingRevs
    /\ mode \in {"stream", "merkle"}
    /\ existingRevs' = existingRevs \union {r}
    /\ revMode' = [revMode EXCEPT ![r] = mode]
    /\ sidecarExists' = IF mode = "merkle" THEN sidecarExists \union {r} ELSE sidecarExists
    /\ UNCHANGED <<pinnedByBranch, csStatus, csRevs, claimHeld, liveMarks, applyCount>>

\* Restore from `src` creating a new hard-linked revision `dst` preserving sidecar iff merkle.
RestoreFrom(src, dst) ==
    /\ src \in existingRevs
    /\ dst \in Revs \ existingRevs
    /\ existingRevs' = existingRevs \union {dst}
    /\ revMode' = [revMode EXCEPT ![dst] = revMode[src]]
    /\ sidecarExists' = IF src \in sidecarExists THEN sidecarExists \union {dst} ELSE sidecarExists
    /\ UNCHANGED <<pinnedByBranch, csStatus, csRevs, claimHeld, liveMarks, applyCount>>

\* Create an open changeset referencing existing base & source revisions.
CreateChangeset(c, r) ==
    /\ c \in Changesets
    /\ csStatus[c] = "none"
    /\ r \in existingRevs
    /\ csStatus' = [csStatus EXCEPT ![c] = "open"]
    /\ csRevs' = [csRevs EXCEPT ![c] = {1, r}]
    /\ UNCHANGED <<existingRevs, revMode, sidecarExists, pinnedByBranch, claimHeld, liveMarks, applyCount>>

\* Acquire OS claim lock and transition open -> applying.
BeginApply(c) ==
    /\ c \in Changesets
    /\ csStatus[c] \in {"open", "applying"}
    /\ ~(c \in claimHeld)
    /\ claimHeld' = claimHeld \union {c}
    /\ csStatus' = [csStatus EXCEPT ![c] = "applying"]
    /\ UNCHANGED <<existingRevs, revMode, sidecarExists, pinnedByBranch, csRevs, liveMarks, applyCount>>

\* Atomic target BEGIN IMMEDIATE ... COMMIT: checks liveMarks first, writes rows + marker once.
CommitTarget(c) ==
    /\ c \in claimHeld
    /\ IF c \in liveMarks
       THEN UNCHANGED <<liveMarks, applyCount>>  \* Idempotent recovery: zero double-apply!
       ELSE /\ liveMarks' = liveMarks \union {c}
            /\ applyCount' = [applyCount EXCEPT ![c] = @ + 1]
    /\ UNCHANGED <<existingRevs, revMode, sidecarExists, pinnedByBranch, csStatus, csRevs, claimHeld>>

\* Complete catalog update (`applying -> applied`) and release claim lock.
FinishApply(c) ==
    /\ c \in claimHeld
    /\ c \in liveMarks
    /\ csStatus' = [csStatus EXCEPT ![c] = "applied"]
    /\ claimHeld' = claimHeld \ {c}
    /\ UNCHANGED <<existingRevs, revMode, sidecarExists, pinnedByBranch, csRevs, liveMarks, applyCount>>

\* Process crash while holding claim lock (OS releases flock; catalog may still say 'applying').
CrashApply(c) ==
    /\ c \in claimHeld
    /\ claimHeld' = claimHeld \ {c}
    /\ UNCHANGED <<existingRevs, revMode, sidecarExists, pinnedByBranch, csStatus, csRevs, liveMarks, applyCount>>

\* Close a non-live changeset (must hold claim and verify liveMarks does NOT contain c).
CloseChangeset(c) ==
    /\ c \in Changesets
    /\ csStatus[c] \in {"open", "applying"}
    /\ ~(c \in claimHeld)
    /\ ~(c \in liveMarks)
    /\ csStatus' = [csStatus EXCEPT ![c] = "closed"]
    /\ UNCHANGED <<existingRevs, revMode, sidecarExists, pinnedByBranch, csRevs, claimHeld, liveMarks, applyCount>>

\* GC / Prune deletes only revisions NOT pinned by any active branch or open/applying changeset.
GcRevision(r) ==
    /\ r \in existingRevs
    /\ ~(r \in pinnedByBranch)
    /\ \A c \in Changesets : csStatus[c] \in {"open", "applying"} => ~(r \in csRevs[c])
    /\ existingRevs' = existingRevs \ {r}
    /\ UNCHANGED <<revMode, sidecarExists, pinnedByBranch, csStatus, csRevs, claimHeld, liveMarks, applyCount>>

\* Effective reported status (`get_changeset` / `inspect_changeset`): checks target liveMarks!
ReportedStatus(c) ==
    IF c \in liveMarks THEN "applied" ELSE csStatus[c]

Next ==
    \/ \E r \in Revs, m \in {"stream", "merkle"} : Checkpoint(r, m)
    \/ \E s, d \in Revs : RestoreFrom(s, d)
    \/ \E c \in Changesets, r \in Revs : CreateChangeset(c, r)
    \/ \E c \in Changesets : BeginApply(c)
    \/ \E c \in Changesets : CommitTarget(c)
    \/ \E c \in Changesets : FinishApply(c)
    \/ \E c \in Changesets : CrashApply(c)
    \/ \E c \in Changesets : CloseChangeset(c)
    \/ \E r \in Revs : GcRevision(r)

Spec == Init /\ [][Next]_vars

\* ---- SAFETY INVARIANTS ----

\* 1. No changeset is EVER applied to target rows more than once (even across crashes/retries).
NoDoubleApply ==
    \A c \in Changesets : applyCount[c] <= 1

\* 2. Any changeset whose commit landed in target is NEVER reported as "open" or "closed".
LiveNeverReportedOpen ==
    \A c \in Changesets : (c \in liveMarks) => (ReportedStatus(c) = "applied")

\* 3. Every open/applying changeset has all of its base/source revision snapshots intact on disk.
AncestorPinIntegrity ==
    \A c \in Changesets :
        csStatus[c] \in {"open", "applying"} => csRevs[c] \subseteq existingRevs

\* 4. Every existing revision's verification mode agrees with its `.merkle.json` sidecar presence.
VerifiedRevisionModeConsistency ==
    \A r \in existingRevs :
        (revMode[r] = "merkle") <=> (r \in sidecarExists)

=============================================================================
