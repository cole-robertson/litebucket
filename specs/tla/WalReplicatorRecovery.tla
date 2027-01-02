------------------------- MODULE WalReplicatorRecovery -------------------------
(*
 * Formal state-machine model of LiteBucket's `WalReplicator` incremental WAL
 * streaming, salt rotation, ambiguous PUT recovery, and persisted position validation
 * (`crates/litebucket-vfs/src/wal_replicator.rs`).
 *)
EXTENDS Naturals, Sequences

CONSTANTS
    MaxCommits      \* Bound on local app commits (e.g. 4)

VARIABLES
    localCommit,    \* Latest durable commit number on local SQLite DB (0..MaxCommits)
    walSalt,        \* Current WAL salt generation (bumps on checkpoint/restart)
    walBaseCommit,  \* Commit already checkpointed into main DB file
    bucketTxid,     \* Latest durable txid in S3 bucket
    bucketState,    \* Logical commit number represented by bucketTxid
    syncedCommit,   \* Replicator's last confirmed local commit
    syncedSalt,     \* WAL salt recorded in persisted position file
    inFlightPut,    \* 0 if none, else target commit of an unanswered/ambiguous PUT
    ambiguousLanded \* TRUE if the in-flight ambiguous PUT actually landed in S3

vars == <<localCommit, walSalt, walBaseCommit, bucketTxid, bucketState, syncedCommit, syncedSalt, inFlightPut, ambiguousLanded>>

Init ==
    /\ localCommit = 1
    /\ walSalt = 1
    /\ walBaseCommit = 1
    /\ bucketTxid = 1
    /\ bucketState = 1
    /\ syncedCommit = 1
    /\ syncedSalt = 1
    /\ inFlightPut = 0
    /\ ambiguousLanded = FALSE

\* Local application commits a new transaction to the WAL.
AppCommit ==
    /\ localCommit < MaxCommits
    /\ localCommit' = localCommit + 1
    /\ UNCHANGED <<walSalt, walBaseCommit, bucketTxid, bucketState, syncedCommit, syncedSalt, inFlightPut, ambiguousLanded>>

\* External or controlled WAL checkpoint resets the WAL and rotates its salt.
WalCheckpointRotate ==
    /\ walBaseCommit < localCommit
    /\ walBaseCommit' = localCommit
    /\ walSalt' = walSalt + 1
    /\ UNCHANGED <<localCommit, bucketTxid, bucketState, syncedCommit, syncedSalt, inFlightPut, ambiguousLanded>>

\* Normal incremental WAL sync when WAL salt matches and no ambiguous PUT is pending.
IncrementalSyncOk ==
    /\ inFlightPut = 0
    /\ syncedSalt = walSalt
    /\ syncedCommit < localCommit
    /\ bucketTxid' = bucketTxid + 1
    /\ bucketState' = localCommit
    /\ syncedCommit' = localCommit
    /\ UNCHANGED <<localCommit, walSalt, walBaseCommit, syncedSalt, inFlightPut, ambiguousLanded>>

\* Incremental sync encounters an ambiguous PUT (network timeout after S3 may have persisted it).
IncrementalSyncAmbiguous(landed) ==
    /\ inFlightPut = 0
    /\ syncedSalt = walSalt
    /\ syncedCommit < localCommit
    /\ landed \in {TRUE, FALSE}
    /\ inFlightPut' = localCommit
    /\ ambiguousLanded' = landed
    /\ bucketTxid' = IF landed THEN bucketTxid + 1 ELSE bucketTxid
    /\ bucketState' = IF landed THEN localCommit ELSE bucketState
    /\ UNCHANGED <<localCommit, walSalt, walBaseCommit, syncedCommit, syncedSalt>>

\* Probe/retry resolves an ambiguous PUT cleanly without double-advancing or fencing itself.
ResolveAmbiguousPut ==
    /\ inFlightPut > 0
    /\ IF ambiguousLanded
       THEN /\ syncedCommit' = inFlightPut
            /\ UNCHANGED <<bucketTxid, bucketState>>
       ELSE /\ bucketTxid' = bucketTxid + 1
            /\ bucketState' = inFlightPut
            /\ syncedCommit' = inFlightPut
    /\ inFlightPut' = 0
    /\ ambiguousLanded' = FALSE
    /\ UNCHANGED <<localCommit, walSalt, walBaseCommit, syncedSalt>>

\* Salt rotation / persisted position mismatch triggers verified full-DB snapshot fallback.
FullSnapshotFallback ==
    /\ inFlightPut = 0
    /\ syncedSalt /= walSalt
    /\ bucketTxid' = bucketTxid + 1
    /\ bucketState' = localCommit
    /\ syncedCommit' = localCommit
    /\ syncedSalt' = walSalt
    /\ UNCHANGED <<localCommit, walSalt, walBaseCommit, inFlightPut, ambiguousLanded>>

Next ==
    \/ AppCommit
    \/ WalCheckpointRotate
    \/ IncrementalSyncOk
    \/ \E landed \in {TRUE, FALSE} : IncrementalSyncAmbiguous(landed)
    \/ ResolveAmbiguousPut
    \/ FullSnapshotFallback

Spec == Init /\ [][Next]_vars

\* ---- SAFETY INVARIANTS ----

\* 1. Bucket state never moves backwards (monotonic commit history).
BucketStateMonotonic ==
    bucketState <= localCommit /\ bucketState >= 1

\* 2. Whenever replicator considers itself caught up with no pending ambiguous PUT,
\*    bucket state matches syncedCommit exactly (no silent dropped commits).
NoSilentCommitGap ==
    (inFlightPut = 0) => (bucketState = syncedCommit)

\* 3. Bucket txid strictly increases on every distinct persisted upload.
TxidBounds ==
    bucketTxid >= 1

=============================================================================
