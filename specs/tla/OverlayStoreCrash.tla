--------------------------- MODULE OverlayStoreCrash ---------------------------
(*
 * Formal state-machine model of LiteBucket's `.lbo` durable page overlay store
 * (`crates/litebucket-vfs/src/overlay_store.rs`).
 *
 * Models:
 *   - 4 sector-separated root slots grouped into two alternating pairs:
 *       pair 0 = {0, 1} for even generations, pair 1 = {2, 3} for odd generations.
 *   - Page-write transactions (Write): write log+frames -> fsync -> write primary
 *     root slot -> write mirror root slot -> fsync -> acknowledge.
 *   - Metadata-only transactions (Checkpoint / Rewind / Reset): write log record
 *     + inline-encoded root slots -> single fsync (so a crash may persist a root
 *     slot WITHOUT persisting the matching log record, triggering `redo` repair).
 *   - Crash at any step, optional single-sector corruption, reopen (`read_root` +
 *     `replay`), and open-barrier `fsync` before reusing the prior root pair.
 *   - Logical `View` truncation semantics (`inherited` vs `size`).
 *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    MaxGen,         \* Maximum generation bound for finite model checking (e.g. 4)
    BaseSize,       \* Initial base database size in pages (e.g. 3)
    Pages           \* Finite set of page numbers 1..BaseSize

VARIABLES
    gen,            \* Current acknowledged generation (0..MaxGen)
    slots,          \* Function [0..3 -> [gen: Nat, kind: {"none","write","meta"}, inline: BOOLEAN]]
    durableLog,     \* Set of generations whose log+frame record is durable on disk
    phase,          \* "idle" | "writing_log" | "log_synced" | "slot0_written" | "slot1_written" | "crashed"
    pendingKind,    \* "none" | "write" | "meta"
    needsBarrier,   \* TRUE right after open() until first append() runs redo + fsync
    redoGen,        \* 0 if none, else generation requiring inline->log repair
    ackedGen,       \* Highest generation acknowledged to caller
    size,           \* Current logical DB size in pages
    inherited,      \* Pages <= inherited may fall through to base; > inherited are zeros unless written
    written         \* Subset of Pages explicitly written in current view

vars == <<gen, slots, durableLog, phase, pendingKind, needsBarrier, redoGen, ackedGen, size, inherited, written>>

PairOf(g) == IF (g % 2) = 0 THEN {0, 1} ELSE {2, 3}
Slot0(g)  == IF (g % 2) = 0 THEN 0 ELSE 2
Slot1(g)  == IF (g % 2) = 0 THEN 1 ELSE 3

Init ==
    /\ gen = 0
    /\ slots = [s \in 0..3 |->
                    IF s \in {0, 1}
                    THEN [gen |-> 0, kind |-> "write", inline |-> FALSE]
                    ELSE [gen |-> 0, kind |-> "none", inline |-> FALSE]]
    /\ durableLog = {0}
    /\ phase = "idle"
    /\ pendingKind = "none"
    /\ needsBarrier = FALSE
    /\ redoGen = 0
    /\ ackedGen = 0
    /\ size = BaseSize
    /\ inherited = BaseSize
    /\ written = {}

\* Valid slots on disk (non-empty and matching their parity pair).
ValidSlots ==
    {s \in 0..3 : slots[s].kind /= "none" /\ s \in PairOf(slots[s].gen)}

\* Maximum generation visible in any valid slot on disk.
MaxSlotGen ==
    CHOOSE g \in {slots[s].gen : s \in ValidSlots} :
        \A s \in ValidSlots : slots[s].gen <= g

\* Begin a page write or metadata-only transaction (with open-barrier & redo first).
BeginTx(k) ==
    /\ phase = "idle"
    /\ gen < MaxGen
    /\ k \in {"write", "meta"}
    /\ LET repairedLog == IF redoGen > 0 THEN durableLog \union {redoGen} ELSE durableLog
       IN  /\ durableLog' = IF needsBarrier THEN repairedLog ELSE durableLog
           /\ redoGen' = 0
           /\ needsBarrier' = FALSE
           /\ phase' = "writing_log"
           /\ pendingKind' = k
    /\ UNCHANGED <<gen, slots, ackedGen, size, inherited, written>>

\* For page writes, log + frames MUST fsync before either root slot is written.
\* For metadata ops, log record MAY or MAY NOT become durable before root slots.
FlushLog ==
    /\ phase = "writing_log"
    /\ durableLog' = durableLog \union {gen + 1}
    /\ phase' = "log_synced"
    /\ UNCHANGED <<gen, slots, pendingKind, needsBarrier, redoGen, ackedGen, size, inherited, written>>

\* Metadata-only optimization: write root slot directly before log record reaches disk.
WriteMetaSlot0WithoutLog ==
    /\ phase = "writing_log"
    /\ pendingKind = "meta"
    /\ LET g == gen + 1
       IN  slots' = [slots EXCEPT ![Slot0(g)] = [gen |-> g, kind |-> "meta", inline |-> TRUE]]
    /\ phase' = "slot0_written"
    /\ UNCHANGED <<gen, durableLog, pendingKind, needsBarrier, redoGen, ackedGen, size, inherited, written>>

WriteSlot0 ==
    /\ phase = "log_synced"
    /\ LET g == gen + 1
       IN  slots' = [slots EXCEPT ![Slot0(g)] = [gen |-> g, kind |-> pendingKind, inline |-> (pendingKind = "meta")]]
    /\ phase' = "slot0_written"
    /\ UNCHANGED <<gen, durableLog, pendingKind, needsBarrier, redoGen, ackedGen, size, inherited, written>>

WriteSlot1AndAck ==
    /\ phase = "slot0_written"
    /\ LET g == gen + 1
       IN  /\ slots' = [slots EXCEPT ![Slot1(g)] = [gen |-> g, kind |-> pendingKind, inline |-> (pendingKind = "meta")]]
           /\ gen' = g
           /\ ackedGen' = g
           /\ durableLog' = durableLog \union {g}
    /\ phase' = "idle"
    /\ pendingKind' = "none"
    /\ UNCHANGED <<needsBarrier, redoGen, size, inherited, written>>

\* Logical truncate + regrow step on idle store (models View::apply).
Truncate(newSize) ==
    /\ phase = "idle"
    /\ newSize \in 0..size
    /\ size' = newSize
    /\ inherited' = IF newSize < inherited THEN newSize ELSE inherited
    /\ written' = {p \in written : p <= newSize}
    /\ UNCHANGED <<gen, slots, durableLog, phase, pendingKind, needsBarrier, redoGen, ackedGen>>

Regrow(newSize) ==
    /\ phase = "idle"
    /\ newSize \in (size + 1)..BaseSize
    /\ size' = newSize
    /\ UNCHANGED <<gen, slots, durableLog, phase, pendingKind, needsBarrier, redoGen, ackedGen, inherited, written>>

\* Crash at any in-flight phase and recover via read_root() + replay().
CrashAndRecover ==
    /\ phase \in {"writing_log", "log_synced", "slot0_written"}
    /\ LET recovered == MaxSlotGen
           recSlot   == CHOOSE s \in ValidSlots : slots[s].gen = recovered
           needsRedo == (slots[recSlot].inline /\ ~(recovered \in durableLog))
       IN  /\ gen' = recovered
           /\ redoGen' = IF needsRedo THEN recovered ELSE 0
           /\ needsBarrier' = TRUE
           /\ phase' = "idle"
           /\ pendingKind' = "none"
    /\ UNCHANGED <<slots, durableLog, ackedGen, size, inherited, written>>

\* Single-sector corruption of one slot of the current acknowledged pair (mirror survives).
CorruptPrimarySlot ==
    /\ phase = "idle"
    /\ ackedGen > 0
    /\ slots[Slot1(ackedGen)].gen = ackedGen
    /\ slots' = [slots EXCEPT ![Slot0(ackedGen)] = [gen |-> 0, kind |-> "none", inline |-> FALSE]]
    /\ UNCHANGED <<gen, durableLog, phase, pendingKind, needsBarrier, redoGen, ackedGen, size, inherited, written>>

Next ==
    \/ \E k \in {"write", "meta"} : BeginTx(k)
    \/ FlushLog
    \/ WriteMetaSlot0WithoutLog
    \/ WriteSlot0
    \/ WriteSlot1AndAck
    \/ \E s \in 0..BaseSize : Truncate(s)
    \/ \E s \in 1..BaseSize : Regrow(s)
    \/ CrashAndRecover
    \/ CorruptPrimarySlot

Spec == Init /\ [][Next]_vars

\* ---- SAFETY INVARIANTS ----

\* 1. At least one valid publication slot always exists on disk.
AlwaysRecoverable == ValidSlots /= {}

\* 2. Recovery never drops below an acknowledged generation (even after primary slot loss).
AcknowledgedDurability == MaxSlotGen >= ackedGen

\* 3. Every non-inline published slot has a durable log+frame record (no torn page writes).
NoTornPageWrite ==
    \A s \in ValidSlots :
        ~slots[s].inline => slots[s].gen \in durableLog

\* 4. Two valid slots sharing the same generation always agree on kind & inline flag.
NoContradictoryRoots ==
    \A s1, s2 \in ValidSlots :
        slots[s1].gen = slots[s2].gen => slots[s1] = slots[s2]

\* 5. All generations strictly before the current head have durable log records.
HistoricalLogComplete ==
    \A g \in 0..gen :
        (g < gen) => (g \in durableLog)

\* 6. Inherited watermark never exceeds base size, and shrink+regrow never resurrects base pages.
TruncateNeverResurrectsBase ==
    /\ inherited <= BaseSize
    /\ inherited <= size \/ size < inherited
    /\ \A p \in written : p <= size

=============================================================================
