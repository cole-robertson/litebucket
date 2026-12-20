# Immutable Changesets, Selective Historical Recovery & Side-Effect Isolation

## Core Primitives vs Workflow Adapters
LiteBucket separates **immutable data primitives** from **application approval workflows**:
- **Changeset (`changeset create|validate|invert|apply`):** Immutable, content-addressed logical diff bound to an exact verified snapshot revision (`source_rev_id` + streaming `source_sha256` + `changeset_sha256`).
- **Data Pull Request (`pr create|list|merge`):** Optional review workflow adapter built on top of immutable changesets (`reviewed_rev_id` + `changeset_id` + bound `validate_sql`).

## Why Immutable Binding Matters
`apply_changeset` and `merge_pr` merge **directly from the verified immutable reviewed snapshot** (`source_rev_id`), never re-reading the mutable branch after approval. Atomic catalog claims (`open -> applying -> applied`) plus an in-target `_litebucket_applied_changesets` marker written inside the same `BEGIN IMMEDIATE` transaction prevent concurrent double-apply and make crash recovery between target commit and catalog update 100% idempotent.

## Selective Surgical Historical Recovery (`recover` / `revert`)
Do not roll back an entire tenant database when an accidental deletion happened hours ago and valid transactions landed afterward:
```sh
# 1. Verify historical revision integrity + SHA-256 + RPO
litebucket verify app.sqlite3 --target rev-10am

# 2. Stage surgical recovery into an isolated repair branch + immutable changeset
#    (transitively restores deleted FK parent rows; NEVER overwrites live main automatically!)
litebucket recover app.sqlite3 --from-rev rev-10am --table railcars \
  --validate-sql "SELECT 'bad weight' FROM railcars WHERE weight_lbs <= 0 LIMIT 1"

# 3. Review & apply the exact immutable repair changeset
litebucket changeset validate app.sqlite3 --id cs-abc123
litebucket changeset apply app.sqlite3 --id cs-abc123
```

## Side-Effect Isolation (`_litebucket_outbox`)
Speculative branches must never fire external emails, webhooks, payments, or railcar releases before approval. Write intended effects to `_litebucket_outbox` with an explicit `idempotency_key` (`record_deferred_side_effect_with_key`), merge only approved changesets into `main`, and dispatch outbox rows from `main` via `dispatch_outbox`. Rejected or shredded branches never dispatch.
