# Scoped SQLite MCP Server & Security Model

LiteBucket ships a first-class, least-privilege stdio JSON-RPC 2.0 MCP server exposing the exact same native primitives as the CLI and SDKs — with **server-enforced security boundaries** (never relying on prompt compliance).

## Launching Locally
```sh
# Read-only Observer (default least privilege)
litebucket mcp --stdio --root ./storage --allow-db acme

# Isolated Sandbox (branch, execute on isolated branches, diff, create_changeset, validate, recover_selective)
litebucket mcp --stdio --root ./storage --profile sandbox --allow-db acme --actor support-agent

# Operator (adds apply_changeset, merge, revert)
litebucket mcp --stdio --root ./storage --profile operator --allow-db acme --actor release-bot

# Admin (adds restore, delete_branch)
litebucket mcp --stdio --root ./storage --profile admin --root ./storage
```

## Hard Enforced Security Controls
1. **Canonical Root Confinement & Tenant Allowlist:** Rejects `..`, path separators, symlinks escaping `--root`, and any DB not listed in `--allow-db`.
2. **SQLite C Authorizer (`sqlite3_set_authorizer`):**
   - `query` / `history` / `verify`: opens `SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON` + authorizer blocking all writes, DDL, `ATTACH`, `DETACH`, unsafe `PRAGMA`s, and extensions.
   - `execute`: refuses `"main"` directly; allows DML/DDL only on isolated branches while still blocking `ATTACH`, `DETACH`, unsafe `PRAGMA`s, `sqlite_*`, and `_litebucket_applied_changesets`.
3. **Resource Budgets:** Enforces SQLite progress-handler query timeouts (default 2000 ms) and bounded row limits (default 200, max 1000).
4. **Metadata-Only Audit Log:** Records `(actor, profile, action, target, rev_id, changeset_id, decision)` in `audit_log` without logging sensitive row contents.

## Canonical Tool & Resource Surface
- **Tools:** `inspect`, `query`, `history`, `branch_list`, `diff`, `verify`, `audit_log` (Observer); `checkpoint`, `branch`, `execute`, `create_changeset`, `validate`, `recover_selective` (Sandbox); `apply_changeset`, `merge`, `revert` (Operator); `restore`, `delete_branch` (Admin).
- **Resources:** `litebucket://databases`, `litebucket://databases/{db}/{schema|history|branches|changesets|audit}`.
- **Prompts:** `investigate_discrepancy`, `selective_recovery`, `reconcile_branch`.
