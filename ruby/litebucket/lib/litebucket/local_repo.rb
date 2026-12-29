# frozen_string_literal: true

require "json"
require "securerandom"
require "sqlite3"

module LiteBucket
  class << self
    # Execute a storage-independent local branching operation (zero S3 credentials required).
    def local_op(request)
      path = loaded_path || resolve_extension_path
      raise LoadError, "Could not locate liblitebucket shared library" unless path

      fn = NativeABI.bind(path, "litebucket_local_op", %i[string out_buf size_t], :ssize_t, blocking: true)
      raise LoadError, "litebucket_local_op symbol not found in #{path}" unless fn

      payload = JSON.generate(as_utf8(request))
      parsed = JSON.parse(run_json_op { |buf, cap| fn.call(payload, buf, cap) })
      raise RuntimeError, parsed["error"] || "LiteBucket local_op failed" if parsed["ok"] == false

      parsed["data"]
    end

    # Fiber-local branch execution context (safe under Puma/Falcon/Rails threads & fibers).
    def with_branch(branch_name)
      prev = Thread.current[:litebucket_current_branch]
      clean = branch_name.to_s.strip
      Thread.current[:litebucket_current_branch] = clean.empty? ? "main" : clean
      yield Thread.current[:litebucket_current_branch]
    ensure
      Thread.current[:litebucket_current_branch] = prev
    end

    def current_branch
      Thread.current[:litebucket_current_branch] || "main"
    end

    # Record a deferred external side effect inside the branch's transactional `_litebucket_outbox`
    # table so speculative branches never fire webhooks/emails until merged to `main`.
    def defer_side_effect(db, kind, payload = {})
      db.execute(<<~SQL)
        CREATE TABLE IF NOT EXISTS _litebucket_outbox (
          id TEXT PRIMARY KEY,
          kind TEXT NOT NULL,
          payload_json TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending',
          created_at_ms INTEGER NOT NULL
        )
      SQL
      id = "fx-#{SecureRandom.hex(6)}"
      payload_json = payload.is_a?(String) ? payload : JSON.generate(payload)
      db.execute(
        "INSERT INTO _litebucket_outbox (id, kind, payload_json, status, created_at_ms) VALUES (?, ?, ?, 'pending', ?)",
        [id, kind.to_s, payload_json, (Time.now.to_f * 1000).to_i]
      )
      id
    end
  end

  # Native Local SQLite Branching Repository — zero S3 credentials, zero sidecars, zero custom VFS.
  class LocalRepo
    attr_reader :db_path

    def initialize(db_path)
      @db_path = File.expand_path(db_path.to_s)
    end

    def self.init(db_path)
      repo = new(db_path)
      rep = LiteBucket.local_op(op: "init", db_path: repo.db_path)
      [repo, rep]
    end

    def checkpoint(branch = "main", label: nil)
      LiteBucket.local_op(op: "checkpoint", db_path: @db_path, branch: branch, label: label)
    end

    def branch(new_name, from: "main", from_rev_id: nil, ttl_seconds: nil, force: false)
      LiteBucket.local_op(
        op: "branch",
        db_path: @db_path,
        from: from,
        to: new_name,
        from_rev_id: from_rev_id,
        ttl_secs: ttl_seconds,
        force: force
      )
    end

    def branches
      LiteBucket.local_op(op: "branches", db_path: @db_path)
    end

    def branch_path(branch_name = LiteBucket.current_branch)
      LiteBucket.local_op(op: "branch_path", db_path: @db_path, branch: branch_name)["path"]
    end

    # Raises SQLite3::CantOpenException if the branch's file is gone (`readwrite` never creates it).
    def open(branch_name = LiteBucket.current_branch, &block)
      SQLite3::Database.new(branch_path(branch_name), readwrite: true, &block)
    end

    def log(branch: nil, limit: 50)
      LiteBucket.local_op(op: "log", db_path: @db_path, branch: branch, limit: limit)
    end

    def diff(branch_name, from: "main", include_tables: true, include_rows: false, max_rows_per_table: 200)
      LiteBucket.local_op(
        op: "diff",
        db_path: @db_path,
        from: from,
        to: branch_name,
        include_tables: include_tables,
        include_rows: include_rows,
        max_rows_per_table: max_rows_per_table
      )
    end

    def merge(
      branch_name,
      to: "main",
      base_rev_id: nil,
      granularity: "column",
      on_conflict: "fail",
      conflict_overrides: nil,
      validate_sql: nil,
      dry_run: false
    )
      req = {
        op: "merge",
        db_path: @db_path,
        from: branch_name,
        to: to,
        base_rev_id: base_rev_id,
        granularity: granularity,
        on_conflict: on_conflict,
        dry_run: dry_run
      }
      req[:conflict_overrides] = conflict_overrides if conflict_overrides
      req[:validate_sql] = validate_sql if validate_sql
      LiteBucket.local_op(req)
    end

    def set_ttl(branch_name, ttl_seconds = nil)
      LiteBucket.local_op(op: "ttl", db_path: @db_path, branch: branch_name, ttl_secs: ttl_seconds)
    end

    def shred(branch_name)
      LiteBucket.local_op(op: "shred", db_path: @db_path, branch: branch_name)
    end

    def gc_branches(now_ms: nil, dry_run: false)
      LiteBucket.local_op(op: "gc_branches", db_path: @db_path, now_ms: now_ms, dry_run: dry_run)
    end

    def create_pr(branch_name, to: "main", title: nil, author: "ruby")
      LiteBucket.local_op(
        op: "pr_create",
        db_path: @db_path,
        from: branch_name,
        to: to,
        title: title || "Merge #{branch_name} into #{to}",
        author: author
      )
    end

    def list_prs(status: nil)
      LiteBucket.local_op(op: "pr_list", db_path: @db_path, status: status)
    end

    def merge_pr(
      pr_id,
      granularity: "column",
      on_conflict: "fail",
      conflict_overrides: nil,
      validate_sql: nil,
      shred_after: false,
      dry_run: false
    )
      req = {
        op: "pr_merge",
        db_path: @db_path,
        id: pr_id,
        granularity: granularity,
        on_conflict: on_conflict,
        shred_after: shred_after,
        dry_run: dry_run
      }
      req[:conflict_overrides] = conflict_overrides if conflict_overrides
      req[:validate_sql] = validate_sql if validate_sql
      LiteBucket.local_op(req)
    end

    def create_changeset(branch_name, to: "main", base_rev_id: nil)
      LiteBucket.local_op(
        op: "changeset_create",
        db_path: @db_path,
        branch: branch_name,
        target: to,
        base_rev_id: base_rev_id
      )
    end

    def list_changesets(status: nil)
      LiteBucket.local_op(op: "changeset_list", db_path: @db_path, status: status)
    end

    def get_changeset(changeset_id)
      LiteBucket.local_op(op: "changeset_get", db_path: @db_path, id: changeset_id)
    end

    def validate_changeset(changeset_id, granularity: "column", on_conflict: "fail", conflict_overrides: nil, validate_sql: nil)
      req = {
        op: "changeset_validate",
        db_path: @db_path,
        id: changeset_id,
        granularity: granularity,
        on_conflict: on_conflict
      }
      req[:conflict_overrides] = conflict_overrides if conflict_overrides
      req[:validate_sql] = validate_sql if validate_sql
      LiteBucket.local_op(req)
    end

    def invert_changeset(changeset_id)
      LiteBucket.local_op(op: "changeset_invert", db_path: @db_path, id: changeset_id)
    end

    # For one that isn't meant to go live any more. Raises if it's live, or could be.
    def close_changeset(changeset_id)
      LiteBucket.local_op(op: "changeset_close", db_path: @db_path, id: changeset_id)
    end

    # +no_copy+ leaves out the copy of the whole database after the change. +new_target_rev_id+ is nil then.
    def apply_changeset(changeset_id, granularity: "column", on_conflict: "fail", conflict_overrides: nil, validate_sql: nil, dry_run: false, no_copy: false)
      req = {
        op: "changeset_apply",
        db_path: @db_path,
        id: changeset_id,
        granularity: granularity,
        on_conflict: on_conflict,
        dry_run: dry_run,
        no_copy: no_copy
      }
      req[:conflict_overrides] = conflict_overrides if conflict_overrides
      req[:validate_sql] = validate_sql if validate_sql
      LiteBucket.local_op(req)
    end

    def verify(target = "main")
      LiteBucket.local_op(op: "verify", db_path: @db_path, target: target)
    end

    def query_readonly(sql, target: "main", max_rows: 200, timeout_ms: 2000)
      LiteBucket.local_op(
        op: "query_readonly",
        db_path: @db_path,
        target: target,
        sql: sql,
        max_rows: max_rows,
        timeout_ms: timeout_ms
      )
    end

    def recover_selective(from_rev_id:, target: "main", repair_branch_name: nil, tables: [], include_modified: false, include_fk_dependencies: true, validate_sql: [], ttl_secs: nil, actor: "ruby")
      LiteBucket.local_op(
        op: "recover_selective",
        db_path: @db_path,
        from_rev_id: from_rev_id,
        target_branch: target,
        repair_branch_name: repair_branch_name,
        tables: tables,
        include_modified: include_modified,
        include_fk_dependencies: include_fk_dependencies,
        validate_sql: validate_sql,
        ttl_secs: ttl_secs,
        actor: actor
      )
    end

    # Take a change back. If that was done before (`reverted_before_at_ms`) and somebody has set rows to the change again since, nothing is written, and `mode`
    # is `set_again`. `again: true` takes those back as well.
    def revert_revisions(from_rev_id:, to_rev_id:, target: "main", granularity: "column", on_conflict: "fail", conflict_overrides: nil, validate_sql: nil, dry_run: false, again: false)
      req = {
        op: "revert_revisions",
        again: again,
        db_path: @db_path,
        from_rev_id: from_rev_id,
        to_rev_id: to_rev_id,
        target: target,
        granularity: granularity,
        on_conflict: on_conflict,
        dry_run: dry_run
      }
      req[:conflict_overrides] = conflict_overrides if conflict_overrides
      req[:validate_sql] = validate_sql if validate_sql
      LiteBucket.local_op(req)
    end

    def restore_revision(rev_id, target: "main")
      LiteBucket.local_op(op: "restore_revision", db_path: @db_path, rev_id: rev_id, target: target)
    end

    def audit_log(limit: 50)
      LiteBucket.local_op(op: "audit_log", db_path: @db_path, limit: limit)
    end
  end

  # Universal domain-neutral alias (RFC §5)
  BranchRepository = LocalRepo
end
