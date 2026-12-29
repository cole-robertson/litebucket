#include <sqlite3ext.h>

/* The app's SQLite. Always call it through this pointer, not by name: on macOS, <sqlite3ext.h> is Apple's and
 * leaves out the redirect to it, so a call by name ends up in the copy of SQLite inside this library. */
static const sqlite3_api_routines *host;

int litebucket_c_register_vfs(const sqlite3_api_routines *pApi, void *vfs_ptr) {
    if (!pApi || !vfs_ptr) {
        return SQLITE_ERROR;
    }
    host = pApi;
    int rc = host->vfs_register((sqlite3_vfs *)vfs_ptr, 0);
    if (rc != SQLITE_OK) {
        return rc;
    }
    return SQLITE_OK_LOAD_PERMANENTLY;
}

/* The host's SQLite frees this text, so it has to come from the host's allocator. */
char *litebucket_c_host_text(const char *text) {
    return host->mprintf("%s", text);
}

const char *litebucket_c_host_db_filename(sqlite3 *db, const char *name) {
    return host->db_filename(db, name);
}

int litebucket_c_host_txn_state(sqlite3 *db, const char *name) {
    return host->libversion_number() >= 3034000 ? host->txn_state(db, name) : -2;
}

/* SQLite opens the journal of a database when a transaction first writes into it, unless the journal mode is OFF. If only the temporary one has
 * that mode, we don't see that it was written. But without a journal SQLite can't take it back either way, also if `COMMIT` waits itself. */
static int has_a_journal(sqlite3 *db, const char *name) {
    sqlite3_file *journal = 0;
    return host->file_control(db, name, SQLITE_FCNTL_JOURNAL_POINTER, &journal) == SQLITE_OK && journal && journal->pMethods;
}

/* Database 0 is the main one, and 1 the temporary one. The statement that commits is running, too. */
int litebucket_c_host_commits_only_main(sqlite3 *db) {
    if (host->libversion_number() < 3039000 || host->db_name(db, 2)) {
        return 0;
    }
    /* `BEGIN IMMEDIATE` also begins to write in the temporary one, and Rails opens that whenever it looks at the columns of a table. Only the
     * first time, that really writes: its first page. */
    if (host->txn_state(db, "temp") == SQLITE_TXN_WRITE && (has_a_journal(db, "temp") || !has_a_journal(db, "main"))) {
        return 0;
    }
    int running = 0;
    for (sqlite3_stmt *statement = host->next_stmt(db, 0); statement; statement = host->next_stmt(db, statement)) {
        running += host->stmt_busy(statement);
    }
    return running <= 1;
}
