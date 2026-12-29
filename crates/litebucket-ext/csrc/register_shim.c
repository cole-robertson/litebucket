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

/* As `own_may_interrupt` in the VFS. Before 3.20, a statement can have no text for another reason. */
int litebucket_c_host_may_interrupt(sqlite3 *db) {
    int queries = 0, blobs = 0, writes = 0;
    for (sqlite3_stmt *s = host->next_stmt(db, 0); s; s = host->next_stmt(db, s)) {
        if (!host->stmt_busy(s)) continue;
        if (!host->stmt_readonly(s)) writes = 1;
        else if (!host->sql(s) && host->libversion_number() >= 3020000) blobs++;
        else if (!host->sql(s) || host->column_count(s) == 0) return 0;
        else queries++;
    }
    return writes ? queries == 0 && blobs > 0 : queries == 1 && blobs == 0 && !host->get_autocommit(db);
}
