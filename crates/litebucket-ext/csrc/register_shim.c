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

int litebucket_c_host_has_only_main(sqlite3 *db) {
    return host->libversion_number() >= 3039000 && !host->db_name(db, 2);
}
