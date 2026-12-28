#include <sqlite3ext.h>

SQLITE_EXTENSION_INIT1

int litebucket_c_register_vfs(const sqlite3_api_routines *pApi, void *vfs_ptr) {
    SQLITE_EXTENSION_INIT2(pApi);
    if (!pApi || !vfs_ptr) {
        return SQLITE_ERROR;
    }
    int rc = sqlite3_vfs_register((sqlite3_vfs *)vfs_ptr, 0);
    if (rc != SQLITE_OK) {
        return rc;
    }
    return SQLITE_OK_LOAD_PERMANENTLY;
}

/* The host's SQLite frees this text, so it has to come from the host's allocator. */
char *litebucket_c_host_text(const char *text) {
    return sqlite3_mprintf("%s", text);
}

const char *litebucket_c_host_db_filename(sqlite3 *db, const char *name) {
    return sqlite3_db_filename(db, name);
}

int litebucket_c_host_txn_state(sqlite3 *db, const char *name) {
    return sqlite3_libversion_number() >= 3034000 ? sqlite3_txn_state(db, name) : -2;
}
