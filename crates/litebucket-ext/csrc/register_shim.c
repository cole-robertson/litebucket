#include <sqlite3ext.h>

SQLITE_EXTENSION_INIT1

/* The host's functions, in the order that `SqliteApi::from_host` wants. All stay null when the host
 * or the header is older than sqlite3_db_name (3.39): strict commits are then not grouped. */
void litebucket_c_host_functions(const sqlite3_api_routines *pApi, const void *out[5]) {
    SQLITE_EXTENSION_INIT2(pApi);
#if SQLITE_VERSION_NUMBER >= 3039000
    if (sqlite3_libversion_number() < 3039000) {
        return;
    }
    out[0] = (const void *)sqlite3_next_stmt;
    out[1] = (const void *)sqlite3_stmt_busy;
    out[2] = (const void *)sqlite3_stmt_readonly;
    out[3] = (const void *)sqlite3_db_name;
    out[4] = (const void *)sqlite3_file_control;
#else
    (void)out;
#endif
}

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
