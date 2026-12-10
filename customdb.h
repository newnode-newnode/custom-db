#ifndef CUSTOMDB_H
#define CUSTOMDB_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CDB_OK 0
#define CDB_ERR -1
#define CDB_ERR_NOMEM -2

/**
 * Opaque database instance handle.
 *
 * Thread-safety & isolation:
 * - Each cdb_t* owns its own catalog, column pools, memory tracker, WAL, and
 *   checkpoint path. Multiple cdb_t* instances can coexist independently in the
 *   same process with no shared mutable global state.
 * - All operations on a single cdb_t* are internally synchronized.
 */
typedef struct cdb_handle cdb_t;

/**
 * Query / intersection result descriptor.
 *
 * Pointer ownership & lifetime rules:
 * - `row_ids`: Points to a contiguous array of `count` row IDs (`uint32_t`).
 *   May be NULL when `count == 0` or on error.
 * - Ownership: The buffer pointed to by `row_ids` is owned by the returned
 *   `cdb_result_t` (allocated by the engine for this result).
 * - Lifetime: `row_ids` remains valid until the caller passes `&result` to
 *   `cdb_free_result(&result)`. Callers MUST call `cdb_free_result(&result)`
 *   for every `cdb_result_t` returned by `cdb_exec` or `cdb_intersect_tags`
 *   to avoid memory leaks, even if `count == 0`.
 * - `cdb_free_result` is idempotent: it frees `row_ids` (if non-NULL) and
 *   resets `row_ids = NULL`, `count = 0`, `exec_ns = 0`.
 */
typedef struct cdb_result_t {
  const uint32_t *row_ids;
  size_t count;
  uint64_t exec_ns;
} cdb_result_t;

/* -------------------------------------------------------------------------
 * Lifecycle & SQL / Meta-Command Execution
 * ------------------------------------------------------------------------- */

/**
 * Open a new Custom DB instance.
 *
 * @param data_dir  Optional directory path for WAL (`db.wal`) and checkpoint
 *                  (`db.ckpt`) files. Pass NULL or "" to use the current
 *                  working directory.
 * @return          Newly allocated cdb_t* handle, or NULL on allocation
 *                  failure. Caller owns the handle and must release it with
 *                  `cdb_close(db)`.
 */
cdb_t *cdb_open(const char *data_dir);

/**
 * Close a Custom DB instance and release all associated memory, pools, and
 * file handles. Safe to call with NULL.
 */
void cdb_close(cdb_t *db);

/**
 * Reset the database instance.
 *
 * @param db      Database handle.
 * @param reseed  Non-zero to seed the default demo catalog (`depts`, `users`);
 *                0 to leave the catalog empty.
 * @return        0 on success, -1 on error (see `cdb_last_error`).
 */
int cdb_reset(cdb_t *db, int reseed);

/**
 * Execute a SQL statement or meta-command batch (e.g. `.checkpoint`,
 * `.recover`, `CREATE TABLE`, `INSERT`, `UPDATE`, `SELECT ... WHERE ...`).
 *
 * Ownership: Caller owns the returned `cdb_result_t` and must call
 * `cdb_free_result(&res)`. Check `cdb_last_error(db) != NULL` to detect errors.
 */
cdb_result_t cdb_exec(cdb_t *db, const char *sql);

/* -------------------------------------------------------------------------
 * Zero-Copy / Native Fast-Path Multivalued Tag Operations
 * ------------------------------------------------------------------------- */

/**
 * Insert a new row with primary-key `row_id` (if an `id` column is present)
 * and populate `col` (a MULTI INT column) directly from `tags[0..n-1]`,
 * bypassing the SQL parser.
 *
 * Pointer lifetime: `tags` is borrowed only for the duration of this call.
 *
 * @return 0 on success, -1 on error (see `cdb_last_error`).
 */
int cdb_insert_tags(cdb_t *db, const char *table, const char *col,
                    uint32_t row_id, const int64_t *tags, size_t n);

/**
 * Same as `cdb_insert_tags`, with an optional parallel array `metas[0..n-1]`
 * of 64-bit inline EdgeSlot metadata values (pass NULL for 0 metadata).
 */
int cdb_insert_tags_meta(cdb_t *db, const char *table, const char *col,
                         uint32_t row_id, const int64_t *tags,
                         const uint64_t *metas, size_t n);

/**
 * Append a single `tag` to cell `(row_id, col)` using Copy-on-Write pointer
 * array growth and intra-cell duplicate checking.
 *
 * @return 0 on success, -1 on error (see `cdb_last_error`).
 */
int cdb_append_tag(cdb_t *db, const char *table, const char *col,
                   uint32_t row_id, int64_t tag);

/**
 * Same as `cdb_append_tag`, attaching 64-bit inline `meta` on the EdgeSlot.
 */
int cdb_append_tag_meta(cdb_t *db, const char *table, const char *col,
                        uint32_t row_id, int64_t tag, uint64_t meta);

/**
 * Remove a single `tag` from cell `(row_id, col)`, decrementing `ref_count`
 * and reclaiming the `PooledValue` if its `ref_count` reaches 0.
 *
 * @return 0 on success, -1 on error (see `cdb_last_error`).
 */
int cdb_remove_tag(cdb_t *db, const char *table, const char *col,
                   uint32_t row_id, int64_t tag);

/**
 * Intersect the inverted `row_ids` posting lists for `tags[0..n-1]` in
 * `table.col` directly via the column's hash index (no table scan).
 *
 * Pointer lifetime: `tags` is borrowed only for the duration of this call.
 * Caller owns the returned `cdb_result_t` and must call `cdb_free_result(&res)`.
 */
cdb_result_t cdb_intersect_tags(cdb_t *db, const char *table, const char *col,
                                const int64_t *tags, size_t n);

/**
 * String-tag fast-path variants for MULTI STRING columns.
 * `tags[0..n-1]` and `metas[0..n-1]` (optional, pass NULL for 0) are borrowed
 * for the duration of the call.
 */
int cdb_insert_str_tags_meta(cdb_t *db, const char *table, const char *col,
                             uint32_t row_id, const char *const *tags,
                             const uint64_t *metas, size_t n);

int cdb_append_str_tag_meta(cdb_t *db, const char *table, const char *col,
                            uint32_t row_id, const char *tag, uint64_t meta);

int cdb_remove_str_tag(cdb_t *db, const char *table, const char *col,
                       uint32_t row_id, const char *tag);

cdb_result_t cdb_intersect_str_tags(cdb_t *db, const char *table,
                                    const char *col, const char *const *tags,
                                    size_t n);

/**
 * Free any buffer owned by `res` and reset its fields to 0 / NULL.
 * Safe to call with NULL or an already-freed `cdb_result_t`.
 */
void cdb_free_result(cdb_result_t *res);

/* -------------------------------------------------------------------------
 * Telemetry & Diagnostics
 * ------------------------------------------------------------------------- */

/**
 * Return the current tracked heap bytes used by this `db` instance.
 */
size_t cdb_heap_bytes_used(const cdb_t *db);

/**
 * Return the number of unique pooled values in `table.col`.
 * If `col` is NULL, returns the sum of unique pooled values across `table`.
 * If `table` is NULL, returns the sum across all tables in `db`.
 */
size_t cdb_pool_unique_count(const cdb_t *db, const char *table,
                             const char *col);

/**
 * Configure a memory limit in bytes for `db` (`0` = unlimited, default).
 * When a slab, posting-list, cell-spill, or row allocation would exceed
 * `max_bytes`, mutating operations fail atomically with `CDB_ERR_NOMEM` (-2)
 * and record an error retrievable via `cdb_last_error(db)`.
 */
void cdb_set_max_memory(cdb_t *db, size_t max_bytes);

/**
 * Return the configured memory limit in bytes (`0` = unlimited).
 */
size_t cdb_get_max_memory(const cdb_t *db);

/**
 * Walk every live Cell -> PooledValue pointer across all tables and columns,
 * verifying pointer validity, exact `PooledValue::ref_count` parity, and
 * strictly ascending, duplicate-free `uint32_t` posting lists.
 * Returns `CDB_OK` (0) if all invariants hold, or `CDB_ERR` (-1) with details
 * in `cdb_last_error(db)`.
 */
int cdb_verify(cdb_t *db);

/**
 * Return the last error message recorded on `db`, or NULL if the last
 * operation succeeded.
 *
 * Pointer lifetime: Owned by `db`; invalidated by the next API call on `db`
 * or by `cdb_close(db)`.
 */
const char *cdb_last_error(const cdb_t *db);

/* -------------------------------------------------------------------------
 * JSON Bridge Helpers (for HTTP Workbench Server)
 *
 * Pointer lifetime: Returned `char*` strings are heap-allocated and owned by
 * the caller; free them with `cdb_free_string(str)`.
 * ------------------------------------------------------------------------- */

char *cdb_exec_json(cdb_t *db, const char *sql, const char *mode);
char *cdb_query_json(cdb_t *db, const char *sql);
char *cdb_catalog_json(cdb_t *db, const char *log_msg);
char *cdb_checkpoint_json(cdb_t *db);
char *cdb_recover_json(cdb_t *db);
char *cdb_reset_json(cdb_t *db, int reseed);
void cdb_free_string(char *str);

#ifdef __cplusplus
}
#endif

#endif /* CUSTOMDB_H */
