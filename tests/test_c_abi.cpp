#include "customdb.h"

#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <unistd.h>
#include <vector>

static void assert_exec_ok(cdb_t *db, const char *sql,
                           cdb_result_t *out = nullptr) {
  cdb_result_t r = cdb_exec(db, sql);
  const char *err = cdb_last_error(db);
  if (err != nullptr) {
    std::cerr << "Unexpected error for SQL [" << sql << "]: " << err
              << std::endl;
    std::abort();
  }
  if (out) {
    *out = r;
  } else {
    cdb_free_result(&r);
  }
}

int main() {
  std::string dir1 = "/tmp/cdb_test_1_" + std::to_string(getpid());
  std::string dir2 = "/tmp/cdb_test_2_" + std::to_string(getpid());

  // 1. Open two independent instances (verifying zero mutable globals)
  cdb_t *db1 = cdb_open(dir1.c_str());
  cdb_t *db2 = cdb_open(dir2.c_str());
  assert(db1 != nullptr);
  assert(db2 != nullptr);
  assert(cdb_heap_bytes_used(db1) == 0);
  assert(cdb_heap_bytes_used(db2) == 0);

  // 2. SQL execution: CREATE TABLE, INSERT, UPDATE APPEND/REMOVE, SELECT CONTAINS
  assert_exec_ok(
      db1, "CREATE TABLE items (id INT PRIMARY KEY, tags MULTI INT);");
  assert_exec_ok(db1, "INSERT INTO items VALUES (1, [10, 20, 30]);");
  assert_exec_ok(db1, "INSERT INTO items VALUES (2, [20, 30, 40]);");

  assert(cdb_heap_bytes_used(db1) > 0);
  assert(cdb_heap_bytes_used(db2) == 0); // db2 remains completely isolated
  assert(cdb_pool_unique_count(db1, "items", "tags") == 4); // {10, 20, 30, 40}

  assert_exec_ok(db1, "UPDATE items SET tags APPEND 50 WHERE id = 1;");
  assert(cdb_pool_unique_count(db1, "items", "tags") == 5);

  assert_exec_ok(db1, "UPDATE items SET tags REMOVE 10 WHERE id = 1;");
  // 10 had ref_count 1 -> reclaimed!
  assert(cdb_pool_unique_count(db1, "items", "tags") == 4);

  cdb_result_t sel{};
  assert_exec_ok(db1, "SELECT * FROM items WHERE tags CONTAINS 20;", &sel);
  assert(sel.count == 2);
  assert(sel.row_ids != nullptr);
  cdb_free_result(&sel);
  assert(sel.row_ids == nullptr && sel.count == 0);

  // 3. Checkpoint & Recover
  assert_exec_ok(db1, ".checkpoint");
  assert_exec_ok(db1, ".recover");
  assert_exec_ok(db1, "SELECT * FROM items WHERE tags CONTAINS 50;", &sel);
  assert(sel.count == 1);
  cdb_free_result(&sel);

  // 4. Native fast-path C ABI on db2
  assert_exec_ok(
      db2, "CREATE TABLE docs (id INT PRIMARY KEY, tags MULTI INT);");
  int64_t t0[] = {100, 200, 300};
  int64_t t1[] = {200, 300, 400};
  int64_t t2[] = {300, 500};
  assert(cdb_insert_tags(db2, "docs", "tags", 0, t0, 3) == 0);
  assert(cdb_insert_tags(db2, "docs", "tags", 1, t1, 3) == 0);
  assert(cdb_insert_tags(db2, "docs", "tags", 2, t2, 2) == 0);
  assert(cdb_last_error(db2) == nullptr);
  assert(cdb_pool_unique_count(db2, "docs", "tags") == 5); // 100..500

  // Append & duplicate guard
  assert(cdb_append_tag(db2, "docs", "tags", 2, 200) == 0);
  assert(cdb_append_tag(db2, "docs", "tags", 2, 200) == -1);
  assert(cdb_last_error(db2) != nullptr);

  // Remove tag
  assert(cdb_remove_tag(db2, "docs", "tags", 0, 100) == 0);
  assert(cdb_last_error(db2) == nullptr);
  assert(cdb_pool_unique_count(db2, "docs", "tags") == 4); // 100 reclaimed

  // Intersect tags: {200, 300} -> rows 0, 1, 2
  int64_t q1[] = {200, 300};
  cdb_result_t inter = cdb_intersect_tags(db2, "docs", "tags", q1, 2);
  assert(cdb_last_error(db2) == nullptr);
  assert(inter.count == 3);
  assert(inter.row_ids[0] == 0 && inter.row_ids[1] == 1 &&
         inter.row_ids[2] == 2);
  cdb_free_result(&inter);

  // Intersect tags: {200, 400} -> row 1 only
  int64_t q2[] = {200, 400};
  inter = cdb_intersect_tags(db2, "docs", "tags", q2, 2);
  assert(inter.count == 1 && inter.row_ids[0] == 1);
  cdb_free_result(&inter);

  // Intersect tags with missing tag -> 0 results
  int64_t q3[] = {200, 999};
  inter = cdb_intersect_tags(db2, "docs", "tags", q3, 2);
  assert(inter.count == 0 && inter.row_ids == nullptr);
  cdb_free_result(&inter);

  // 5. Close both instances
  cdb_close(db1);
  cdb_close(db2);

  std::cout << "All C ABI tests passed!" << std::endl;
  return 0;
}
