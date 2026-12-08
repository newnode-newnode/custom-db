#include "customdb.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <random>
#include <unistd.h>
#include <unordered_set>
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

  // 2. SQL execution: CREATE TABLE, INSERT, UPDATE APPEND/REMOVE, SELECT
  // CONTAINS
  assert_exec_ok(db1,
                 "CREATE TABLE items (id INT PRIMARY KEY, tags MULTI INT);");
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
  assert_exec_ok(db2,
                 "CREATE TABLE docs (id INT PRIMARY KEY, tags MULTI INT);");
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

  // 6. SQL AND CONTAINS + 100,000-row Galloping Intersection Accuracy & Speed
  std::string dir3 = "/tmp/cdb_test_3_" + std::to_string(getpid());
  cdb_t *db3 = cdb_open(dir3.c_str());
  assert(db3 != nullptr);
  assert_exec_ok(db3,
                 "CREATE TABLE bench (id INT PRIMARY KEY, tags MULTI INT);");

  constexpr uint32_t N_ROWS = 100000;
  std::vector<std::vector<int64_t>> ground_truth(N_ROWS);
  std::mt19937_64 rng(42);

  for (uint32_t r = 0; r < N_ROWS; ++r) {
    std::vector<int64_t> row_tags;
    row_tags.reserve(6);
    if (r % 2 == 0)
      row_tags.push_back(1); // 50%
    if (r % 3 == 0)
      row_tags.push_back(2); // 33%
    if (r % 5 == 0)
      row_tags.push_back(3); // 20%
    if (r % 10 == 0)
      row_tags.push_back(4); // 10%
    if (r % 50 == 0)
      row_tags.push_back(5); // 2%
    if (r % 500 == 0)
      row_tags.push_back(999); // 0.2% (200 rows)
    // Add 1 pseudo-random tag in [1000, 1999]
    row_tags.push_back(1000 + static_cast<int64_t>(rng() % 1000));

    ground_truth[r] = row_tags;
    assert(cdb_insert_tags(db3, "bench", "tags", r, row_tags.data(),
                           row_tags.size()) == 0);
  }

  auto brute_intersect = [&](const std::vector<int64_t> &q) {
    std::vector<uint32_t> expected;
    for (uint32_t r = 0; r < N_ROWS; ++r) {
      bool ok = true;
      for (int64_t t : q) {
        if (std::find(ground_truth[r].begin(), ground_truth[r].end(), t) ==
            ground_truth[r].end()) {
          ok = false;
          break;
        }
      }
      if (ok)
        expected.push_back(r);
    }
    return expected;
  };

  auto verify_query = [&](const std::vector<int64_t> &q) {
    std::vector<uint32_t> expected = brute_intersect(q);
    cdb_result_t res =
        cdb_intersect_tags(db3, "bench", "tags", q.data(), q.size());
    assert(cdb_last_error(db3) == nullptr);
    assert(res.count == expected.size());
    for (size_t i = 0; i < res.count; ++i) {
      assert(res.row_ids[i] == expected[i]);
    }
    cdb_free_result(&res);
  };

  // Verify 1-, 2-, 3-, and 5-tag intersections against brute-force
  verify_query({999});
  verify_query({1, 999});
  verify_query({1, 2, 999});
  verify_query({1, 2, 3, 4, 5});
  verify_query({1, 2, 5, 999, 1042});

  // Verify SQL WHERE ... CONTAINS ... AND ... CONTAINS ...
  cdb_result_t sql_res{};
  assert_exec_ok(db3,
                 "SELECT * FROM bench WHERE tags CONTAINS 1 AND tags CONTAINS "
                 "2 AND tags CONTAINS 999;",
                 &sql_res);
  {
    auto expected3 = brute_intersect({1, 2, 999});
    assert(sql_res.count == expected3.size());
    for (size_t i = 0; i < sql_res.count; ++i) {
      assert(sql_res.row_ids[i] == expected3[i]);
    }
  }
  cdb_free_result(&sql_res);

  // Benchmark average 3-way intersection latency over 200 iterations
  int64_t bench_q[3] = {1, 2, 999};
  constexpr int ITERS = 200;
  uint64_t total_ns = 0;
  for (int it = 0; it < ITERS; ++it) {
    cdb_result_t r = cdb_intersect_tags(db3, "bench", "tags", bench_q, 3);
    total_ns += r.exec_ns;
    cdb_free_result(&r);
  }
  double avg_us = static_cast<double>(total_ns) / (ITERS * 1000.0);
  std::cout << "100K-row 3-way galloping intersection avg latency: " << avg_us
            << " us" << std::endl;

  cdb_close(db3);

  // 7. EdgeSlot Metadata, SBO (>4 spill), Deduplication, & Corrupt-WAL .recover
  std::string dir4 = "/tmp/cdb_test_4_" + std::to_string(getpid());
  cdb_t *db4 = cdb_open(dir4.c_str());
  assert(db4 != nullptr);

  assert_exec_ok(
      db4, "CREATE TABLE articles (id INT PRIMARY KEY, tags MULTI STRING);");
  assert_exec_ok(db4, "INSERT INTO articles VALUES (1, []);");
  assert_exec_ok(db4, "INSERT INTO articles VALUES (2, []);");
  assert_exec_ok(
      db4, "UPDATE articles SET tags APPEND \"ai\" META 100 WHERE id = 1;");
  assert_exec_ok(
      db4, "UPDATE articles SET tags APPEND \"ai\" META 250 WHERE id = 2;");

  // (a) Different meta values still share ONE PooledValue("ai") node
  assert(cdb_pool_unique_count(db4, "articles", "tags") == 1);

  // Also test SBO (>4 items -> heap spill) + cdb_insert_tags_meta
  assert_exec_ok(
      db4, "CREATE TABLE metrics (id INT PRIMARY KEY, tags MULTI INT);");
  int64_t sbo_tags[6] = {10, 20, 30, 40, 50, 60};
  uint64_t sbo_metas[6] = {1, 2, 3, 4, 5, 6};
  assert(cdb_insert_tags_meta(db4, "metrics", "tags", 0, sbo_tags, sbo_metas,
                              6) == 0);
  assert(cdb_append_tag_meta(db4, "metrics", "tags", 0, 70, 7) == 0);
  assert(cdb_pool_unique_count(db4, "metrics", "tags") == 7);

  // (b) META filtering accuracy
  cdb_result_t mres{};
  assert_exec_ok(
      db4, "SELECT * FROM articles WHERE tags CONTAINS \"ai\" META >= 200;",
      &mres);
  assert(mres.count == 1 && mres.row_ids[0] == 1); // RowID 1 is id=2
  cdb_free_result(&mres);

  assert_exec_ok(
      db4, "SELECT * FROM articles WHERE tags CONTAINS \"ai\" META = 100;",
      &mres);
  assert(mres.count == 1 && mres.row_ids[0] == 0); // RowID 0 is id=1
  cdb_free_result(&mres);

  // (c) Checkpoint, corrupt/truncate trailing WAL frame, and .recover
  assert_exec_ok(db4, ".checkpoint");
  {
    std::string wal_file = dir4 + "/db.wal";
    FILE *wf = std::fopen(wal_file.c_str(), "ab");
    assert(wf != nullptr);
    const char corrupt_tail[] = "\xDE\xAD\xBE\xEF\x01\x02\x03";
    std::fwrite(corrupt_tail, 1, sizeof(corrupt_tail) - 1, wf);
    std::fclose(wf);
  }
  assert_exec_ok(db4, ".recover");
  assert_exec_ok(
      db4, "SELECT * FROM articles WHERE tags CONTAINS \"ai\" META >= 200;",
      &mres);
  assert(mres.count == 1 && mres.row_ids[0] == 1);
  cdb_free_result(&mres);

  cdb_close(db4);

  std::cout << "All C ABI tests passed!" << std::endl;
  return 0;
}
