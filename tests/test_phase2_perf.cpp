#include "customdb.h"
#include <atomic>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <vector>

static void rmrf(const std::string &path) {
  DIR *d = ::opendir(path.c_str());
  if (d) {
    struct dirent *ent;
    while ((ent = ::readdir(d)) != nullptr) {
      std::string name(ent->d_name);
      if (name == "." || name == "..")
        continue;
      rmrf(path + "/" + name);
    }
    ::closedir(d);
    ::rmdir(path.c_str());
  } else {
    ::unlink(path.c_str());
  }
}

static std::string makeTempDir(const char *prefix) {
  std::string dir = std::string("/tmp/") + prefix + "_" + std::to_string(::getpid());
  rmrf(dir);
  ::mkdir(dir.c_str(), 0755);
  return dir;
}

static void execOk(cdb_t *db, const char *sql) {
  cdb_result_t r = cdb_exec(db, sql);
  const char *err = cdb_last_error(db);
  if (err && err[0] != '\0') {
    std::fprintf(stderr, "SQL failed: %s -> %s\n", sql, err);
    assert(false);
  }
  cdb_free_result(&r);
}

static void testBinaryWalReplay() {
  std::printf("[Phase 2 Test 1] Compact binary WAL replay (SQL + C ABI + rollback)...\n");
  std::string dir = makeTempDir("cdb_test_p2_wal");

  {
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);

    execOk(db, "CREATE TABLE docs (id INT PRIMARY KEY, title STRING, tags MULTI STRING);");
    execOk(db, "INSERT INTO docs VALUES (1, 'alpha', ['rust', 'db']);");
    execOk(db, "INSERT INTO docs VALUES (2, 'beta', ['cpp', 'db']);");
    execOk(db, "INSERT INTO docs VALUES (3, 'gamma', ['go', 'net']);");

    // Checkpoint baseline
    execOk(db, ".checkpoint");

    // Post-checkpoint binary WAL operations:
    execOk(db, "INSERT INTO docs VALUES (4, 'delta', ['ai', 'db']);");
    execOk(db, "UPDATE docs SET tags APPEND 'fast' META 777 WHERE id = 1;");
    execOk(db, "UPDATE docs SET tags REMOVE 'go' WHERE id = 3;");
    execOk(db, "UPDATE docs SET title = 'beta-v2' WHERE id = 2;");
    execOk(db, "DELETE FROM docs WHERE id = 3;");

    // Transactional C ABI fast-path (BEGIN .. COMMIT)
    // Note: SQL INSERTs above assigned internal row_id 0..3 for id 1..4
    execOk(db, "BEGIN;");
    const char *t5[] = {"ai", "ml"};
    uint64_t m5[] = {10, 20};
    if (cdb_insert_str_tags_meta(db, "docs", "tags", 5, t5, m5, 2) != 0) {
      std::fprintf(stderr, "cdb_insert_str_tags_meta failed: %s\n", cdb_last_error(db));
      assert(false);
    }
    assert(cdb_append_str_tag_meta(db, "docs", "tags", 3, "ml", 99) == 0);
    assert(cdb_remove_str_tag(db, "docs", "tags", 1, "cpp") == 0);
    execOk(db, "COMMIT;");

    // Uncommitted trailing transaction (must NOT survive recovery)
    execOk(db, "BEGIN;");
    execOk(db, "INSERT INTO docs VALUES (99, 'uncommitted', ['ghost']);");
    execOk(db, "UPDATE docs SET tags APPEND 'phantom' WHERE id = 1;");

    cdb_close(db);
  }

  // Reopen and verify exact recovered state
  {
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);
    execOk(db, ".recover");

    // 'db' + 'fast' -> internal row_id 0 only
    const char *q1[] = {"db", "fast"};
    cdb_result_t r1 = cdb_intersect_str_tags(db, "docs", "tags", q1, 2);
    if (r1.count != 1 || r1.row_ids[0] != 0) {
      std::fprintf(stderr, "r1.count=%zu row0=%u err='%s'\n",
                   r1.count, r1.count ? r1.row_ids[0] : 999999u, cdb_last_error(db));
    }
    assert(r1.count == 1 && r1.row_ids[0] == 0);
    cdb_free_result(&r1);

    // 'ai' + 'ml' -> internal row_ids 3 and 5
    const char *q2[] = {"ai", "ml"};
    cdb_result_t r2 = cdb_intersect_str_tags(db, "docs", "tags", q2, 2);
    assert(r2.count == 2);
    assert(r2.row_ids[0] == 3 && r2.row_ids[1] == 5);
    cdb_free_result(&r2);

    // 'cpp' was removed from row 2
    const char *q3[] = {"cpp"};
    cdb_result_t r3 = cdb_intersect_str_tags(db, "docs", "tags", q3, 1);
    assert(r3.count == 0);
    cdb_free_result(&r3);

    // 'net' was on deleted row 3
    const char *q4[] = {"net"};
    cdb_result_t r4 = cdb_intersect_str_tags(db, "docs", "tags", q4, 1);
    assert(r4.count == 0);
    cdb_free_result(&r4);

    // 'ghost' / 'phantom' were uncommitted
    const char *q5[] = {"ghost"};
    cdb_result_t r5 = cdb_intersect_str_tags(db, "docs", "tags", q5, 1);
    assert(r5.count == 0);
    cdb_free_result(&r5);

    const char *q6[] = {"phantom"};
    cdb_result_t r6 = cdb_intersect_str_tags(db, "docs", "tags", q6, 1);
    assert(r6.count == 0);
    cdb_free_result(&r6);

    // title = 'beta-v2' via cdb_query_json
    char *jres = cdb_query_json(db, "SELECT title FROM docs WHERE id = 2;");
    assert(jres != nullptr);
    assert(std::strstr(jres, "beta-v2") != nullptr);
    cdb_free_string(jres);

    cdb_close(db);
  }

  rmrf(dir);
  std::printf("  PASS\n");
}

static void testConcurrentReadersDuringCheckpoint() {
  std::printf("[Phase 2 Test 2] Non-blocking CoW checkpoint with concurrent readers/writers...\n");
  std::string dir = makeTempDir("cdb_test_p2_ckpt");
  cdb_t *db = cdb_open(dir.c_str());
  assert(db != nullptr);

  execOk(db, "CREATE TABLE items (id INT PRIMARY KEY, tags MULTI INT);");
  for (uint32_t i = 0; i < 2000; ++i) {
    int64_t tags[4] = {1, 2, static_cast<int64_t>(10 + (i % 50)), static_cast<int64_t>(100 + (i % 20))};
    assert(cdb_insert_tags(db, "items", "tags", i, tags, 4) == 0);
  }

  std::atomic<bool> stop{false};
  std::atomic<uint64_t> read_ops{0};
  std::vector<std::thread> readers;
  for (int t = 0; t < 4; ++t) {
    readers.emplace_back([&]() {
      int64_t q[2] = {1, 2};
      while (!stop.load(std::memory_order_relaxed)) {
        cdb_result_t res = cdb_intersect_tags(db, "items", "tags", q, 2);
        assert(res.count >= 2000);
        cdb_free_result(&res);
        read_ops.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  std::thread writer([&]() {
    for (uint32_t i = 2000; i < 2500; ++i) {
      int64_t tags[3] = {1, 2, 777};
      assert(cdb_insert_tags(db, "items", "tags", i, tags, 3) == 0);
      if (i % 50 == 0) {
        std::this_thread::yield();
      }
    }
  });

  // Trigger 5 checkpoints concurrently while readers & writer run
  for (int c = 0; c < 5; ++c) {
    execOk(db, ".checkpoint");
  }

  writer.join();
  stop.store(true, std::memory_order_relaxed);
  for (auto &th : readers)
    th.join();

  assert(read_ops.load() > 0);
  // Final checkpoint so unbatched cdb_insert_tags rows 2000..2499 are durable
  execOk(db, ".checkpoint");
  cdb_close(db);

  // Verify checkpoint + post-checkpoint WAL recovers all 2500 rows
  cdb_t *db2 = cdb_open(dir.c_str());
  assert(db2 != nullptr);
  execOk(db2, ".recover");
  int64_t q[2] = {1, 2};
  cdb_result_t res = cdb_intersect_tags(db2, "items", "tags", q, 2);
  assert(res.count == 2500);
  cdb_free_result(&res);
  cdb_close(db2);

  rmrf(dir);
  std::printf("  PASS (%llu concurrent read ops)\n",
              static_cast<unsigned long long>(read_ops.load()));
}

static void testQueryJsonVsExecJson() {
  std::printf("[Phase 2 Test 3] cdb_query_json vs cdb_exec_json...\n");
  std::string dir = makeTempDir("cdb_test_p2_json");
  cdb_t *db = cdb_open(dir.c_str());
  assert(db != nullptr);

  execOk(db, "CREATE TABLE t (id INT PRIMARY KEY, s STRING, tags MULTI STRING);");
  execOk(db, "INSERT INTO t VALUES (1, 'hello \"world\" test', ['a', 'b']);");

  char *qj = cdb_query_json(db, "SELECT id, s FROM t WHERE tags CONTAINS 'a';");
  assert(qj != nullptr);
  assert(std::strstr(qj, "\"ok\": true") != nullptr);
  assert(std::strstr(qj, "\"matched_row_ids\": [0]") != nullptr);
  assert(std::strstr(qj, "hello \\\"world\\\" test") != nullptr);
  assert(std::strstr(qj, "\"tables\":") == nullptr); // Must NOT dump catalog!
  size_t qj_len = std::strlen(qj);
  cdb_free_string(qj);

  char *ej = cdb_exec_json(db, "SELECT id, s FROM t WHERE tags CONTAINS 'a';", "table");
  assert(ej != nullptr);
  assert(std::strstr(ej, "\"tables\":") != nullptr);
  size_t ej_len = std::strlen(ej);
  assert(qj_len < ej_len);
  cdb_free_string(ej);

  // Error path
  char *err_j = cdb_query_json(db, "SELECT * FROM nonexistent_tbl;");
  assert(err_j != nullptr);
  assert(std::strstr(err_j, "\"ok\": false") != nullptr);
  cdb_free_string(err_j);

  cdb_free_string(nullptr);
  assert(cdb_query_json(nullptr, "SELECT 1;") == nullptr);

  cdb_close(db);
  rmrf(dir);
  std::printf("  PASS (query_json=%zu B vs exec_json=%zu B)\n", qj_len, ej_len);
}

int main() {
  testBinaryWalReplay();
  testConcurrentReadersDuringCheckpoint();
  testQueryJsonVsExecJson();
  std::printf("All Phase 2 tests passed!\n");
  return 0;
}
