#include "customdb.h"

#include <cassert>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <string>
#include <unistd.h>

static void exec_ok(cdb_t *db, const char *sql) {
  cdb_result_t r = cdb_exec(db, sql);
  if (cdb_last_error(db) != nullptr) {
    std::cerr << "SQL failed [" << sql << "]: " << cdb_last_error(db)
              << std::endl;
    std::abort();
  }
  cdb_free_result(&r);
}

int main() {
  // 1. C ABI NULL / Boundary Safety
  cdb_free_string(nullptr);
  cdb_free_result(nullptr);
  cdb_close(nullptr);
  assert(cdb_last_error(nullptr) == nullptr);
  assert(cdb_heap_bytes_used(nullptr) == 0);
  assert(cdb_pool_unique_count(nullptr, nullptr, nullptr) == 0);

  std::string dir = "/tmp/cdb_test_rec_" + std::to_string(getpid());
  cdb_t *db = cdb_open(dir.c_str());
  assert(db != nullptr);

  // 2. JSON Bridge Fidelity: escaped quotes, backslashes, UTF-8, empty, large
  exec_ok(db, "CREATE TABLE docs (id INT PRIMARY KEY, body STRING, tags MULTI STRING);");
  exec_ok(db, "INSERT INTO docs VALUES (1, \"hello \\\"world\\\" \\\\ path\", [\"café\", \"🚀\"]);");
  exec_ok(db, "INSERT INTO docs VALUES (2, \"\", [\"empty\"]);");
  {
    std::string large(4096, 'x');
    std::string sql = "INSERT INTO docs VALUES (3, \"" + large + "\", [\"big\"]);";
    exec_ok(db, sql.c_str());
  }

  char *json = cdb_exec_json(db, "SELECT * FROM docs;", "json");
  assert(json != nullptr);
  std::string jstr(json);
  assert(jstr.find("\"ok\": true") != std::string::npos);
  assert(jstr.find("café") != std::string::npos);
  assert(jstr.find("🚀") != std::string::npos);
  assert(jstr.find("\\\"world\\\"") != std::string::npos);
  cdb_free_string(json);

  // Malformed SQL error handling via JSON bridge
  char *bad_json = cdb_exec_json(db, "SELEC BROKEN SYNTAX;", nullptr);
  assert(bad_json != nullptr);
  assert(std::string(bad_json).find("\"ok\": false") != std::string::npos);
  cdb_free_string(bad_json);

  // 3. Checkpoint + Post-Checkpoint Committed WAL + Uncommitted Tx + Torn Tail
  exec_ok(db, ".checkpoint");

  // Post-checkpoint committed transaction
  exec_ok(db, "BEGIN;");
  exec_ok(db, "INSERT INTO docs VALUES (4, \"post_ckpt_committed\", [\"wal_ok\"]);");
  exec_ok(db, "UPDATE docs SET tags APPEND \"wal_tag\" WHERE id = 1;");
  exec_ok(db, "COMMIT;");

  // Post-checkpoint uncommitted transaction (must NOT survive crash recovery)
  exec_ok(db, "BEGIN;");
  exec_ok(db, "INSERT INTO docs VALUES (5, \"uncommitted_should_vanish\", [\"ghost\"]);");
  // Simulate crash without COMMIT by closing and corrupting trailing WAL bytes
  cdb_close(db);

  {
    std::string wal_path = dir + "/db.wal";
    FILE *wf = std::fopen(wal_path.c_str(), "ab");
    assert(wf != nullptr);
    const char torn_bytes[] = "\xFF\x00\xDE\xAD\xBE\xEF\x12\x34\x56";
    std::fwrite(torn_bytes, 1, sizeof(torn_bytes) - 1, wf);
    std::fclose(wf);
  }

  // Reopen & .recover
  cdb_t *db2 = cdb_open(dir.c_str());
  assert(db2 != nullptr);
  exec_ok(db2, ".recover");

  // Verify pre-checkpoint rows survived
  {
    const char *q = "café";
    cdb_result_t r = cdb_intersect_str_tags(db2, "docs", "tags", &q, 1);
    assert(r.count == 1 && r.row_ids[0] == 0);
    cdb_free_result(&r);
  }
  // Verify post-checkpoint committed INSERT & UPDATE survived
  {
    const char *q = "wal_ok";
    cdb_result_t r = cdb_intersect_str_tags(db2, "docs", "tags", &q, 1);
    assert(r.count == 1);
    cdb_free_result(&r);
  }
  {
    const char *q = "wal_tag";
    cdb_result_t r = cdb_intersect_str_tags(db2, "docs", "tags", &q, 1);
    assert(r.count == 1 && r.row_ids[0] == 0);
    cdb_free_result(&r);
  }
  // Verify uncommitted transaction was discarded
  {
    const char *q = "ghost";
    cdb_result_t r = cdb_intersect_str_tags(db2, "docs", "tags", &q, 1);
    assert(r.count == 0 && r.row_ids == nullptr);
    cdb_free_result(&r);
  }

  cdb_close(db2);
  std::cout << "Crash-recovery & JSON boundary tests passed!" << std::endl;
  return 0;
}
