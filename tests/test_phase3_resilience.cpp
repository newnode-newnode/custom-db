#include "customdb.h"
#include <cassert>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <random>
#include <string>
#include <sys/stat.h>
#include <sys/wait.h>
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
  std::string dir =
      std::string("/tmp/") + prefix + "_" + std::to_string(::getpid());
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

static void testMemoryCapAndNomem() {
  std::printf("[Phase 3 Test 1] max_memory_bytes & CDB_ERR_NOMEM atomicity...\n");
  std::string dir = makeTempDir("cdb_test_p3_nomem");
  cdb_t *db = cdb_open(dir.c_str());
  assert(db != nullptr);
  assert(cdb_get_max_memory(db) == 0); // Default unlimited

  execOk(db, "CREATE TABLE memt (id INT PRIMARY KEY, tags MULTI INT);");
  for (uint32_t i = 0; i < 100; ++i) {
    int64_t tags[4] = {1, 2, static_cast<int64_t>(i + 10),
                       static_cast<int64_t>(i + 1000)};
    assert(cdb_insert_tags(db, "memt", "tags", i, tags, 4) == CDB_OK);
  }
  assert(cdb_verify(db) == CDB_OK);

  size_t base_heap = cdb_heap_bytes_used(db);
  // Tight cap: allow only +4 KB more before hitting CDB_ERR_NOMEM
  cdb_set_max_memory(db, base_heap + 4096);
  assert(cdb_get_max_memory(db) == base_heap + 4096);

  bool hit_nomem_capi = false;
  for (uint32_t i = 100; i < 5000; ++i) {
    int64_t tags[8] = {
        static_cast<int64_t>(i * 10 + 1), static_cast<int64_t>(i * 10 + 2),
        static_cast<int64_t>(i * 10 + 3), static_cast<int64_t>(i * 10 + 4),
        static_cast<int64_t>(i * 10 + 5), static_cast<int64_t>(i * 10 + 6),
        static_cast<int64_t>(i * 10 + 7), static_cast<int64_t>(i * 10 + 8)};
    int rc = cdb_insert_tags(db, "memt", "tags", i, tags, 8);
    if (rc == CDB_ERR_NOMEM) {
      const char *err = cdb_last_error(db);
      assert(err != nullptr && std::strstr(err, "CDB_ERR_NOMEM") != nullptr);
      hit_nomem_capi = true;
      break;
    }
    assert(rc == CDB_OK);
  }
  assert(hit_nomem_capi);

  // Also trigger CDB_ERR_NOMEM on SQL INSERT (set tight cap <= 100 B above current usage)
  cdb_set_max_memory(db, cdb_heap_bytes_used(db) + 100);
  char *sql_nomem = cdb_query_json(
      db, "INSERT INTO memt VALUES (999999, [90001, 90002, 90003, 90004, "
          "90005, 90006]);");
  assert(sql_nomem != nullptr);
  assert(std::strstr(sql_nomem, "\"ok\": false") != nullptr);
  assert(std::strstr(sql_nomem, "CDB_ERR_NOMEM") != nullptr);
  cdb_free_string(sql_nomem);

  // Invariants MUST still hold 100% after OOM failures!
  assert(cdb_verify(db) == CDB_OK);

  // Lift limit and verify normal inserts & .check succeed
  cdb_set_max_memory(db, 0);
  int64_t ok_tags[2] = {77777, 88888};
  assert(cdb_insert_tags(db, "memt", "tags", 8888, ok_tags, 2) == CDB_OK);
  char *chk = cdb_query_json(db, ".check");
  assert(chk != nullptr);
  assert(std::strstr(chk, "\"ok\": true") != nullptr);
  assert(std::strstr(chk, "OK: verified") != nullptr);
  cdb_free_string(chk);
  assert(cdb_verify(db) == CDB_OK);

  cdb_close(db);
  rmrf(dir);
  std::printf("  PASS\n");
}

static void testBinaryWalParityWithMetaAndEmpty() {
  std::printf("[Phase 3 Test 2] Binary WAL parity (META, empty/deleted sets, .check)...\n");
  std::string dir = makeTempDir("cdb_test_p3_parity");

  {
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);
    execOk(db, "CREATE TABLE ev (id INT PRIMARY KEY, tags MULTI STRING);");
    execOk(db, "INSERT INTO ev VALUES (1, []);");
    execOk(db, "INSERT INTO ev VALUES (2, ['alpha', 'beta']);");
    execOk(db, ".checkpoint");

    // Post-checkpoint binary WAL: APPEND with META, REMOVE, DELETE, and empty
    execOk(db, "UPDATE ev SET tags APPEND 'hot' META 500 WHERE id = 1;");
    execOk(db, "UPDATE ev SET tags APPEND 'hot' META 100 WHERE id = 2;");
    execOk(db, "UPDATE ev SET tags REMOVE 'beta' WHERE id = 2;");
    execOk(db, "INSERT INTO ev VALUES (3, []);");
    execOk(db, "INSERT INTO ev VALUES (4, ['temp']);");
    execOk(db, "DELETE FROM ev WHERE id = 4;");

    // Transactional C ABI with meta
    execOk(db, "BEGIN;");
    const char *t5[] = {"hot", "cold"};
    uint64_t m5[] = {900, 50};
    assert(cdb_insert_str_tags_meta(db, "ev", "tags", 5, t5, m5, 2) == CDB_OK);
    execOk(db, "COMMIT;");

    assert(cdb_verify(db) == CDB_OK);
    cdb_close(db);
  }

  {
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);
    execOk(db, ".recover");
    assert(cdb_verify(db) == CDB_OK);

    // META >= 500 should match internal row_id 0 (id=1, meta=500) and row_id 5 (meta=900)
    cdb_result_t r_meta = cdb_exec(
        db, "SELECT id FROM ev WHERE tags CONTAINS 'hot' META >= 500;");
    assert(r_meta.count == 2);
    assert(r_meta.row_ids[0] == 0 && r_meta.row_ids[1] == 5);
    cdb_free_result(&r_meta);

    // Deleted row 4's 'temp' and removed 'beta' must be absent
    const char *q_temp[] = {"temp"};
    cdb_result_t rt = cdb_intersect_str_tags(db, "ev", "tags", q_temp, 1);
    assert(rt.count == 0);
    cdb_free_result(&rt);

    const char *q_beta[] = {"beta"};
    cdb_result_t rb = cdb_intersect_str_tags(db, "ev", "tags", q_beta, 1);
    assert(rb.count == 0);
    cdb_free_result(&rb);

    cdb_close(db);
  }

  rmrf(dir);
  std::printf("  PASS\n");
}

static void testSigkillCrashHarness() {
  std::printf("[Phase 3 Test 3] SIGKILL crash harness + recovery + cdb_verify...\n");
  std::string dir = makeTempDir("cdb_test_p3_sigkill");

  // Seed initial table + checkpoint
  {
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);
    execOk(db, "CREATE TABLE crash_t (id INT PRIMARY KEY, tags MULTI INT);");
    execOk(db, ".checkpoint");
    cdb_close(db);
  }

  std::mt19937 rng(42);
  for (int iter = 0; iter < 5; ++iter) {
    pid_t pid = ::fork();
    assert(pid >= 0);
    if (pid == 0) {
      // Child process: recover existing state, then mutate + checkpoint in loop until SIGKILL
      cdb_t *db = cdb_open(dir.c_str());
      if (!db)
        ::_exit(2);
      cdb_result_t rec = cdb_exec(db, ".recover");
      cdb_free_result(&rec);

      uint32_t base = static_cast<uint32_t>(iter * 10000);
      for (uint32_t step = 0; step < 5000; ++step) {
        uint32_t rid = base + step;
        int64_t tags[3] = {1, static_cast<int64_t>(10 + (step % 7)),
                           static_cast<int64_t>(100 + (step % 13))};
        cdb_result_t b = cdb_exec(db, "BEGIN;");
        cdb_free_result(&b);
        cdb_insert_tags(db, "crash_t", "tags", rid, tags, 3);
        if (step % 4 == 0) {
          cdb_append_tag(db, "crash_t", "tags", rid, 999);
        }
        cdb_result_t c = cdb_exec(db, "COMMIT;");
        cdb_free_result(&c);

        if (step > 0 && step % 80 == 0) {
          cdb_result_t ck = cdb_exec(db, ".checkpoint");
          cdb_free_result(&ck);
        }
      }
      ::_exit(0);
    }

    // Parent: let child run 15-40 ms, then abruptly SIGKILL it
    useconds_t delay_us = 15000 + (rng() % 25000);
    ::usleep(delay_us);
    ::kill(pid, SIGKILL);
    int status = 0;
    ::waitpid(pid, &status, 0);

    // Reopen, recover, and verify all invariants!
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);
    execOk(db, ".recover");
    if (cdb_verify(db) != CDB_OK) {
      std::fprintf(stderr, "cdb_verify failed after SIGKILL iter %d: %s\n",
                   iter, cdb_last_error(db));
      assert(false);
    }
    cdb_close(db);
  }

  rmrf(dir);
  std::printf("  PASS (5 SIGKILL cycles recovered & verified)\n");
}

static void testDeletedRowIdReplayAndOverwriteIdempotency() {
  std::printf("[Phase 3 Test 4] Deleted row_id recycle & idempotent WAL replay...\n");
  std::string dir = makeTempDir("cdb_test_p3_del_replay");

  {
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);
    execOk(db, "CREATE TABLE rec_t (id INT PRIMARY KEY, tags MULTI INT);");
    execOk(db, "INSERT INTO rec_t VALUES (1, [10, 20]);");
    execOk(db, "INSERT INTO rec_t VALUES (2, [20, 30]);");
    execOk(db, "DELETE FROM rec_t WHERE id = 1;");
    execOk(db, ".checkpoint");

    // Post-checkpoint: re-insert into recycled row_id 0, plus overwrite via C ABI
    execOk(db, "INSERT INTO rec_t VALUES (3, [40, 50]);");
    execOk(db, "BEGIN;");
    int64_t ow_tags[2] = {60, 70};
    assert(cdb_insert_tags(db, "rec_t", "tags", 0, ow_tags, 2) == CDB_OK);
    execOk(db, "COMMIT;");
    assert(cdb_verify(db) == CDB_OK);
    cdb_close(db);
  }

  {
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);
    execOk(db, ".recover");
    assert(cdb_verify(db) == CDB_OK);

    int64_t q_old = 40;
    cdb_result_t ro = cdb_intersect_tags(db, "rec_t", "tags", &q_old, 1);
    assert(ro.count == 0);
    cdb_free_result(&ro);

    int64_t q_new = 60;
    cdb_result_t rn = cdb_intersect_tags(db, "rec_t", "tags", &q_new, 1);
    assert(rn.count == 1 && rn.row_ids[0] == 0);
    cdb_free_result(&rn);
    cdb_close(db);
  }

  rmrf(dir);
  std::printf("  PASS\n");
}

int main() {
  testMemoryCapAndNomem();
  testBinaryWalParityWithMetaAndEmpty();
  testSigkillCrashHarness();
  testDeletedRowIdReplayAndOverwriteIdempotency();
  std::printf("All Phase 3 resilience tests passed!\n");
  return 0;
}
