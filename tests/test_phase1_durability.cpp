#include "customdb.h"

#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <spawn.h>
#include <string>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static int spawn_self(const char *exe, const char *mode, const char *dir) {
  char *const argv_child[] = {const_cast<char *>(exe),
                              const_cast<char *>(mode),
                              const_cast<char *>(dir), nullptr};
  // Pass empty env so macOS MallocStackLogging / leaks does not attach to child
  char *const env_clean[] = {nullptr};
  pid_t pid = 0;
  int rc = ::posix_spawn(&pid, exe, nullptr, nullptr, argv_child, env_clean);
  assert(rc == 0);
  int status = 0;
  ::waitpid(pid, &status, 0);
  assert(WIFEXITED(status));
  return WEXITSTATUS(status);
}

static void exec_ok(cdb_t *db, const char *sql) {
  cdb_result_t r = cdb_exec(db, sql);
  if (cdb_last_error(db) != nullptr) {
    std::cerr << "Unexpected error [" << sql << "]: " << cdb_last_error(db)
              << std::endl;
    std::abort();
  }
  cdb_free_result(&r);
}

static size_t file_size(const std::string &path) {
  struct stat st {};
  if (::stat(path.c_str(), &st) != 0)
    return 0;
  return static_cast<size_t>(st.st_size);
}

static bool file_exists(const std::string &path) {
  struct stat st {};
  return ::stat(path.c_str(), &st) == 0;
}

int main(int argc, char **argv) {
  if (argc == 3 && std::strcmp(argv[1], "--child-locked") == 0) {
    cdb_t *db_child = cdb_open(argv[2]);
    assert(db_child == nullptr);
    const char *err = cdb_last_error(nullptr);
    assert(err != nullptr && std::strstr(err, "locked") != nullptr);
    return 0;
  }
  if (argc == 3 && std::strcmp(argv[1], "--child-unlocked") == 0) {
    cdb_t *db_child2 = cdb_open(argv[2]);
    assert(db_child2 != nullptr);
    cdb_close(db_child2);
    return 0;
  }

  std::string dir = "/tmp/cdb_test_p1_" + std::to_string(getpid());

  // 1. Multi-process flock exclusion (posix_spawn child test)
  {
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);

    assert(spawn_self(argv[0], "--child-locked", dir.c_str()) == 0);

    cdb_close(db);

    // Once parent closes, a second process can acquire the lock
    assert(spawn_self(argv[0], "--child-unlocked", dir.c_str()) == 0);
  }

  // 2. Atomic checkpoint rotation & stale db.ckpt.tmp cleanup
  {
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);
    exec_ok(db,
            "CREATE TABLE items (id INT PRIMARY KEY, tags MULTI STRING);");
    for (int i = 0; i < 20; ++i) {
      std::string sql = "INSERT INTO items VALUES (" + std::to_string(i) +
                        ", [\"base_" + std::to_string(i) + "\"]);";
      exec_ok(db, sql.c_str());
    }
    size_t wal_before = file_size(dir + "/db.wal");
    exec_ok(db, ".checkpoint");
    size_t wal_after = file_size(dir + "/db.wal");
    assert(wal_after < wal_before);
    assert(file_exists(dir + "/db.ckpt"));
    assert(!file_exists(dir + "/db.ckpt.tmp"));

    // Create a stale db.ckpt.tmp and verify startup cleans it up
    {
      FILE *tf = std::fopen((dir + "/db.ckpt.tmp").c_str(), "wb");
      assert(tf != nullptr);
      std::fwrite("STALE", 1, 5, tf);
      std::fclose(tf);
    }
    cdb_close(db);

    cdb_t *db2 = cdb_open(dir.c_str());
    assert(db2 != nullptr);
    assert(!file_exists(dir + "/db.ckpt.tmp"));
    exec_ok(db2, ".recover");
    const char *q = "base_0";
    cdb_result_t r = cdb_intersect_str_tags(db2, "items", "tags", &q, 1);
    assert(r.count == 1);
    cdb_free_result(&r);
    cdb_close(db2);
  }

  // 3. EOF tail truncation (partial header) -> succeeds & truncates db.wal
  {
    cdb_t *db = cdb_open(dir.c_str());
    assert(db != nullptr);
    exec_ok(db, ".recover");
    exec_ok(db, "INSERT INTO items VALUES (100, [\"eof_ok\"]);");
    cdb_close(db);

    size_t valid_sz = file_size(dir + "/db.wal");
    {
      FILE *wf = std::fopen((dir + "/db.wal").c_str(), "ab");
      assert(wf != nullptr);
      const char partial[5] = {0x43, 0x44, 0x42, 0x57, 0x01};
      std::fwrite(partial, 1, sizeof(partial), wf);
      std::fclose(wf);
    }
    assert(file_size(dir + "/db.wal") == valid_sz + 5);

    cdb_t *db2 = cdb_open(dir.c_str());
    assert(db2 != nullptr);
    exec_ok(db2, ".recover");
    assert(file_size(dir + "/db.wal") == valid_sz);
    const char *q = "eof_ok";
    cdb_result_t r = cdb_intersect_str_tags(db2, "items", "tags", &q, 1);
    assert(r.count == 1);
    cdb_free_result(&r);
    cdb_close(db2);
  }

  // 4. Mid-log corruption (bad byte followed by valid frame) -> MUST FAIL
  {
    std::string dir_mid = "/tmp/cdb_test_p1_mid_" + std::to_string(getpid());
    cdb_t *db = cdb_open(dir_mid.c_str());
    assert(db != nullptr);
    exec_ok(db, "CREATE TABLE m (id INT PRIMARY KEY, tags MULTI STRING);");
    exec_ok(db, ".checkpoint");
    size_t off1 = file_size(dir_mid + "/db.wal");
    exec_ok(db, "INSERT INTO m VALUES (1, [\"first_frame\"]);");
    size_t off2 = file_size(dir_mid + "/db.wal");
    exec_ok(db, "INSERT INTO m VALUES (2, [\"second_frame\"]);");
    cdb_close(db);
    assert(off2 > off1);

    // Flip a byte near the end of the first post-checkpoint frame (payload)
    {
      std::fstream wf(dir_mid + "/db.wal",
                      std::ios::in | std::ios::out | std::ios::binary);
      assert(wf.is_open());
      wf.seekp(static_cast<std::streamoff>(off2 - 2));
      char b = 0;
      wf.seekg(static_cast<std::streamoff>(off2 - 2));
      wf.get(b);
      b ^= 0x55;
      wf.seekp(static_cast<std::streamoff>(off2 - 2));
      wf.put(b);
    }

    cdb_t *db2 = cdb_open(dir_mid.c_str());
    assert(db2 != nullptr);
    cdb_result_t r = cdb_exec(db2, ".recover");
    const char *err = cdb_last_error(db2);
    assert(err != nullptr && std::strstr(err, "mid-log") != nullptr);
    cdb_free_result(&r);
    cdb_close(db2);
  }

  // 5. Checkpoint format version mismatch rejection
  {
    std::string dir_ver = "/tmp/cdb_test_p1_ver_" + std::to_string(getpid());
    cdb_t *db = cdb_open(dir_ver.c_str());
    assert(db != nullptr);
    exec_ok(db, "CREATE TABLE v (id INT PRIMARY KEY);");
    exec_ok(db, ".checkpoint");
    cdb_close(db);

    {
      std::fstream cf(dir_ver + "/db.ckpt",
                      std::ios::in | std::ios::out | std::ios::binary);
      assert(cf.is_open());
      uint32_t bad_ver = 99;
      cf.seekp(4); // right after 4-byte "CDBC" magic
      cf.write(reinterpret_cast<const char *>(&bad_ver), sizeof(bad_ver));
    }

    cdb_t *db2 = cdb_open(dir_ver.c_str());
    assert(db2 != nullptr);
    cdb_result_t r = cdb_exec(db2, ".recover");
    const char *err = cdb_last_error(db2);
    assert(err != nullptr && std::strstr(err, "version") != nullptr);
    cdb_free_result(&r);
    cdb_close(db2);
  }

  std::cout << "Phase 1 durability & locking hardening tests passed!"
            << std::endl;
  return 0;
}
