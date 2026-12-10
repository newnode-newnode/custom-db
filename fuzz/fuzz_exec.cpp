#include "customdb.h"
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <dirent.h>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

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

struct ExecFuzzEnv {
  std::string dir;
  cdb_t *db{nullptr};
  uint64_t iters{0};

  ExecFuzzEnv() {
    dir = "/tmp/cdb_fuzz_exec_" + std::to_string(::getpid());
    rmrf(dir);
    ::mkdir(dir.c_str(), 0755);
    db = cdb_open(dir.c_str());
    if (db) {
      cdb_set_max_memory(db, 32ULL * 1024ULL * 1024ULL);
      cdb_result_t r = cdb_exec(
          db, "CREATE TABLE ft (id INT PRIMARY KEY, s STRING, tags MULTI INT);");
      cdb_free_result(&r);
    }
  }
  ~ExecFuzzEnv() {
    if (db)
      cdb_close(db);
    rmrf(dir);
  }
};

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
  static ExecFuzzEnv env;
  if (!env.db || size == 0)
    return 0;

  // Bound input length to avoid OOM on giant SQL strings
  size_t len = size > 4096 ? 4096 : size;
  std::string sql(reinterpret_cast<const char *>(data), len);

  cdb_result_t r = cdb_exec(env.db, sql.c_str());
  cdb_free_result(&r);

  char *qj = cdb_query_json(env.db, sql.c_str());
  cdb_free_string(qj);

  env.iters++;
  if ((env.iters % 64) == 0) {
    assert(cdb_verify(env.db) == CDB_OK);
  }
  if ((env.iters % 512) == 0) {
    cdb_reset(env.db, 0);
    cdb_result_t cr = cdb_exec(
        env.db,
        "CREATE TABLE ft (id INT PRIMARY KEY, s STRING, tags MULTI INT);");
    cdb_free_result(&cr);
  }
  return 0;
}
