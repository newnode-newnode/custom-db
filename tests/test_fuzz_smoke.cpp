#include "customdb.h"
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <dirent.h>
#include <fcntl.h>
#include <random>
#include <string>
#include <sys/stat.h>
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

static void writeFileBytes(const std::string &path,
                           const std::vector<uint8_t> &buf) {
  int fd = ::open(path.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  if (fd >= 0) {
    size_t off = 0;
    while (off < buf.size()) {
      ssize_t w = ::write(fd, buf.data() + off, buf.size() - off);
      if (w <= 0)
        break;
      off += static_cast<size_t>(w);
    }
    ::close(fd);
  }
}

static std::vector<uint8_t> readFileBytes(const std::string &path) {
  std::vector<uint8_t> out;
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0)
    return out;
  uint8_t tmp[4096];
  ssize_t n;
  while ((n = ::read(fd, tmp, sizeof(tmp))) > 0) {
    out.insert(out.end(), tmp, tmp + n);
  }
  ::close(fd);
  return out;
}

static void runExecFuzzSmoke() {
  std::printf("[Fuzz Smoke 1] Mutated SQL & arbitrary byte inputs...\n");
  std::string dir = makeTempDir("cdb_fuzz_smoke_exec");
  cdb_t *db = cdb_open(dir.c_str());
  assert(db != nullptr);
  cdb_set_max_memory(db, 16ULL * 1024ULL * 1024ULL);

  cdb_result_t init = cdb_exec(
      db, "CREATE TABLE ft (id INT PRIMARY KEY, s STRING, tags MULTI INT);");
  cdb_free_result(&init);

  const std::vector<std::string> corpus = {
      "INSERT INTO ft VALUES (1, 'ok', [1, 2, 3]);",
      "SELECT * FROM ft WHERE tags CONTAINS 2;",
      "UPDATE ft SET tags APPEND 99 META 42 WHERE id = 1;",
      "UPDATE ft SET tags REMOVE 2 WHERE id = 1;",
      "DELETE FROM ft WHERE id = 1;",
      "BEGIN; INSERT INTO ft VALUES (2, 'tx', [7]); COMMIT;",
      "BEGIN; INSERT INTO ft VALUES (3, 'rb', [8]); ROLLBACK;",
      ".check",
      ".stats",
      ".tables",
      "SELECT ((( FROM WHERE ;;; ''' \"\"\" []",
      "INSERT INTO ft VALUES (-1, NULL, []);",
  };

  std::mt19937 rng(1337);
  for (int iter = 0; iter < 500; ++iter) {
    std::string sql;
    if (iter < static_cast<int>(corpus.size())) {
      sql = corpus[iter];
    } else if (iter % 3 == 0) {
      // Mutate a corpus entry
      sql = corpus[rng() % corpus.size()];
      size_t mutations = 1 + (rng() % 5);
      for (size_t m = 0; m < mutations && !sql.empty(); ++m) {
        size_t pos = rng() % sql.size();
        int kind = rng() % 3;
        if (kind == 0) {
          sql[pos] = static_cast<char>(rng() % 128);
        } else if (kind == 1 && sql.size() < 512) {
          sql.insert(pos, 1, static_cast<char>(rng() % 128));
        } else if (sql.size() > 1) {
          sql.erase(pos, 1);
        }
      }
    } else {
      // Pure random bytes (including NUL-free control chars, quotes, brackets)
      size_t len = 1 + (rng() % 128);
      sql.resize(len);
      for (size_t i = 0; i < len; ++i) {
        char c = static_cast<char>(1 + (rng() % 126));
        sql[i] = c;
      }
    }

    cdb_result_t r = cdb_exec(db, sql.c_str());
    cdb_free_result(&r);
    char *qj = cdb_query_json(db, sql.c_str());
    cdb_free_string(qj);

    if ((iter % 50) == 0) {
      assert(cdb_verify(db) == CDB_OK);
    }
  }
  assert(cdb_verify(db) == CDB_OK);

  cdb_close(db);
  rmrf(dir);
  std::printf("  PASS (500 mutated/random SQL fuzz iterations)\n");
}

static void runRecoveryFuzzSmoke() {
  std::printf("[Fuzz Smoke 2] Malformed/truncated/corrupted db.ckpt & db.wal...\n");
  std::string seed_dir = makeTempDir("cdb_fuzz_smoke_seed");
  {
    cdb_t *db = cdb_open(seed_dir.c_str());
    assert(db != nullptr);
    cdb_result_t r1 = cdb_exec(
        db, "CREATE TABLE t (id INT PRIMARY KEY, tags MULTI INT);");
    cdb_free_result(&r1);
    cdb_result_t r2 =
        cdb_exec(db, "INSERT INTO t VALUES (1, [10, 20, 30]);");
    cdb_free_result(&r2);
    cdb_result_t r3 = cdb_exec(db, ".checkpoint");
    cdb_free_result(&r3);
    cdb_result_t r4 = cdb_exec(db, "INSERT INTO t VALUES (2, [40, 50]);");
    cdb_free_result(&r4);
    cdb_close(db);
  }

  std::vector<uint8_t> valid_ckpt = readFileBytes(seed_dir + "/db.ckpt");
  std::vector<uint8_t> valid_wal = readFileBytes(seed_dir + "/db.wal");
  assert(!valid_ckpt.empty() && !valid_wal.empty());
  rmrf(seed_dir);

  std::string fuzz_dir = makeTempDir("cdb_fuzz_smoke_rec");
  std::mt19937 rng(7331);
  for (int iter = 0; iter < 250; ++iter) {
    std::vector<uint8_t> ckpt = valid_ckpt;
    std::vector<uint8_t> wal = valid_wal;

    int mode = iter % 4;
    if (mode == 0 && ckpt.size() > 8) {
      // Truncate checkpoint at random offset
      ckpt.resize(rng() % ckpt.size());
    } else if (mode == 1 && !ckpt.empty()) {
      // Flip random bytes in checkpoint
      for (int f = 0; f < 3; ++f) {
        ckpt[rng() % ckpt.size()] ^= static_cast<uint8_t>(1 + (rng() % 255));
      }
    } else if (mode == 2 && !wal.empty()) {
      // Truncate or corrupt WAL
      if (rng() % 2 == 0) {
        wal.resize(rng() % wal.size());
      } else {
        for (int f = 0; f < 3; ++f) {
          wal[rng() % wal.size()] ^= static_cast<uint8_t>(1 + (rng() % 255));
        }
      }
    } else {
      // Completely random bytes
      ckpt.resize(rng() % 256);
      for (auto &b : ckpt)
        b = static_cast<uint8_t>(rng() & 0xFF);
      wal.resize(rng() % 256);
      for (auto &b : wal)
        b = static_cast<uint8_t>(rng() & 0xFF);
    }

    writeFileBytes(fuzz_dir + "/db.ckpt", ckpt);
    writeFileBytes(fuzz_dir + "/db.wal", wal);

    cdb_t *db = cdb_open(fuzz_dir.c_str());
    if (db) {
      cdb_set_max_memory(db, 16ULL * 1024ULL * 1024ULL);
      cdb_result_t r = cdb_exec(db, ".recover");
      cdb_free_result(&r);
      const char *err = cdb_last_error(db);
      if (!err || err[0] == '\0') {
        assert(cdb_verify(db) == CDB_OK);
      }
      cdb_close(db);
    }
  }

  rmrf(fuzz_dir);
  std::printf("  PASS (250 malformed/corrupt binary recovery iterations)\n");
}

int main() {
  runExecFuzzSmoke();
  runRecoveryFuzzSmoke();
  std::printf("All fuzz smoke tests passed!\n");
  return 0;
}
