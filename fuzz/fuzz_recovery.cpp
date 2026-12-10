#include "customdb.h"
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <dirent.h>
#include <fcntl.h>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

static void writeBytes(const std::string &path, const uint8_t *data,
                       size_t len) {
  int fd = ::open(path.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  if (fd >= 0) {
    size_t off = 0;
    while (off < len) {
      ssize_t w = ::write(fd, data + off, len - off);
      if (w <= 0)
        break;
      off += static_cast<size_t>(w);
    }
    ::close(fd);
  }
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
  static std::string dir = []() {
    std::string d = "/tmp/cdb_fuzz_rec_" + std::to_string(::getpid());
    ::mkdir(d.c_str(), 0755);
    return d;
  }();

  if (size < 2)
    return 0;

  // Split fuzz input into db.ckpt and db.wal
  size_t split = static_cast<size_t>(data[0]) % size;
  if (split == 0)
    split = 1;
  writeBytes(dir + "/db.ckpt", data + 1, split - 1);
  writeBytes(dir + "/db.wal", data + split, size - split);

  cdb_t *db = cdb_open(dir.c_str());
  if (db) {
    cdb_set_max_memory(db, 32ULL * 1024ULL * 1024ULL);
    cdb_result_t r = cdb_exec(db, ".recover");
    cdb_free_result(&r);
    const char *err = cdb_last_error(db);
    if (!err || err[0] == '\0') {
      assert(cdb_verify(db) == CDB_OK);
    }
    cdb_close(db);
  }
  ::unlink((dir + "/db.ckpt").c_str());
  ::unlink((dir + "/db.wal").c_str());
  ::unlink((dir + "/LOCK").c_str());
  return 0;
}
