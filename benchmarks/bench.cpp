#include "customdb.h"
#include <sqlite3.h>

#if __has_include(<duckdb.hpp>)
#include <duckdb.hpp>
#define HAS_DUCKDB 1
#else
#define HAS_DUCKDB 0
#endif

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <random>
#include <sstream>
#include <string>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#include <unordered_set>
#include <vector>

#ifdef __APPLE__
#include <mach/mach.h>
#endif

struct BenchResult {
  double peak_rss_mb{0.0};
  double p50_us{0.0};
  double p95_us{0.0};
  double p99_us{0.0};
  double mut_ops_sec{0.0};
  double mut_p99_us{0.0};
  double recovery_ms{0.0};
  uint64_t query_checksum{0};
};

static double getPeakRssMB() {
#ifdef __APPLE__
  struct rusage ru {};
  if (getrusage(RUSAGE_SELF, &ru) == 0 && ru.ru_maxrss > 0) {
    return static_cast<double>(ru.ru_maxrss) / (1024.0 * 1024.0);
  }
  mach_task_basic_info_data_t info{};
  mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
  if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO,
                reinterpret_cast<task_info_t>(&info), &count) == KERN_SUCCESS) {
    return static_cast<double>(info.resident_size) / (1024.0 * 1024.0);
  }
  return 0.0;
#else
  std::ifstream ifs("/proc/self/status");
  std::string line;
  double hwm_kb = 0.0, rss_kb = 0.0;
  while (std::getline(ifs, line)) {
    if (line.rfind("VmHWM:", 0) == 0) {
      hwm_kb = std::stod(line.substr(6));
    } else if (line.rfind("VmRSS:", 0) == 0) {
      rss_kb = std::stod(line.substr(6));
    }
  }
  return (hwm_kb > 0.0 ? hwm_kb : rss_kb) / 1024.0;
#endif
}

static double percentile(std::vector<double> &v, double p) {
  if (v.empty())
    return 0.0;
  std::sort(v.begin(), v.end());
  size_t idx = static_cast<size_t>(p * static_cast<double>(v.size() - 1));
  return v[idx];
}

struct Dataset {
  uint32_t num_rows{1000000};
  static constexpr size_t NUM_UNIQUE_TAGS = 10000;
  static constexpr size_t NUM_QUERIES = 10000;
  static constexpr size_t NUM_MUTATIONS = 100000;

  std::vector<std::string> vocab;
  std::vector<std::vector<uint16_t>> row_tags;
  std::vector<std::array<uint16_t, 3>> queries;

  void generate(uint32_t n_rows) {
    num_rows = n_rows;
    std::mt19937_64 rng(20261209ULL);

    // 10,000 unique strings of 32-64 bytes
    vocab.resize(NUM_UNIQUE_TAGS);
    for (size_t i = 0; i < NUM_UNIQUE_TAGS; ++i) {
      size_t len = 32 + (rng() % 33); // 32..64 bytes
      std::string s = "tag_" + std::to_string(i) + "_";
      while (s.size() < len) {
        s.push_back(static_cast<char>('a' + ((i + s.size()) % 26)));
      }
      vocab[i] = std::move(s);
    }

    // Zipfian CDF (alpha = 1.1)
    std::vector<double> cdf(NUM_UNIQUE_TAGS);
    double sum = 0.0;
    for (size_t i = 0; i < NUM_UNIQUE_TAGS; ++i) {
      sum += 1.0 / std::pow(static_cast<double>(i + 1), 1.1);
      cdf[i] = sum;
    }
    for (double &x : cdf)
      x /= sum;

    auto sample_zipf = [&]() -> uint16_t {
      double u =
          static_cast<double>(rng() & 0xFFFFFFFFULL) / 4294967296.0;
      auto it = std::lower_bound(cdf.begin(), cdf.end(), u);
      size_t idx = static_cast<size_t>(it - cdf.begin());
      if (idx >= NUM_UNIQUE_TAGS)
        idx = NUM_UNIQUE_TAGS - 1;
      return static_cast<uint16_t>(idx);
    };

    // 8 to 24 unique tags per item
    row_tags.resize(num_rows);
    std::vector<uint16_t> tmp;
    tmp.reserve(24);
    for (uint32_t r = 0; r < num_rows; ++r) {
      size_t k = 8 + (rng() % 17); // 8..24
      tmp.clear();
      while (tmp.size() < k) {
        uint16_t t = sample_zipf();
        if (std::find(tmp.begin(), tmp.end(), t) == tmp.end()) {
          tmp.push_back(t);
        }
      }
      row_tags[r] = tmp;
    }

    // 10,000 3-way queries: 1 rare Zipfian tag [5000..9999] + 2 frequent [0..49]
    queries.resize(NUM_QUERIES);
    for (size_t q = 0; q < NUM_QUERIES; ++q) {
      uint16_t rare = static_cast<uint16_t>(5000 + (rng() % 5000));
      uint16_t f1 = static_cast<uint16_t>(rng() % 50);
      uint16_t f2 = static_cast<uint16_t>(rng() % 50);
      while (f2 == f1) {
        f2 = static_cast<uint16_t>(rng() % 50);
      }
      queries[q] = {rare, f1, f2};
    }
  }
};

static BenchResult runCustomDB(const Dataset &ds) {
  BenchResult res{};
  std::string dir = "/tmp/cdb_bench_custom_" + std::to_string(getpid());
  cdb_t *db = cdb_open(dir.c_str());
  assert(db != nullptr);

  {
    cdb_result_t r = cdb_exec(
        db, "CREATE TABLE items (id INT PRIMARY KEY, tags MULTI STRING);");
    assert(cdb_last_error(db) == nullptr);
    cdb_free_result(&r);
  }

  std::vector<const char *> ptrs(24);
  std::vector<uint64_t> metas(24);
  for (uint32_t r = 0; r < ds.num_rows; ++r) {
    const auto &tags = ds.row_tags[r];
    for (size_t i = 0; i < tags.size(); ++i) {
      ptrs[i] = ds.vocab[tags[i]].c_str();
      metas[i] = static_cast<uint64_t>(r) * 17ULL + i;
    }
    int rc = cdb_insert_str_tags_meta(db, "items", "tags", r, ptrs.data(),
                                      metas.data(), tags.size());
    assert(rc == 0);
  }

  // 3-Way Tag Intersection Latency (10,000 queries)
  std::vector<double> q_lat_us;
  q_lat_us.reserve(Dataset::NUM_QUERIES);
  for (const auto &q : ds.queries) {
    const char *qptrs[3] = {ds.vocab[q[0]].c_str(), ds.vocab[q[1]].c_str(),
                            ds.vocab[q[2]].c_str()};
    auto t0 = std::chrono::steady_clock::now();
    cdb_result_t r = cdb_intersect_str_tags(db, "items", "tags", qptrs, 3);
    auto t1 = std::chrono::steady_clock::now();
    double us =
        std::chrono::duration<double, std::micro>(t1 - t0).count();
    q_lat_us.push_back(us);
    res.query_checksum += r.count;
    cdb_free_result(&r);
  }
  res.p50_us = percentile(q_lat_us, 0.50);
  res.p95_us = percentile(q_lat_us, 0.95);
  res.p99_us = percentile(q_lat_us, 0.99);

  // Single-Tag Mutation Throughput (100,000 APPEND / REMOVE ops, batch=1000 WAL)
  std::vector<double> mut_lat_us;
  mut_lat_us.reserve(Dataset::NUM_MUTATIONS);
  const std::string mut_tag = "mut_tag_benchmark_extra_0123456789abcdef";
  auto mt0 = std::chrono::steady_clock::now();
  for (size_t i = 0; i < Dataset::NUM_MUTATIONS; ++i) {
    if ((i % 1000) == 0) {
      cdb_result_t tx = cdb_exec(db, "BEGIN;");
      cdb_free_result(&tx);
    }
    uint32_t rid = static_cast<uint32_t>((i / 2) % ds.num_rows);
    auto t0 = std::chrono::steady_clock::now();
    if ((i & 1U) == 0) {
      int rc = cdb_append_str_tag_meta(db, "items", "tags", rid,
                                       mut_tag.c_str(), i);
      assert(rc == 0);
    } else {
      int rc = cdb_remove_str_tag(db, "items", "tags", rid, mut_tag.c_str());
      assert(rc == 0);
    }
    auto t1 = std::chrono::steady_clock::now();
    mut_lat_us.push_back(
        std::chrono::duration<double, std::micro>(t1 - t0).count());
    if (((i + 1) % 1000) == 0) {
      cdb_result_t tx = cdb_exec(db, "COMMIT;");
      cdb_free_result(&tx);
    }
  }
  auto mt1 = std::chrono::steady_clock::now();
  double mut_sec = std::chrono::duration<double>(mt1 - mt0).count();
  res.mut_ops_sec = static_cast<double>(Dataset::NUM_MUTATIONS) / mut_sec;
  res.mut_p99_us = percentile(mut_lat_us, 0.99);

  // Checkpoint + Cold Recovery
  {
    cdb_result_t r = cdb_exec(db, ".checkpoint");
    assert(cdb_last_error(db) == nullptr);
    cdb_free_result(&r);
  }
  res.peak_rss_mb = getPeakRssMB();
  cdb_close(db);

  auto rt0 = std::chrono::steady_clock::now();
  cdb_t *db2 = cdb_open(dir.c_str());
  {
    cdb_result_t r = cdb_exec(db2, ".recover");
    assert(cdb_last_error(db2) == nullptr);
    cdb_free_result(&r);
  }
  {
    const char *qptrs[3] = {ds.vocab[ds.queries[0][0]].c_str(),
                            ds.vocab[ds.queries[0][1]].c_str(),
                            ds.vocab[ds.queries[0][2]].c_str()};
    cdb_result_t r = cdb_intersect_str_tags(db2, "items", "tags", qptrs, 3);
    cdb_free_result(&r);
  }
  auto rt1 = std::chrono::steady_clock::now();
  res.recovery_ms =
      std::chrono::duration<double, std::milli>(rt1 - rt0).count();
  cdb_close(db2);
  return res;
}

static BenchResult runSQLite(const Dataset &ds) {
  BenchResult res{};
  std::string db_path = "/tmp/cdb_bench_sqlite_" + std::to_string(getpid()) + ".db";
  std::remove(db_path.c_str());
  std::remove((db_path + "-wal").c_str());
  std::remove((db_path + "-shm").c_str());

  sqlite3 *sdb = nullptr;
  assert(sqlite3_open(db_path.c_str(), &sdb) == SQLITE_OK);

  auto exec_sql = [&](const char *sql) {
    char *err = nullptr;
    int rc = sqlite3_exec(sdb, sql, nullptr, nullptr, &err);
    if (rc != SQLITE_OK) {
      std::cerr << "SQLite error: " << (err ? err : "unknown") << std::endl;
      std::abort();
    }
  };

  exec_sql("PRAGMA journal_mode=WAL;");
  exec_sql("PRAGMA synchronous=NORMAL;");
  exec_sql("PRAGMA cache_size=-262144;");
  exec_sql("CREATE TABLE items (id INTEGER PRIMARY KEY);");
  exec_sql("CREATE TABLE item_tags (item_id INTEGER NOT NULL, tag TEXT NOT NULL, meta INTEGER NOT NULL);");

  exec_sql("BEGIN;");
  sqlite3_stmt *ins_item = nullptr;
  sqlite3_stmt *ins_tag = nullptr;
  assert(sqlite3_prepare_v2(sdb, "INSERT INTO items(id) VALUES (?1);", -1,
                            &ins_item, nullptr) == SQLITE_OK);
  assert(sqlite3_prepare_v2(
             sdb, "INSERT INTO item_tags(item_id, tag, meta) VALUES (?1, ?2, ?3);",
             -1, &ins_tag, nullptr) == SQLITE_OK);

  for (uint32_t r = 0; r < ds.num_rows; ++r) {
    sqlite3_bind_int64(ins_item, 1, static_cast<sqlite3_int64>(r));
    assert(sqlite3_step(ins_item) == SQLITE_DONE);
    sqlite3_reset(ins_item);

    const auto &tags = ds.row_tags[r];
    for (size_t i = 0; i < tags.size(); ++i) {
      sqlite3_bind_int64(ins_tag, 1, static_cast<sqlite3_int64>(r));
      const std::string &tstr = ds.vocab[tags[i]];
      sqlite3_bind_text(ins_tag, 2, tstr.c_str(),
                        static_cast<int>(tstr.size()), SQLITE_STATIC);
      sqlite3_bind_int64(
          ins_tag, 3, static_cast<sqlite3_int64>(static_cast<uint64_t>(r) * 17ULL + i));
      assert(sqlite3_step(ins_tag) == SQLITE_DONE);
      sqlite3_reset(ins_tag);
    }
  }
  sqlite3_finalize(ins_item);
  sqlite3_finalize(ins_tag);
  exec_sql("COMMIT;");

  exec_sql("CREATE INDEX idx_tag_item ON item_tags(tag, item_id);");
  exec_sql("CREATE INDEX idx_item_tag ON item_tags(item_id, tag);");

  // 3-Way Tag Intersection Latency (10,000 queries)
  sqlite3_stmt *q_stmt = nullptr;
  assert(sqlite3_prepare_v2(
             sdb,
             "SELECT t1.item_id FROM item_tags t1 "
             "JOIN item_tags t2 ON t1.item_id = t2.item_id "
             "JOIN item_tags t3 ON t1.item_id = t3.item_id "
             "WHERE t1.tag = ?1 AND t2.tag = ?2 AND t3.tag = ?3;",
             -1, &q_stmt, nullptr) == SQLITE_OK);

  std::vector<double> q_lat_us;
  q_lat_us.reserve(Dataset::NUM_QUERIES);
  for (const auto &q : ds.queries) {
    const std::string &s0 = ds.vocab[q[0]];
    const std::string &s1 = ds.vocab[q[1]];
    const std::string &s2 = ds.vocab[q[2]];
    auto t0 = std::chrono::steady_clock::now();
    sqlite3_bind_text(q_stmt, 1, s0.c_str(), static_cast<int>(s0.size()),
                      SQLITE_STATIC);
    sqlite3_bind_text(q_stmt, 2, s1.c_str(), static_cast<int>(s1.size()),
                      SQLITE_STATIC);
    sqlite3_bind_text(q_stmt, 3, s2.c_str(), static_cast<int>(s2.size()),
                      SQLITE_STATIC);
    uint64_t cnt = 0;
    while (sqlite3_step(q_stmt) == SQLITE_ROW) {
      ++cnt;
    }
    sqlite3_reset(q_stmt);
    auto t1 = std::chrono::steady_clock::now();
    q_lat_us.push_back(
        std::chrono::duration<double, std::micro>(t1 - t0).count());
    res.query_checksum += cnt;
  }
  sqlite3_finalize(q_stmt);
  res.p50_us = percentile(q_lat_us, 0.50);
  res.p95_us = percentile(q_lat_us, 0.95);
  res.p99_us = percentile(q_lat_us, 0.99);

  // Single-Tag Mutation Throughput (100,000 APPEND / REMOVE ops, batch=1000 WAL)
  sqlite3_stmt *app_stmt = nullptr;
  sqlite3_stmt *rem_stmt = nullptr;
  assert(sqlite3_prepare_v2(
             sdb, "INSERT INTO item_tags(item_id, tag, meta) VALUES (?1, ?2, ?3);",
             -1, &app_stmt, nullptr) == SQLITE_OK);
  assert(sqlite3_prepare_v2(
             sdb, "DELETE FROM item_tags WHERE item_id = ?1 AND tag = ?2;", -1,
             &rem_stmt, nullptr) == SQLITE_OK);

  const std::string mut_tag = "mut_tag_benchmark_extra_0123456789abcdef";
  std::vector<double> mut_lat_us;
  mut_lat_us.reserve(Dataset::NUM_MUTATIONS);
  auto mt0 = std::chrono::steady_clock::now();
  for (size_t i = 0; i < Dataset::NUM_MUTATIONS; ++i) {
    if ((i % 1000) == 0) {
      exec_sql("BEGIN;");
    }
    sqlite3_int64 rid = static_cast<sqlite3_int64>((i / 2) % ds.num_rows);
    auto t0 = std::chrono::steady_clock::now();
    if ((i & 1U) == 0) {
      sqlite3_bind_int64(app_stmt, 1, rid);
      sqlite3_bind_text(app_stmt, 2, mut_tag.c_str(),
                        static_cast<int>(mut_tag.size()), SQLITE_STATIC);
      sqlite3_bind_int64(app_stmt, 3, static_cast<sqlite3_int64>(i));
      assert(sqlite3_step(app_stmt) == SQLITE_DONE);
      sqlite3_reset(app_stmt);
    } else {
      sqlite3_bind_int64(rem_stmt, 1, rid);
      sqlite3_bind_text(rem_stmt, 2, mut_tag.c_str(),
                        static_cast<int>(mut_tag.size()), SQLITE_STATIC);
      assert(sqlite3_step(rem_stmt) == SQLITE_DONE);
      sqlite3_reset(rem_stmt);
    }
    auto t1 = std::chrono::steady_clock::now();
    mut_lat_us.push_back(
        std::chrono::duration<double, std::micro>(t1 - t0).count());
    if (((i + 1) % 1000) == 0) {
      exec_sql("COMMIT;");
    }
  }
  auto mt1 = std::chrono::steady_clock::now();
  sqlite3_finalize(app_stmt);
  sqlite3_finalize(rem_stmt);
  res.mut_ops_sec = static_cast<double>(Dataset::NUM_MUTATIONS) /
                    std::chrono::duration<double>(mt1 - mt0).count();
  res.mut_p99_us = percentile(mut_lat_us, 0.99);

  res.peak_rss_mb = getPeakRssMB();
  sqlite3_close(sdb);

  // Cold Recovery Time (reopen WAL + warmup query)
  auto rt0 = std::chrono::steady_clock::now();
  sqlite3 *sdb2 = nullptr;
  assert(sqlite3_open(db_path.c_str(), &sdb2) == SQLITE_OK);
  sqlite3_exec(sdb2, "PRAGMA journal_mode=WAL; PRAGMA cache_size=-262144;",
               nullptr, nullptr, nullptr);
  sqlite3_stmt *w_stmt = nullptr;
  assert(sqlite3_prepare_v2(
             sdb2,
             "SELECT t1.item_id FROM item_tags t1 "
             "JOIN item_tags t2 ON t1.item_id = t2.item_id "
             "JOIN item_tags t3 ON t1.item_id = t3.item_id "
             "WHERE t1.tag = ?1 AND t2.tag = ?2 AND t3.tag = ?3;",
             -1, &w_stmt, nullptr) == SQLITE_OK);
  const auto &q0 = ds.queries[0];
  sqlite3_bind_text(w_stmt, 1, ds.vocab[q0[0]].c_str(),
                    static_cast<int>(ds.vocab[q0[0]].size()), SQLITE_STATIC);
  sqlite3_bind_text(w_stmt, 2, ds.vocab[q0[1]].c_str(),
                    static_cast<int>(ds.vocab[q0[1]].size()), SQLITE_STATIC);
  sqlite3_bind_text(w_stmt, 3, ds.vocab[q0[2]].c_str(),
                    static_cast<int>(ds.vocab[q0[2]].size()), SQLITE_STATIC);
  while (sqlite3_step(w_stmt) == SQLITE_ROW) {
  }
  sqlite3_finalize(w_stmt);
  sqlite3_close(sdb2);
  auto rt1 = std::chrono::steady_clock::now();
  res.recovery_ms =
      std::chrono::duration<double, std::milli>(rt1 - rt0).count();

  std::remove(db_path.c_str());
  std::remove((db_path + "-wal").c_str());
  std::remove((db_path + "-shm").c_str());
  return res;
}

template <typename Fn>
static BenchResult runIsolated(Fn &&fn) {
  int fds[2];
  assert(pipe(fds) == 0);
  pid_t pid = fork();
  assert(pid >= 0);
  if (pid == 0) {
    close(fds[0]);
    BenchResult r = fn();
    ssize_t wr = write(fds[1], &r, sizeof(r));
    (void)wr;
    close(fds[1]);
    _exit(0);
  }
  close(fds[1]);
  BenchResult r{};
  ssize_t rd = read(fds[0], &r, sizeof(r));
  assert(rd == sizeof(r));
  close(fds[0]);
  int status = 0;
  waitpid(pid, &status, 0);
  assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  return r;
}

int main(int argc, char **argv) {
  uint32_t n_rows = 1000000;
  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--quick") == 0) {
      n_rows = 200000;
    }
  }

  std::cout << "Generating deterministic Zipfian dataset (rows=" << n_rows
            << ", alpha=1.1, vocab=10000 strings [32-64B])..." << std::endl;
  Dataset ds;
  ds.generate(n_rows);

  size_t total_assigns = 0;
  for (const auto &v : ds.row_tags)
    total_assigns += v.size();
  std::cout << "Total tag assignments: " << total_assigns << std::endl;

  BenchResult cdb_res = runIsolated([&]() { return runCustomDB(ds); });
  BenchResult sql_res = runIsolated([&]() { return runSQLite(ds); });

  assert(cdb_res.query_checksum == sql_res.query_checksum);

  std::cout << std::fixed << std::setprecision(2);
  std::cout << "\n| Metric | Custom DB | SQLite3 (WAL + Covering Indexes) |\n";
  std::cout << "| :--- | ---: | ---: |\n";
  std::cout << "| Peak OS `VmRSS` (MB) | " << cdb_res.peak_rss_mb << " | "
            << sql_res.peak_rss_mb << " |\n";
  std::cout << "| 3-Way Intersection `p50` (us) | " << cdb_res.p50_us
            << " | " << sql_res.p50_us << " |\n";
  std::cout << "| 3-Way Intersection `p95` (us) | " << cdb_res.p95_us
            << " | " << sql_res.p95_us << " |\n";
  std::cout << "| 3-Way Intersection `p99` (us) | " << cdb_res.p99_us
            << " | " << sql_res.p99_us << " |\n";
  std::cout << "| Mutation Throughput (ops/sec, batch=1000, WAL) | "
            << cdb_res.mut_ops_sec << " | " << sql_res.mut_ops_sec << " |\n";
  std::cout << "| Mutation Latency `p99` (us, batch=1000, WAL) | "
            << cdb_res.mut_p99_us << " | " << sql_res.mut_p99_us << " |\n";
  std::cout << "| Cold Recovery Time (ms) | " << cdb_res.recovery_ms << " | "
            << sql_res.recovery_ms << " |\n";
  std::cout << "| 10K-Query Result Checksum | " << cdb_res.query_checksum
            << " | " << sql_res.query_checksum << " (EXACT MATCH) |\n";

  return 0;
}
