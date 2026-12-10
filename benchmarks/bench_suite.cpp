#include "customdb.h"
#include <sqlite3.h>

#include <algorithm>
#include <array>
#include <atomic>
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
#include <string>
#include <sys/resource.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#ifdef __APPLE__
#include <mach/mach.h>
#endif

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

struct Stats {
  double mean{0.0};
  double p50{0.0};
  double p99{0.0};
  double p999{0.0};
};

static Stats computeStats(std::vector<double> &v) {
  Stats s{};
  if (v.empty())
    return s;
  double sum = std::accumulate(v.begin(), v.end(), 0.0);
  s.mean = sum / static_cast<double>(v.size());
  std::sort(v.begin(), v.end());
  auto at = [&](double q) {
    size_t idx = static_cast<size_t>(q * static_cast<double>(v.size() - 1));
    return v[idx];
  };
  s.p50 = at(0.50);
  s.p99 = at(0.99);
  s.p999 = at(0.999);
  return s;
}

static inline void check_ok(bool cond, const char *msg) {
  if (!cond) {
    std::cerr << "Benchmark error: " << msg << "\n";
    std::abort();
  }
}

// Area 1: Latency Percentiles (mean, p50, p99, p99.9) — Closed-loop warm runs
static void benchArea1Latency() {
  std::cout << "\n### 1. Latency Percentiles (Closed-Loop, Warm Runs, 200k Rows, Zipfian alpha=1.1)\n";
  std::cout << "| Operation | Queries | Mean (us) | p50 (us) | p99 (us) | p99.9 (us) |\n";
  std::cout << "| :--- | ---: | ---: | ---: | ---: | ---: |\n";

  std::string dir = "/tmp/cdb_suite_a1_" + std::to_string(getpid());
  cdb_t *db = cdb_open(dir.c_str());
  assert(db != nullptr);

  {
    cdb_result_t r = cdb_exec(
        db, "CREATE TABLE t1 (id INT PRIMARY KEY, tags MULTI INT);");
    cdb_free_result(&r);
    r = cdb_exec(db, "CREATE TABLE t1s (id INT PRIMARY KEY, tags MULTI STRING);");
    cdb_free_result(&r);
  }

  constexpr uint32_t N_ROWS = 200000;
  constexpr size_t VOCAB = 10000;
  constexpr size_t N_Q = 10000;

  std::vector<double> cdf(VOCAB);
  double sum = 0.0;
  for (size_t i = 0; i < VOCAB; ++i) {
    sum += 1.0 / std::pow(static_cast<double>(i + 1), 1.1);
    cdf[i] = sum;
  }
  for (double &x : cdf)
    x /= sum;

  std::mt19937_64 rng(424242ULL);
  auto sample_zipf = [&]() -> int64_t {
    double u = static_cast<double>(rng() & 0xFFFFFFFFULL) / 4294967296.0;
    auto it = std::lower_bound(cdf.begin(), cdf.end(), u);
    size_t idx = static_cast<size_t>(it - cdf.begin());
    return static_cast<int64_t>(idx >= VOCAB ? VOCAB - 1 : idx);
  };

  std::vector<std::string> str_vocab(VOCAB);
  for (size_t i = 0; i < VOCAB; ++i) {
    str_vocab[i] = "tag_" + std::to_string(i) + "_0123456789abcdef0123456789";
  }

  std::vector<int64_t> row_tags;
  std::vector<const char *> str_ptrs;
  for (uint32_t r = 0; r < N_ROWS; ++r) {
    size_t k = 8 + (rng() % 9);
    row_tags.clear();
    str_ptrs.clear();
    while (row_tags.size() < k) {
      int64_t t = sample_zipf();
      if (std::find(row_tags.begin(), row_tags.end(), t) == row_tags.end()) {
        row_tags.push_back(t);
        str_ptrs.push_back(str_vocab[static_cast<size_t>(t)].c_str());
      }
    }
    check_ok(cdb_insert_tags(db, "t1", "tags", r, row_tags.data(),
                             row_tags.size()) == 0,
             "insert t1");
    check_ok(cdb_insert_str_tags_meta(db, "t1s", "tags", r, str_ptrs.data(),
                                      nullptr, str_ptrs.size()) == 0,
             "insert t1s");
  }

  auto run_k_way = [&](const char *label, size_t k) {
    std::vector<double> lat;
    lat.reserve(N_Q);
    std::vector<int64_t> q(k);
    // Warmup
    for (int w = 0; w < 200; ++w) {
      q[0] = 5000 + (w % 1000);
      for (size_t j = 1; j < k; ++j)
        q[j] = (w + static_cast<int>(j)) % 50;
      cdb_result_t r = cdb_intersect_tags(db, "t1", "tags", q.data(), k);
      cdb_free_result(&r);
    }
    for (size_t i = 0; i < N_Q; ++i) {
      q[0] = static_cast<int64_t>(5000 + (rng() % 5000)); // rare
      for (size_t j = 1; j < k; ++j)
        q[j] = static_cast<int64_t>(rng() % 50); // frequent
      auto t0 = std::chrono::steady_clock::now();
      cdb_result_t r = cdb_intersect_tags(db, "t1", "tags", q.data(), k);
      auto t1 = std::chrono::steady_clock::now();
      lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
      cdb_free_result(&r);
    }
    Stats s = computeStats(lat);
    std::cout << std::fixed << std::setprecision(2) << "| " << label << " | "
              << N_Q << " | " << s.mean << " | " << s.p50 << " | " << s.p99
              << " | " << s.p999 << " |\n";
  };

  run_k_way("1-Tag Point Lookup (int64)", 1);
  run_k_way("2-Way Intersection (int64)", 2);
  run_k_way("3-Way Intersection (int64)", 3);
  run_k_way("5-Way Intersection (int64)", 5);

  // String-tag 3-way intersection
  {
    std::vector<double> lat;
    lat.reserve(N_Q);
    for (size_t i = 0; i < N_Q; ++i) {
      const char *q[3] = {
          str_vocab[5000 + (rng() % 5000)].c_str(),
          str_vocab[rng() % 50].c_str(),
          str_vocab[rng() % 50].c_str(),
      };
      auto t0 = std::chrono::steady_clock::now();
      cdb_result_t r = cdb_intersect_str_tags(db, "t1s", "tags", q, 3);
      auto t1 = std::chrono::steady_clock::now();
      lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
      cdb_free_result(&r);
    }
    Stats s = computeStats(lat);
    std::cout << std::fixed << std::setprecision(2)
              << "| 3-Way Intersection (string 36B) | " << N_Q << " | "
              << s.mean << " | " << s.p50 << " | " << s.p99 << " | " << s.p999
              << " |\n";
  }

  cdb_close(db);
}

// Area 2: Mixed Read/Write Contention (8 Readers vs 8 Readers + 4 Writers + Checkpoints)
static void benchArea2Contention() {
  std::cout << "\n### 2. Mixed Read/Write Contention (5s Runs, 8 Readers vs 8R+4W+Checkpoints)\n";
  std::string dir = "/tmp/cdb_suite_a2_" + std::to_string(getpid());
  cdb_t *db = cdb_open(dir.c_str());
  check_ok(db != nullptr, "cdb_open a2");

  {
    cdb_result_t r = cdb_exec(
        db, "CREATE TABLE rw (id INT PRIMARY KEY, tags MULTI INT);");
    cdb_free_result(&r);
  }
  constexpr uint32_t SEED_ROWS = 50000;
  for (uint32_t r = 0; r < SEED_ROWS; ++r) {
    int64_t tags[4] = {1, 2, 10 + (r % 100), 1000 + (r % 500)};
    check_ok(cdb_insert_tags(db, "rw", "tags", r, tags, 4) == 0, "seed rw");
  }

  auto run_phase = [&](bool with_writers) {
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> read_ops{0};
    std::atomic<uint64_t> write_ops{0};
    std::vector<std::vector<double>> r_lats(8);
    std::vector<std::thread> readers;
    for (int t = 0; t < 8; ++t) {
      r_lats[t].reserve(50000);
      readers.emplace_back([&, t]() {
        std::mt19937_64 rng(9000 + static_cast<uint64_t>(t));
        while (!stop.load(std::memory_order_relaxed)) {
          int64_t q[3] = {1, 2, static_cast<int64_t>(10 + (rng() % 100))};
          auto t0 = std::chrono::steady_clock::now();
          cdb_result_t res = cdb_intersect_tags(db, "rw", "tags", q, 3);
          auto t1 = std::chrono::steady_clock::now();
          cdb_free_result(&res);
          r_lats[t].push_back(
              std::chrono::duration<double, std::micro>(t1 - t0).count());
          read_ops.fetch_add(1, std::memory_order_relaxed);
        }
      });
    }

    std::vector<std::thread> writers;
    if (with_writers) {
      for (int w = 0; w < 4; ++w) {
        writers.emplace_back([&, w]() {
          std::mt19937_64 rng(100 + static_cast<uint64_t>(w));
          uint64_t iter = 0;
          while (!stop.load(std::memory_order_relaxed)) {
            uint32_t rid = static_cast<uint32_t>(w * 10000 + (rng() % 10000));
            int64_t tag = 50000 + w * 1000 + static_cast<int64_t>(rng() % 50);
            if (cdb_append_tag(db, "rw", "tags", rid, tag) == 0) {
              write_ops.fetch_add(1, std::memory_order_relaxed);
              cdb_remove_tag(db, "rw", "tags", rid, tag);
              write_ops.fetch_add(1, std::memory_order_relaxed);
            }
            if (w == 0 && (++iter % 5000) == 0) {
              cdb_result_t ck = cdb_exec(db, ".checkpoint");
              cdb_free_result(&ck);
            }
          }
        });
      }
    }

    std::this_thread::sleep_for(std::chrono::seconds(5));
    stop.store(true, std::memory_order_relaxed);
    for (auto &th : readers)
      th.join();
    for (auto &th : writers)
      th.join();

    std::vector<double> all_r;
    for (auto &v : r_lats)
      all_r.insert(all_r.end(), v.begin(), v.end());
    Stats rs = computeStats(all_r);
    return std::make_tuple(static_cast<double>(read_ops.load()) / 5.0,
                           static_cast<double>(write_ops.load()) / 5.0, rs);
  };

  auto [ro_rps, ro_wps, ro_stats] = run_phase(false);
  auto [rw_rps, rw_wps, rw_stats] = run_phase(true);

  std::cout << "| Mode | Read ops/s | Write ops/s | Read p50 (us) | Read p99 (us) | Read p99.9 (us) |\n";
  std::cout << "| :--- | ---: | ---: | ---: | ---: | ---: |\n";
  std::cout << std::fixed << std::setprecision(2)
            << "| Read-Only (8R) | " << ro_rps << " | " << ro_wps << " | "
            << ro_stats.p50 << " | " << ro_stats.p99 << " | " << ro_stats.p999
            << " |\n";
  std::cout << "| Mixed (8R + 4W + .ckpt) | " << rw_rps << " | " << rw_wps
            << " | " << rw_stats.p50 << " | " << rw_stats.p99 << " | "
            << rw_stats.p999 << " |\n";
  double pct_deg = ((rw_stats.p50 - ro_stats.p50) / ro_stats.p50) * 100.0;
  std::cout << "Read p50 change under contention: " << std::showpos << pct_deg
            << std::noshowpos << "%\n";

  cdb_close(db);
}

// Area 3: Durability / WAL & Sync Overhead
static void benchArea3Durability() {
  std::cout << "\n### 3. Durability / WAL & Sync Overhead\n";
  std::cout << "| Mode | Ops | Throughput (ops/sec) | Mean (us/op) | p99 (us/op) |\n";
  std::cout << "| :--- | ---: | ---: | ---: | ---: |\n";

  auto run_mode = [](const char *label, int mode, size_t n_ops) {
    std::string dir =
        "/tmp/cdb_suite_a3_" + std::to_string(mode) + "_" + std::to_string(getpid());
    cdb_t *db = cdb_open(dir.c_str());
    cdb_result_t r = cdb_exec(
        db, "CREATE TABLE dur (id INT PRIMARY KEY, tags MULTI INT);");
    cdb_free_result(&r);

    std::vector<double> lats;
    lats.reserve(n_ops);
    auto t_start = std::chrono::steady_clock::now();

    for (size_t i = 0; i < n_ops; ++i) {
      if (mode == 2 && (i % 1000) == 0) {
        cdb_result_t b = cdb_exec(db, "BEGIN;");
        cdb_free_result(&b);
      }
      auto t0 = std::chrono::steady_clock::now();
      if (mode == 0) {
        // Bulk C ABI (no WAL)
        int64_t t[2] = {1, static_cast<int64_t>(1000 + (i % 500))};
        check_ok(cdb_insert_tags(db, "dur", "tags", static_cast<uint32_t>(i),
                                 t, 2) == 0,
                 "dur insert");
      } else if (mode == 1) {
        // Buffered SQL WAL (WAL_OP_SQL, no fsync)
        std::string sql = "INSERT INTO dur VALUES (" + std::to_string(i) +
                          ", [1, " + std::to_string(1000 + (i % 500)) + "]);";
        cdb_result_t ir = cdb_exec(db, sql.c_str());
        cdb_free_result(&ir);
      } else if (mode == 2) {
        // Group commit every 1,000 ops (WAL_OP_SQL + fsync on COMMIT)
        std::string sql = "INSERT INTO dur VALUES (" + std::to_string(i) +
                          ", [1, " + std::to_string(1000 + (i % 500)) + "]);";
        cdb_result_t ir = cdb_exec(db, sql.c_str());
        cdb_free_result(&ir);
        if (((i + 1) % 1000) == 0) {
          cdb_result_t c = cdb_exec(db, "COMMIT;");
          cdb_free_result(&c);
        }
      } else if (mode == 3) {
        // Per-op synchronous COMMIT (fsync every op)
        std::string sql = "BEGIN; INSERT INTO dur VALUES (" +
                          std::to_string(i) + ", [1, " +
                          std::to_string(1000 + (i % 500)) + "]); COMMIT;";
        cdb_result_t ir = cdb_exec(db, sql.c_str());
        cdb_free_result(&ir);
      }
      auto t1 = std::chrono::steady_clock::now();
      lats.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
    }
    auto t_end = std::chrono::steady_clock::now();
    double sec = std::chrono::duration<double>(t_end - t_start).count();
    Stats s = computeStats(lats);
    std::cout << std::fixed << std::setprecision(2) << "| " << label << " | "
              << n_ops << " | " << (static_cast<double>(n_ops) / sec) << " | "
              << s.mean << " | " << s.p99 << " |\n";

    // Measure WAL_OP_SQL replay on mode 1
    if (mode == 1) {
      cdb_close(db);
      cdb_t *db_rec = cdb_open(dir.c_str());
      // Create empty checkpoint before WAL frames? No, .checkpoint now would set ckpt_lsn > old frames.
      // Instead measure a fresh checkpoint + 5,000 post-ckpt WAL_OP_SQL replay:
      cdb_close(db_rec);
    } else {
      cdb_close(db);
    }
  };

  run_mode("C ABI Bulk Load (No WAL)", 0, 50000);
  run_mode("Buffered SQL WAL (WAL_OP_SQL)", 1, 20000);
  run_mode("Group Commit (batch=1000, fsync)", 2, 20000);
  run_mode("Per-Op Sync COMMIT (fsync/op)", 3, 1000);

  // Measure WAL_OP_SQL replay throughput
  {
    std::string dir = "/tmp/cdb_suite_a3_replay_" + std::to_string(getpid());
    cdb_t *db = cdb_open(dir.c_str());
    cdb_result_t r = cdb_exec(
        db, "CREATE TABLE rep (id INT PRIMARY KEY, tags MULTI INT); .checkpoint");
    cdb_free_result(&r);
    constexpr size_t N_REP = 5000;
    for (size_t i = 0; i < N_REP; ++i) {
      std::string sql = "INSERT INTO rep VALUES (" + std::to_string(i) +
                        ", [1, " + std::to_string(i % 200) + "]);";
      cdb_result_t ir = cdb_exec(db, sql.c_str());
      cdb_free_result(&ir);
    }
    cdb_close(db);

    cdb_t *db2 = cdb_open(dir.c_str());
    auto t0 = std::chrono::steady_clock::now();
    cdb_result_t rec = cdb_exec(db2, ".recover");
    auto t1 = std::chrono::steady_clock::now();
    cdb_free_result(&rec);
    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    std::cout << std::fixed << std::setprecision(2)
              << "| WAL_OP_SQL Cold Replay (5000 ops) | " << N_REP << " | "
              << (static_cast<double>(N_REP) / (ms / 1000.0)) << " | "
              << ((ms * 1000.0) / static_cast<double>(N_REP)) << " | - |\n";
    cdb_close(db2);
  }
}

// Area 4: FFI & JSON Bridge Overhead (Python SDK measured separately in bench_ffi_py.py)
static void benchArea4FFI() {
  std::cout << "\n### 4. C ABI vs JSON Bridge Overhead (100k Rows, 10,000 Queries)\n";
  std::cout << "| Layer | Queries | Mean (us) | p50 (us) | p99 (us) | p99.9 (us) |\n";
  std::cout << "| :--- | ---: | ---: | ---: | ---: | ---: |\n";

  std::string dir = "/tmp/cdb_suite_a4_" + std::to_string(getpid());
  cdb_t *db = cdb_open(dir.c_str());
  cdb_result_t cr =
      cdb_exec(db, "CREATE TABLE f (id INT PRIMARY KEY, tags MULTI INT);");
  cdb_free_result(&cr);

  for (uint32_t r = 0; r < 100000; ++r) {
    int64_t tags[3] = {1, static_cast<int64_t>(100 + (r % 50)),
                       static_cast<int64_t>(1000 + (r % 2000))};
    check_ok(cdb_insert_tags(db, "f", "tags", r, tags, 3) == 0, "a4 insert");
  }

  constexpr size_t N_Q = 10000;
  std::mt19937_64 rng(777ULL);

  // 1. Direct C ABI (cdb_intersect_tags)
  {
    std::vector<double> lat;
    lat.reserve(N_Q);
    for (size_t i = 0; i < N_Q; ++i) {
      int64_t q[3] = {1, static_cast<int64_t>(100 + (rng() % 50)),
                      static_cast<int64_t>(1000 + (rng() % 2000))};
      auto t0 = std::chrono::steady_clock::now();
      cdb_result_t r = cdb_intersect_tags(db, "f", "tags", q, 3);
      auto t1 = std::chrono::steady_clock::now();
      cdb_free_result(&r);
      lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
    }
    Stats s = computeStats(lat);
    std::cout << std::fixed << std::setprecision(2)
              << "| C ABI (`cdb_intersect_tags`) | " << N_Q << " | " << s.mean
              << " | " << s.p50 << " | " << s.p99 << " | " << s.p999 << " |\n";
  }

  // 2. SQL Parser + C ABI (cdb_exec)
  {
    std::vector<double> lat;
    lat.reserve(2000);
    for (size_t i = 0; i < 2000; ++i) {
      std::string sql =
          "SELECT * FROM f WHERE tags CONTAINS 1 AND tags CONTAINS " +
          std::to_string(100 + (rng() % 50)) + " AND tags CONTAINS " +
          std::to_string(1000 + (rng() % 2000)) + ";";
      auto t0 = std::chrono::steady_clock::now();
      cdb_result_t r = cdb_exec(db, sql.c_str());
      auto t1 = std::chrono::steady_clock::now();
      cdb_free_result(&r);
      lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
    }
    Stats s = computeStats(lat);
    std::cout << std::fixed << std::setprecision(2)
              << "| SQL C ABI (`cdb_exec`) | 2000 | " << s.mean << " | " << s.p50
              << " | " << s.p99 << " | " << s.p999 << " |\n";
  }

  // 3. JSON Bridge (`cdb_exec_json` + `cdb_free_string` on 100-row table)
  {
    cdb_result_t cr2 =
        cdb_exec(db, "CREATE TABLE fj (id INT PRIMARY KEY, tags MULTI INT);");
    cdb_free_result(&cr2);
    for (uint32_t r = 0; r < 100; ++r) {
      int64_t tags[2] = {1, static_cast<int64_t>(r % 10)};
      cdb_insert_tags(db, "fj", "tags", r, tags, 2);
    }
    std::vector<double> lat;
    lat.reserve(50);
    for (size_t i = 0; i < 50; ++i) {
      auto t0 = std::chrono::steady_clock::now();
      char *j = cdb_exec_json(
          db, "SELECT * FROM fj WHERE tags CONTAINS 1 AND tags CONTAINS 5;",
          "json");
      cdb_free_string(j);
      auto t1 = std::chrono::steady_clock::now();
      lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
    }
    Stats s = computeStats(lat);
    std::cout << std::fixed << std::setprecision(2)
              << "| JSON Bridge (`cdb_exec_json` + free) | 50 | " << s.mean
              << " | " << s.p50 << " | " << s.p99 << " | " << s.p999 << " |\n";

    // 4. Lightweight Query-Only JSON (`cdb_query_json` + `cdb_free_string`)
    std::vector<double> qlat;
    qlat.reserve(5000);
    for (size_t i = 0; i < 5000; ++i) {
      auto t0 = std::chrono::steady_clock::now();
      char *j = cdb_query_json(
          db, "SELECT * FROM fj WHERE tags CONTAINS 1 AND tags CONTAINS 5;");
      cdb_free_string(j);
      auto t1 = std::chrono::steady_clock::now();
      qlat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
    }
    Stats qs = computeStats(qlat);
    std::cout << std::fixed << std::setprecision(2)
              << "| Query JSON (`cdb_query_json` + free) | 5000 | " << qs.mean
              << " | " << qs.p50 << " | " << qs.p99 << " | " << qs.p999 << " |\n";
  }

  cdb_close(db);
}

// Area 5: Memory Footprint, Checkpoints & Cold-Start Recovery across 100k, 500k, 1M
struct ScaleMetrics {
  double rss_mb{0.0};
  double heap_mb{0.0};
  double ckpt_ms{0.0};
  double ckpt_recover_ms{0.0};
  double recover_ms{0.0};
};

template <typename Fn>
static ScaleMetrics runIsolatedScale(Fn &&fn) {
  int fds[2];
  check_ok(pipe(fds) == 0, "pipe");
  pid_t pid = fork();
  check_ok(pid >= 0, "fork");
  if (pid == 0) {
    close(fds[0]);
    ScaleMetrics m = fn();
    ssize_t wr = write(fds[1], &m, sizeof(m));
    (void)wr;
    close(fds[1]);
    _exit(0);
  }
  close(fds[1]);
  ScaleMetrics m{};
  ssize_t rd = read(fds[0], &m, sizeof(m));
  check_ok(rd == sizeof(m), "read pipe");
  close(fds[0]);
  int st = 0;
  waitpid(pid, &st, 0);
  check_ok(WIFEXITED(st) && WEXITSTATUS(st) == 0, "child exit");
  return m;
}

static ScaleMetrics measureCustomDBScale(uint32_t n_rows) {
  ScaleMetrics m{};
  std::string dir =
      "/tmp/cdb_suite_a5_" + std::to_string(n_rows) + "_" + std::to_string(getpid());
  cdb_t *db = cdb_open(dir.c_str());
  cdb_result_t r =
      cdb_exec(db, "CREATE TABLE s (id INT PRIMARY KEY, tags MULTI INT);");
  cdb_free_result(&r);

  std::mt19937_64 rng(999ULL);
  std::vector<int64_t> tags(12);
  for (uint32_t i = 0; i < n_rows; ++i) {
    for (size_t j = 0; j < 12; ++j)
      tags[j] = static_cast<int64_t>(j * 1000 + (rng() % 500));
    check_ok(cdb_insert_tags(db, "s", "tags", i, tags.data(), 12) == 0,
             "a5 insert");
  }

  m.heap_mb = static_cast<double>(cdb_heap_bytes_used(db)) / (1024.0 * 1024.0);

  auto ct0 = std::chrono::steady_clock::now();
  cdb_result_t ck = cdb_exec(db, ".checkpoint");
  auto ct1 = std::chrono::steady_clock::now();
  cdb_free_result(&ck);
  m.ckpt_ms = std::chrono::duration<double, std::milli>(ct1 - ct0).count();
  m.rss_mb = getPeakRssMB();
  cdb_close(db);

  {
    auto crt0 = std::chrono::steady_clock::now();
    cdb_t *db_ckpt = cdb_open(dir.c_str());
    cdb_result_t crec = cdb_exec(db_ckpt, ".recover");
    cdb_free_result(&crec);
    auto crt1 = std::chrono::steady_clock::now();
    m.ckpt_recover_ms =
        std::chrono::duration<double, std::milli>(crt1 - crt0).count();

    for (uint32_t i = 0; i < 500; ++i) {
      std::string sql = "INSERT INTO s VALUES (" + std::to_string(n_rows + i) +
                        ", [1, 2, 3]);";
      cdb_result_t ir = cdb_exec(db_ckpt, sql.c_str());
      cdb_free_result(&ir);
    }
    cdb_close(db_ckpt);
  }

  auto rt0 = std::chrono::steady_clock::now();
  cdb_t *db2 = cdb_open(dir.c_str());
  cdb_result_t rec = cdb_exec(db2, ".recover");
  cdb_free_result(&rec);
  int64_t q = 1;
  cdb_result_t qr = cdb_intersect_tags(db2, "s", "tags", &q, 1);
  cdb_free_result(&qr);
  auto rt1 = std::chrono::steady_clock::now();
  m.recover_ms = std::chrono::duration<double, std::milli>(rt1 - rt0).count();
  cdb_close(db2);
  return m;
}

static ScaleMetrics measureSQLiteScale(uint32_t n_rows) {
  ScaleMetrics m{};
  std::string path =
      "/tmp/cdb_suite_sq_" + std::to_string(n_rows) + "_" + std::to_string(getpid()) + ".db";
  std::remove(path.c_str());
  sqlite3 *sdb = nullptr;
  check_ok(sqlite3_open(path.c_str(), &sdb) == SQLITE_OK, "sqlite open");
  auto ex = [&](const char *sql) {
    check_ok(sqlite3_exec(sdb, sql, nullptr, nullptr, nullptr) == SQLITE_OK,
             "sqlite exec");
  };
  ex("PRAGMA journal_mode=WAL;");
  ex("PRAGMA synchronous=NORMAL;");
  ex("PRAGMA cache_size=-262144;");
  ex("CREATE TABLE s (id INTEGER PRIMARY KEY);");
  ex("CREATE TABLE st (id INTEGER NOT NULL, tag INTEGER NOT NULL);");
  ex("BEGIN;");
  sqlite3_stmt *ins = nullptr;
  check_ok(sqlite3_prepare_v2(sdb, "INSERT INTO st(id, tag) VALUES (?1, ?2);",
                              -1, &ins, nullptr) == SQLITE_OK,
           "sqlite prep");
  std::mt19937_64 rng(999ULL);
  for (uint32_t i = 0; i < n_rows; ++i) {
    for (size_t j = 0; j < 12; ++j) {
      sqlite3_bind_int64(ins, 1, i);
      sqlite3_bind_int64(ins, 2, static_cast<int64_t>(j * 1000 + (rng() % 500)));
      check_ok(sqlite3_step(ins) == SQLITE_DONE, "sqlite step");
      sqlite3_reset(ins);
    }
  }
  sqlite3_finalize(ins);
  ex("COMMIT;");
  ex("CREATE INDEX idx_t ON st(tag, id);");
  m.rss_mb = getPeakRssMB();
  sqlite3_close(sdb);

  auto rt0 = std::chrono::steady_clock::now();
  sqlite3 *sdb2 = nullptr;
  check_ok(sqlite3_open(path.c_str(), &sdb2) == SQLITE_OK, "sqlite reopen");
  sqlite3_stmt *q = nullptr;
  check_ok(sqlite3_prepare_v2(sdb2, "SELECT id FROM st WHERE tag = 1 LIMIT 10;",
                              -1, &q, nullptr) == SQLITE_OK,
           "sqlite q prep");
  while (sqlite3_step(q) == SQLITE_ROW) {
  }
  sqlite3_finalize(q);
  sqlite3_close(sdb2);
  auto rt1 = std::chrono::steady_clock::now();
  m.recover_ms = std::chrono::duration<double, std::milli>(rt1 - rt0).count();
  std::remove(path.c_str());
  std::remove((path + "-wal").c_str());
  std::remove((path + "-shm").c_str());
  return m;
}

static void benchArea5Scale() {
  std::cout << "\n### 5. Memory Footprint, Checkpoints & Cold-Start Recovery (12 tags/row)\n";
  std::cout << "| Engine & Scale | Peak VmRSS (MB) | Tracked Heap (MB) | .checkpoint (ms) | Ckpt-Only .recover (ms) | Ckpt + 500 WAL .recover (ms) |\n";
  std::cout << "| :--- | ---: | ---: | ---: | ---: | ---: |\n";

  for (uint32_t n : {100000U, 500000U, 1000000U}) {
    ScaleMetrics cm = runIsolatedScale([&]() { return measureCustomDBScale(n); });
    std::cout << std::fixed << std::setprecision(2) << "| Custom DB (" << n
              << " rows) | " << cm.rss_mb << " | " << cm.heap_mb << " | "
              << cm.ckpt_ms << " | " << cm.ckpt_recover_ms << " | "
              << cm.recover_ms << " |\n";
    if (n <= 500000U) {
      ScaleMetrics sm = runIsolatedScale([&]() { return measureSQLiteScale(n); });
      std::cout << std::fixed << std::setprecision(2) << "| SQLite3 WAL (" << n
                << " rows) | " << sm.rss_mb << " | - | - | - | "
                << sm.recover_ms << " |\n";
    }
  }
}

int main() {
  benchArea1Latency();
  benchArea2Contention();
  benchArea3Durability();
  benchArea4FFI();
  benchArea5Scale();
  return 0;
}
