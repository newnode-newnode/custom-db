#include "customdb.h"

#include <atomic>
#include <cassert>
#include <chrono>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <vector>

int main() {
  std::string dir = "/tmp/cdb_test_tsan_" + std::to_string(getpid());
  cdb_t *db = cdb_open(dir.c_str());
  assert(db != nullptr);

  {
    cdb_result_t r = cdb_exec(
        db, "CREATE TABLE items (id INT PRIMARY KEY, tags MULTI INT);");
    assert(cdb_last_error(db) == nullptr);
    cdb_free_result(&r);
  }

  constexpr int NUM_WRITERS = 4;
  constexpr int NUM_READERS = 8;
  constexpr uint32_t ROWS_PER_WRITER = 200;

  // Pre-seed initial rows per writer so readers & writers have immediate work
  std::vector<std::vector<std::unordered_set<int64_t>>> expected(
      NUM_WRITERS, std::vector<std::unordered_set<int64_t>>(ROWS_PER_WRITER));

  for (int w = 0; w < NUM_WRITERS; ++w) {
    for (uint32_t k = 0; k < ROWS_PER_WRITER; ++k) {
      uint32_t rid = static_cast<uint32_t>(w) * ROWS_PER_WRITER + k;
      int64_t init_tags[2] = {10, 1000 + w * 10 + static_cast<int64_t>(k % 5)};
      assert(cdb_insert_tags(db, "items", "tags", rid, init_tags, 2) == 0);
      expected[w][k].insert(init_tags[0]);
      expected[w][k].insert(init_tags[1]);
    }
  }

  std::atomic<bool> stop{false};
  std::atomic<uint64_t> read_ops{0};
  std::atomic<uint64_t> write_ops{0};

  // 8 concurrent reader threads: cdb_intersect_tags + SQL SELECT
  std::vector<std::thread> readers;
  readers.reserve(NUM_READERS);
  for (int r = 0; r < NUM_READERS; ++r) {
    readers.emplace_back([&, r]() {
      std::mt19937_64 rng(1000 + static_cast<uint64_t>(r));
      while (!stop.load(std::memory_order_relaxed)) {
        if ((rng() & 3U) == 0) {
          cdb_result_t res = cdb_exec(
              db, "SELECT * FROM items WHERE tags CONTAINS 10 AND tags CONTAINS 20;");
          assert(cdb_last_error(db) == nullptr);
          cdb_free_result(&res);
        } else {
          int64_t q[2] = {10, static_cast<int64_t>(20 + (rng() % 3) * 10)};
          cdb_result_t res = cdb_intersect_tags(db, "items", "tags", q, 2);
          assert(cdb_last_error(db) == nullptr);
          cdb_free_result(&res);
        }
        read_ops.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  // 4 concurrent writer threads: cdb_append_tag, cdb_remove_tag, cdb_insert_tags, transactions
  std::vector<std::thread> writers;
  writers.reserve(NUM_WRITERS);
  for (int w = 0; w < NUM_WRITERS; ++w) {
    writers.emplace_back([&, w]() {
      std::mt19937_64 rng(5000 + static_cast<uint64_t>(w));
      uint64_t iter = 0;
      while (!stop.load(std::memory_order_relaxed)) {
        uint32_t k = static_cast<uint32_t>(rng() % ROWS_PER_WRITER);
        uint32_t rid = static_cast<uint32_t>(w) * ROWS_PER_WRITER + k;
        // Mix of shared tags (20, 30, 40) and writer-distinct tags
        int64_t tag = (rng() % 2 == 0)
                          ? static_cast<int64_t>(20 + (rng() % 3) * 10)
                          : static_cast<int64_t>(2000 + w * 100 + (rng() % 25));

        if (expected[w][k].count(tag)) {
          assert(cdb_remove_tag(db, "items", "tags", rid, tag) == 0);
          expected[w][k].erase(tag);
        } else {
          assert(cdb_append_tag(db, "items", "tags", rid, tag) == 0);
          expected[w][k].insert(tag);
        }

        if (w == 0 && (++iter % 500) == 0) {
          // Periodically exercise transaction begin/commit
          cdb_result_t tx_r = cdb_exec(db, "BEGIN; COMMIT;");
          assert(cdb_last_error(db) == nullptr);
          cdb_free_result(&tx_r);
        }
        write_ops.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  std::this_thread::sleep_for(std::chrono::seconds(10));
  stop.store(true, std::memory_order_relaxed);

  for (auto &t : readers)
    t.join();
  for (auto &t : writers)
    t.join();

  // Verify exact posting-list & ref_count invariants across all tags
  std::unordered_map<int64_t, std::vector<uint32_t>> expected_postings;
  for (int w = 0; w < NUM_WRITERS; ++w) {
    for (uint32_t k = 0; k < ROWS_PER_WRITER; ++k) {
      uint32_t rid = static_cast<uint32_t>(w) * ROWS_PER_WRITER + k;
      for (int64_t t : expected[w][k]) {
        expected_postings[t].push_back(rid);
      }
    }
  }

  assert(cdb_pool_unique_count(db, "items", "tags") == expected_postings.size());
  for (auto &kv : expected_postings) {
    int64_t tag = kv.first;
    const auto &exp_ids = kv.second;
    cdb_result_t res = cdb_intersect_tags(db, "items", "tags", &tag, 1);
    assert(cdb_last_error(db) == nullptr);
    assert(res.count == exp_ids.size());
    for (size_t i = 0; i < res.count; ++i) {
      assert(res.row_ids[i] == exp_ids[i]);
    }
    cdb_free_result(&res);
  }

  std::cout << "TSan concurrency test passed! (readers=" << read_ops.load()
            << " ops, writers=" << write_ops.load() << " ops)" << std::endl;
  cdb_close(db);
  return 0;
}
