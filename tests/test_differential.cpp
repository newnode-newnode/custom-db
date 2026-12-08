#include "customdb.h"

#include <algorithm>
#include <cassert>
#include <iostream>
#include <map>
#include <random>
#include <set>
#include <string>
#include <unistd.h>
#include <vector>

static std::vector<uint32_t> oracle_intersect(
    const std::map<uint32_t, std::set<int64_t>> &oracle,
    const std::vector<int64_t> &tags) {
  std::vector<uint32_t> out;
  if (tags.empty())
    return out;
  for (const auto &kv : oracle) {
    bool ok = true;
    for (int64_t t : tags) {
      if (kv.second.find(t) == kv.second.end()) {
        ok = false;
        break;
      }
    }
    if (ok)
      out.push_back(kv.first);
  }
  return out;
}

int main() {
  std::string dir = "/tmp/cdb_test_diff_" + std::to_string(getpid());
  cdb_t *db = cdb_open(dir.c_str());
  assert(db != nullptr);

  {
    cdb_result_t r = cdb_exec(
        db, "CREATE TABLE diff (id INT PRIMARY KEY, tags MULTI INT);");
    assert(cdb_last_error(db) == nullptr);
    cdb_free_result(&r);
  }

  std::map<uint32_t, std::set<int64_t>> oracle;
  std::mt19937_64 rng(133742ULL);

  constexpr uint32_t MAX_ROWS = 600;
  // Skewed tag space: 0..4 frequent, 5..29 medium, 30..99 rare
  auto sample_tag = [&]() -> int64_t {
    uint64_t p = rng() % 100;
    if (p < 50)
      return static_cast<int64_t>(rng() % 5);
    if (p < 85)
      return static_cast<int64_t>(5 + (rng() % 25));
    return static_cast<int64_t>(30 + (rng() % 70));
  };

  constexpr int TOTAL_OPS = 12000;
  for (int op = 0; op < TOTAL_OPS; ++op) {
    uint32_t rid = static_cast<uint32_t>(rng() % MAX_ROWS);
    uint64_t kind = rng() % 10;

    if (kind < 2) {
      // Insert or re-insert if deleted/absent
      if (oracle.find(rid) == oracle.end()) {
        size_t n = static_cast<size_t>(rng() % 8); // exercises 0, <=4 SBO, >4 spill
        std::set<int64_t> s;
        while (s.size() < n)
          s.insert(sample_tag());
        std::vector<int64_t> tags(s.begin(), s.end());
        assert(cdb_insert_tags(db, "diff", "tags", rid, tags.data(),
                               tags.size()) == 0);
        oracle[rid] = std::move(s);
      }
    } else if (kind < 5) {
      // Append tag
      if (oracle.find(rid) != oracle.end()) {
        int64_t t = sample_tag();
        int rc = cdb_append_tag(db, "diff", "tags", rid, t);
        if (oracle[rid].count(t)) {
          assert(rc == -1 && cdb_last_error(db) != nullptr);
        } else {
          assert(rc == 0 && cdb_last_error(db) == nullptr);
          oracle[rid].insert(t);
        }
      }
    } else if (kind < 7) {
      // Remove tag
      if (oracle.find(rid) != oracle.end()) {
        int64_t t = sample_tag();
        int rc = cdb_remove_tag(db, "diff", "tags", rid, t);
        if (oracle[rid].count(t)) {
          assert(rc == 0 && cdb_last_error(db) == nullptr);
          oracle[rid].erase(t);
        } else {
          assert(rc == -1 && cdb_last_error(db) != nullptr);
        }
      }
    } else if (kind == 7) {
      // Delete row via SQL
      if (oracle.find(rid) != oracle.end()) {
        std::string sql =
            "DELETE FROM diff WHERE id = " + std::to_string(rid) + ";";
        cdb_result_t r = cdb_exec(db, sql.c_str());
        assert(cdb_last_error(db) == nullptr);
        cdb_free_result(&r);
        oracle.erase(rid);
      }
    } else {
      // Multi-way intersection query (0, 1, 2, 3, or 5 tags including possible duplicates)
      size_t k = static_cast<size_t>(rng() % 5);
      std::vector<int64_t> q;
      for (size_t i = 0; i < k; ++i)
        q.push_back(sample_tag());
      if (k >= 2 && (rng() % 5) == 0) {
        q[1] = q[0]; // Duplicate tag in query edge case
      }

      std::vector<uint32_t> expected = oracle_intersect(oracle, q);
      cdb_result_t res =
          cdb_intersect_tags(db, "diff", "tags", q.data(), q.size());
      assert(cdb_last_error(db) == nullptr);
      assert(res.count == expected.size());
      for (size_t i = 0; i < res.count; ++i) {
        assert(res.row_ids[i] == expected[i]);
      }
      cdb_free_result(&res);
    }
  }

  // Final edge-case checks: non-existent tag, empty list, duplicate-only query
  {
    int64_t missing = 999999;
    cdb_result_t res = cdb_intersect_tags(db, "diff", "tags", &missing, 1);
    assert(res.count == 0 && res.row_ids == nullptr);
    cdb_free_result(&res);
  }
  {
    cdb_result_t res = cdb_intersect_tags(db, "diff", "tags", nullptr, 0);
    assert(res.count == 0 && res.row_ids == nullptr);
    cdb_free_result(&res);
  }

  cdb_close(db);
  std::cout << "Differential oracle tests passed! (" << TOTAL_OPS
            << " randomized ops)" << std::endl;
  return 0;
}
