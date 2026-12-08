# Custom DB (`v1.0.0`)

An ultra-fast, zero-dependency C++17 in-memory multivalued pointer-pool database engine for high-density tag and graph-edge workloads—without relational normalization or join tables.

```python
from customdb import CustomDB

with CustomDB("./my_data") as db:
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, tags MULTI INT);")
    db.insert_tags("items", "tags", 0, [10, 20, 30], metas=[100, 200, 300])
    db.insert_tags("items", "tags", 1, [20, 30, 40], metas=[400, 500, 600])
    print(db.intersect_tags("items", "tags", [20, 30]))  # -> [0, 1]
```

---

## Benchmark: 1,000,000 Rows vs. Tuned SQLite3

- **Compiler:** C++17 (`-std=c++17 -O3 -march=native`)
- **Dataset:** Deterministic Zipfian ($\alpha = 1.1$), `1,000,000` items, `8–24` tags/item (`16,002,337` total tag assignments), `10,000` unique `32–64 byte` strings.
- **Baselines:** Isolated `fork()` processes; Custom DB vs. normalized SQLite3 (`WAL`, `synchronous=NORMAL`, `256 MB` page cache, covering indexes `(tag, item_id)` and `(item_id, tag)`). Mutations run under identical `BEGIN`/`COMMIT` batching (`batch=1000, WAL`).

| Metric | Custom DB | SQLite3 (WAL + Covering Indexes) |
| :--- | ---: | ---: |
| Peak OS `VmRSS` (MB) | 1036.88 | 848.45 |
| 3-Way Intersection `p50` (us) | 16.38 | 1326.88 |
| 3-Way Intersection `p95` (us) | 50.58 | 3651.67 |
| 3-Way Intersection `p99` (us) | 113.79 | 4745.12 |
| Mutation Throughput (ops/sec, batch=1000, WAL) | 2120836.44 | 152625.88 |
| Mutation Latency `p99` (us, batch=1000, WAL) | 2.38 | 13.96 |
| Cold Recovery Time (ms) | 1134.59 | 3.33 |
| 10K-Query Result Checksum | 42801 | 42801 (EXACT MATCH) |

> **Memory & Cache Note:** Custom DB holds 100% of all `16,002,337` edges, 64 KB value slabs, and sorted `uint32_t` posting lists hot in RAM for sub-20 µs median intersections, whereas SQLite3 caps its in-memory page cache at `256 MB` (`PRAGMA cache_size=-262144`) and spills cold B-tree pages to disk.

---

## Architecture Overview

1. **Inline 16-Byte `EdgeSlot` & 64-Byte SBO `Cell` (`customdb.cpp`):** Up to 4 `{PooledValue* target, uint64_t meta}` slots live inline inside each 64-byte cache-line-aligned cell before spilling to a contiguous heap buffer.
2. **64 KB Contiguous `SlabArena` & Sorted `uint32_t` Posting Lists:** Unique column values are deduplicated once per column via atomic `ref_count` Copy-on-Write; inverted `row_ids` are maintained in strictly ascending order for smallest-list-first galloping intersection.
3. **64-Shard Striped Locking:** Per-column `std::shared_mutex` shards (`hash & 63`) + 64 row stripes + catalog `std::shared_mutex` enforcing `CatalogLock -> rows_vec_mtx -> RowStripeLock -> PoolShardLock (ascending) -> WalMutex`.
4. **CRC32 Binary WAL (`db.wal`) & Pointer-Swizzled Checkpoints (`db.ckpt`):** Serializes `EdgeSlot::meta` and `ValueID`s on `.checkpoint`, reconstructs fresh ASLR pointers on `.recover`, and stops safely on truncated/corrupted trailing WAL frames.

---

## Live Web Workbench

Build and launch the embedded HTTP workbench server:

```bash
make all
./db_engine 8080
```

Open **`http://127.0.0.1:8080/#/visualizer`** (or `#/cli`, `#/logs`, `#/wal`, `#/schema`) in your browser to run SQL/meta-commands and inspect live heap pointers (`Cell` -> `PooledValue`), reference counts, and WAL frames.

*(Live demo: https://custom-db-ygrk.onrender.com)*

---

## C ABI & Multi-Language SDK Usage

### Build Targets
```bash
make all        # Builds libcustomdb.a + db_engine (-O3 -Wall -Wextra -Werror)
make shared     # Builds libcustomdb.dylib (macOS) or libcustomdb.so (Linux)
make asan       # Builds test_c_abi with AddressSanitizer + UBSan
make tsan       # Builds test_concurrency with ThreadSanitizer
make bench      # Builds benchmarks/bench.cpp against SQLite3
```

### Zero-Copy C ABI (`customdb.h`)
- **Lifecycle & SQL:** `cdb_open(data_dir)`, `cdb_close(db)`, `cdb_reset(db, reseed)`, `cdb_exec(db, sql)`, `cdb_free_result(&res)`
- **Fast-Path Tags (Integer & String):** `cdb_insert_tags_meta`, `cdb_insert_str_tags_meta`, `cdb_append_tag_meta`, `cdb_append_str_tag_meta`, `cdb_remove_tag`, `cdb_remove_str_tag`, `cdb_intersect_tags`, `cdb_intersect_str_tags`
- **Telemetry:** `cdb_heap_bytes_used(db)`, `cdb_pool_unique_count(db, table, col)`, `cdb_last_error(db)`

### Python SDK (`sdk/python/`)
Install locally or build a platform wheel bundling `libcustomdb`:
```bash
make shared
python3 -m pip install ./sdk/python
python3 sdk/python/test_sdk.py
```

### Node.js SDK (`sdk/node/`)
```js
const { CustomDB } = require("./sdk/node");

const db = new CustomDB("./my_data");
db.exec("CREATE TABLE items (id INT PRIMARY KEY, tags MULTI INT);");
db.insertTags("items", "tags", 0, [10, 20, 30], [100, 200, 300]);
console.log(db.intersectTags("items", "tags", [20, 30]));
db.close();
```

---

## License & Cloud Sync Roadmap

- **License:** Custom DB's core engine, C ABI, Web Workbench, and SDKs are open-sourced under the **Apache License, Version 2.0** ([LICENSE](LICENSE)).
- **Cloud Sync Roadmap:** `scripts/wal_shipper.py` provides incremental `db.wal` segment shipping and SHA-256 `db.ckpt` snapshot replication to S3-compatible object storage (AWS S3 / Cloudflare R2), serving as the foundation for point-in-time recovery (PITR) and multi-agent state replication.
