# Custom DB — High-Performance Multivalued Pointer-Pool Database Engine

**Live Web Workbench:** https://custom-db-ygrk.onrender.com

Custom DB is a zero-dependency C++17 in-memory multivalued pointer-pool database engine designed for high-density tag/attribute workloads without relational normalization or join tables.

---

## 4-Layer Architecture

1. **Storage & Memory Layer (`customdb.cpp`):**
   - **64-Byte Cache-Line-Aligned `Cell` with 4-Slot SBO:** Stores up to 4 `EdgeSlot` (`PooledValue* target` + `uint64_t meta`) entries inline before spilling to a contiguous heap buffer.
   - **64 KB Contiguous `SlabArena`:** Eliminates scattered per-node `malloc`/`free` overhead with an intrusive free-list for nodes whose `ref_count` drops to `0`.
   - **Per-Column Deduplicated Pools & Sorted `uint32_t` Posting Lists:** Unique values are stored once per column and shared via atomic `ref_count` Copy-on-Write; inverted `row_ids` are maintained in strictly ascending order for cache-dense galloping intersections.
2. **Concurrency & Durability Layer (`customdb.cpp`):**
   - **64-Shard Striped Locking:** Per-column `std::shared_mutex` shards (`hash(val) & 63`) + 64 row stripes + catalog `std::shared_mutex` enforcing `CatalogLock -> rows_vec_mtx -> RowStripeLock -> PoolShardLock (ascending) -> WalMutex`.
   - **CRC32 Binary WAL (`db.wal`) & Pointer-Swizzled Checkpoints (`db.ckpt`):** Serializes `EdgeSlot::meta` and `ValueID`s on `.checkpoint`, reconstructs fresh ASLR pointers on `.recover`, and stops safely on truncated/corrupted trailing WAL frames.
3. **Zero-Copy C ABI (`customdb.h`, `libcustomdb.a`, `libcustomdb.so`/`.dylib`):**
   - Exposes `extern "C"` opaque `cdb_t*` handles with zero mutable global state so multiple independent instances coexist safely in one process.
4. **Thin HTTP Workbench & Multi-Language SDKs (`server_main.cpp`, `sdk/`, `scripts/`):**
   - Serves the embedded Web Workbench (`#/cli`, `#/visualizer`, `#/logs`, `#/wal`, `#/schema`) and delegates all queries through `customdb.h`.
   - Ships with zero-dependency Python (`ctypes`) and Node.js SDKs plus an S3/R2-compatible WAL & checkpoint shipper (`scripts/wal_shipper.py`).

---

## Build & Verification

```bash
make all        # Builds libcustomdb.a + db_engine (-O3 -Wall -Wextra -Werror)
make shared     # Builds libcustomdb.dylib (macOS) or libcustomdb.so (Linux)
make asan       # Builds & runs C ABI tests under ASan + UBSan
make tsan       # Builds 12-thread stress suite under ThreadSanitizer
make bench      # Builds benchmarks/bench.cpp against SQLite3
make clean      # Removes build artifacts
```

Start the HTTP Web Workbench:
```bash
./db_engine 8080
# Open http://127.0.0.1:8080/#/cli or http://127.0.0.1:8080/#/visualizer
```

---

## C ABI Reference (`customdb.h`)

- **Lifecycle & SQL:** `cdb_open(data_dir)`, `cdb_close(db)`, `cdb_reset(db, reseed)`, `cdb_exec(db, sql)`, `cdb_free_result(&res)`
- **Native Fast-Path (Integer & String Tags):**
  - `cdb_insert_tags`, `cdb_insert_tags_meta`, `cdb_insert_str_tags_meta`
  - `cdb_append_tag`, `cdb_append_tag_meta`, `cdb_append_str_tag_meta`
  - `cdb_remove_tag`, `cdb_remove_str_tag`
  - `cdb_intersect_tags`, `cdb_intersect_str_tags`
- **Telemetry:** `cdb_heap_bytes_used(db)`, `cdb_pool_unique_count(db, table, col)`, `cdb_last_error(db)`

---

## Python & Node.js Quickstarts

### Python (`sdk/python/customdb.py`)
```python
from sdk.python.customdb import CustomDB

with CustomDB("./my_data") as db:
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, tags MULTI INT);")
    db.insert_tags("items", "tags", 0, [10, 20, 30], metas=[100, 200, 300])
    db.append_tag("items", "tags", 0, 40, meta=400)
    matches = db.intersect_tags("items", "tags", [20, 30])
```

### Node.js (`sdk/node/index.js`)
```js
const { CustomDB } = require("./sdk/node");

const db = new CustomDB("./my_data");
db.exec("CREATE TABLE items (id INT PRIMARY KEY, tags MULTI INT);");
db.insertTags("items", "tags", 0, [10, 20, 30], [100, 200, 300]);
const matches = db.intersectTags("items", "tags", [20, 30]);
db.close();
```

### Cloud WAL & Checkpoint Shipper (`scripts/wal_shipper.py`)
```bash
# Local dry-run replication
python3 scripts/wal_shipper.py --data-dir . --dry-run-dir ./wal_archive --once

# S3 / Cloudflare R2 continuous shipping
python3 scripts/wal_shipper.py --data-dir . --s3-bucket my-bucket --endpoint-url https://<account>.r2.cloudflarestorage.com
```

---

## Benchmark: 1,000,000 Rows vs. Tuned SQLite3

- **Compiler:** C++17 (`-std=c++17 -O3 -march=native`)
- **Dataset:** Deterministic Zipfian ($\alpha = 1.1$), `1,000,000` items, `8–24` tags/item (`16,002,337` total tag assignments), `10,000` unique `32–64 byte` strings.
- **Baselines:** Isolated `fork()` processes; Custom DB vs. normalized SQLite3 (`WAL`, `synchronous=NORMAL`, `256 MB` cache, covering indexes `(tag, item_id)` and `(item_id, tag)`). Mutations run under identical `BEGIN`/`COMMIT` batching (`batch=1000, WAL`).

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
