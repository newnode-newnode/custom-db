# Custom DB — Multivalued Pointer-Pool Database Engine

**Live Web Workbench:** https://custom-db-ygrk.onrender.com

## Core Idea

> **No ER diagrams, no normalization, and no extra join tables. Every cell stores an array of pointers directly, and all values of a column live in one shared pool.**

### Explained Simply
In traditional relational databases, storing multiple values for a single field (such as a user having tags `[10, 12, 100]`) requires drawing ER diagrams, normalizing schemas, creating a separate junction table like `user_tags`, and writing `JOIN` queries to read or update them.

**Custom DB replaces that complexity with a single table model:**
1. **One Shared Pool per Column:** Think of a column's pool like a shared toy box. If the number `12` is used by Alice, Bob, and Charlie, `12` is stored **only once** in the `tags` pool.
2. **Array of Pointers Inside Every Cell:** Alice's `tags` cell does not copy `10, 12, 100` — it stores 3 pointers (arrows) pointing to `10`, `12`, and `100` inside the `tags` pool.
3. **No Join Tables Needed:** One table stores both single values (`id`, `name`) and multivalued lists (`tags`) side by side.

---

## Architecture & Features (Why Each Piece Exists)

### 1. Compact 16-Byte Cells + `NULL` vs `[]`
- **What it does:** Each cell is a fixed `16`-byte header (`Cell`) holding a pointer array and a `state` flag (`0` = `NULL`, `1` = empty list `[]`, `2` = populated).
- **Why it exists:** Just as an empty box (`[]`) is different from having no box (`NULL`), the engine keeps them distinct. Keeping every cell `16` bytes keeps row memory compact and cache-friendly.

### 2. Reference Counting (`ref_count`) & Copy-on-Write (`CoW`)
- **What it does:** Each pooled value tracks how many cells point to it. Updating one row swaps only that row's cell pointers without mutating shared values in place.
- **Why it exists:** If Alice and Bob both point to `12` and Alice removes `12`, `12` stays in the pool for Bob (`ref_count` drops from `2` to `1`). Memory is freed only when `ref_count` reaches `0`.

### 3. Intra-Cell Duplicate Guard
- **What it does:** Rejects duplicate values inside the same multivalued cell (such as `[12, 12]` or `APPEND 12` when `12` is already present).
- **Why it exists:** Keeps each multivalued cell as a clean set of unique attributes.

### 4. Fast Indexes (Hash, Ordered Tree, and Inverted `row_ids`)
- **What it does:** Each pooled value tracks the list of `row_ids` pointing to it, alongside a hash index for exact lookups and an ordered map for range scans (`>`, `<`).
- **Why it exists:** Like an index at the back of a book, queries like `WHERE tags CONTAINS 12` jump directly to matching rows without scanning the entire table.

### 5. Integrity Constraints (`PRIMARY KEY`, `UNIQUE`, `NOT NULL`, `CHECK`, `FOREIGN KEY`)
- **What it does:** Validates constraints before committing changes, including `CHECK (...)` expressions and `REFERENCES` rules (`ON DELETE RESTRICT` and `ON DELETE CASCADE`).
- **Why it exists:** Prevents duplicate keys, missing required fields, out-of-range values, and broken cross-table references.

### 6. Transactions (`BEGIN`, `COMMIT`, `ROLLBACK`) & MVCC
- **What it does:** Groups mutations into atomic transactions that can be committed or rolled back, while tagging rows with `created_tx` and `expired_tx`.
- **Why it exists:** Acts like an undo button so failed or aborted operations never leave partial changes behind.

### 7. Online `ALTER TABLE` & Deleted Slot Recycling
- **What it does:** Supports `ADD COLUMN` and `DROP COLUMN` without rebuilding the table, and pushes deleted row IDs onto `free_row_slots` for reuse.
- **Why it exists:** Allows schemas to evolve over time and reuses freed row slots instead of leaking space.

### 8. Write-Ahead Log (`db.wal`) & Pointer-Swizzled Checkpoints (`db.ckpt`)
- **What it does:**
  - **WAL (`db.wal`):** Logs every operation in binary frames with a CRC32 checksum (`0xEDB88320`) to detect corruption.
  - **Checkpoints (`db.ckpt`) & `.recover`:** Because memory addresses (`0x7f...`) change across restarts, `.checkpoint` converts pointers into per-column `ValueID`s. On `.recover`, RAM is wiped, pools are rebuilt at fresh addresses, `ValueID`s are swizzled back to live pointers, and post-checkpoint WAL frames are replayed.
- **Why it exists:** Keeps in-memory data durable across crashes without dangling pointers.

### 9. Memory Quota Guard (`.set_quota`)
- **What it does:** Tracks total heap bytes allocated and rejects operations that exceed the configured quota.
- **Why it exists:** Protects the server from running out of memory on oversized inserts.

### 10. Built-in Web Workbench (`#/cli`, `#/visualizer`, `#/logs`, `#/wal`, `#/schema`)
- **What it does:** Serves an interactive `custom>` SQL terminal, live SVG pointer graph (`Cell` -> `PooledValue`), execution log stream, WAL frame inspector, and schema manager over HTTP.
- **Why it exists:** Lets users run queries and visually inspect how cells, pointers, and column pools behave in real time.

---

## How It Simulates a Real Relational Database (Reduced SQL Syntax)

For querying and managing data, Custom DB uses a **reduced, readable subset of SQL** extended with multivalued syntax (`MULTI`, `[10, 12, 100]`, `CONTAINS`, `APPEND`, `REMOVE`).

Even though multivalued attributes live inside a single table via pointer pools (without ER mapping or join tables), it simulates the core behavior of a relational database:

- **Multi-Table Catalog:** Create, inspect, alter, and drop tables (`CREATE TABLE`, `DROP TABLE`, `ALTER TABLE ADD/DROP COLUMN`).
- **Cross-Table Foreign Keys:** Link tables with `REFERENCES other_table(col)` using `ON DELETE RESTRICT` or `ON DELETE CASCADE`.
- **Constraint Enforcement:** Enforces `PRIMARY KEY`, `UNIQUE`, `NOT NULL`, and `CHECK (...)` rules pre-commit.
- **CRUD & Filtering:** Supports `INSERT`, `UPDATE`, `DELETE`, and `SELECT * ... WHERE` (`=`, `>`, `<`, `>=`, `<=`, `IS NULL`, `IS NOT NULL`, `CONTAINS`).
- **Transactions & Durability:** Supports `BEGIN`, `COMMIT`, `ROLLBACK`, live indexes, binary WAL logging, and checkpoint recovery.

*(Advanced ANSI SQL clauses such as `JOIN`, `GROUP BY`, `ORDER BY`, and subqueries are intentionally omitted in this reduced syntax.)*

---

## Project Files

| File | Description |
| :--- | :--- |
| `db_engine.cpp` | C++17 database engine, SQL/meta-command parser, WAL/checkpoint manager, and HTTP server |
| `index.html` | Web Workbench UI (`#/cli`, `#/visualizer`, `#/logs`, `#/wal`, `#/schema`) |
| `app.js` | Frontend controller, SVG pointer visualizer, multi-line SQL splitter, and JS fallback |
| `styles.css` | Monochrome dark theme styling |
| `Dockerfile` | Multi-stage Docker build (`gcc:13-bookworm` -> `debian:bookworm-slim`) |

---

## Quick Start

### Compile & Run Locally
```bash
g++ -std=c++17 -O3 -Wall -Wextra -pthread db_engine.cpp -o db_engine
./db_engine 8080
```
*(Or set the `PORT` environment variable instead of passing an argument; defaults to `8080`.)*

Open in a browser:
- **Terminal (`custom>`):** `http://127.0.0.1:8080/#/cli`
- **Heap Visualizer:** `http://127.0.0.1:8080/#/visualizer`
- **Execution Logs:** `http://127.0.0.1:8080/#/logs`
- **WAL & Durability:** `http://127.0.0.1:8080/#/wal`
- **Schema & Constraints:** `http://127.0.0.1:8080/#/schema`

### Run with Docker
```bash
docker build -t custom-db .
docker run -d -p 8080:8080 --name custom-db custom-db
```

---

## Supported SQL & Meta-Commands

### SQL (Reduced Syntax)
- `CREATE TABLE [IF NOT EXISTS] tbl (col TYPE [MULTI] [PRIMARY KEY] [UNIQUE] [NOT NULL] [CHECK (...)] [REFERENCES other(col) [ON DELETE RESTRICT|CASCADE]], ...);`
- `DROP TABLE [IF EXISTS] tbl;`
- `ALTER TABLE tbl ADD COLUMN col TYPE;` / `ALTER TABLE tbl DROP COLUMN col;`
- `INSERT INTO tbl [(cols...)] VALUES (...);`
- `UPDATE tbl SET col = val | col APPEND val | col REMOVE val WHERE ...;`
- `DELETE FROM tbl WHERE ...;`
- `SELECT * FROM tbl [WHERE col (=|>|<|>=|<=|CONTAINS) val | col IS [NOT] NULL];`
- `BEGIN;` / `COMMIT;` / `ROLLBACK;`

### Meta-Commands
| Command | Description |
| :--- | :--- |
| `.tables` | List tables in catalog |
| `.schema ?PATTERN?` | Show `CREATE TABLE` definitions |
| `.indexes ?TABLE?` | Show hash & ordered index entry counts |
| `.stats` | Show heap memory usage, pool counts, and recycled row slots |
| `.wal` | Inspect binary WAL frames in `db.wal` |
| `.checkpoint` | Write pointer-swizzled snapshot to `db.ckpt` |
| `.recover` | Wipe RAM and reconstruct heap pointers from `db.ckpt` + `db.wal` |
| `.set_quota <bytes>` | Set heap memory quota in bytes |
| `.mode <mode>` | Set output format (`box`, `column`, `csv`, `json`, `list`, `table`) |
| `.dump ?TABLE?` | Render database content as SQL |
| `.backup` | Write checkpoint to `db.ckpt` |
| `.help` | Show meta-command help |
| `clear` / `.clear` | Clear web terminal output |
