"use strict";

const path = require("path");
const fs = require("fs");
const { spawnSync } = require("child_process");

function findLibrary() {
  if (process.env.CUSTOMDB_LIB && fs.existsSync(process.env.CUSTOMDB_LIB)) {
    return process.env.CUSTOMDB_LIB;
  }
  const ext = process.platform === "darwin" ? "dylib" : "so";
  const repoRoot = path.resolve(__dirname, "..", "..");
  const candidate = path.join(repoRoot, `libcustomdb.${ext}`);
  if (fs.existsSync(candidate)) {
    return candidate;
  }
  throw new Error(`Could not locate libcustomdb.${ext}. Run \`make shared\`.`);
}

let koffi = null;
try {
  koffi = require("koffi");
} catch (_) {
  koffi = null;
}

class CustomDB {
  constructor(dataDir = null) {
    this.dataDir = dataDir;
    this._closed = false;

    if (koffi) {
      this._lib = koffi.load(findLibrary());
      const CdbResult = koffi.struct("cdb_result_t", {
        row_ids: "uint32_t *",
        count: "size_t",
        exec_ns: "uint64_t",
      });
      this._CdbResult = CdbResult;
      this._cdb_open = this._lib.func("void *cdb_open(const char *)");
      this._cdb_close = this._lib.func("void cdb_close(void *)");
      this._cdb_exec = this._lib.func("cdb_result_t cdb_exec(void *, const char *)");
      this._cdb_insert_tags_meta = this._lib.func(
        "int cdb_insert_tags_meta(void *, const char *, const char *, uint32_t, const int64_t *, const uint64_t *, size_t)"
      );
      this._cdb_append_tag_meta = this._lib.func(
        "int cdb_append_tag_meta(void *, const char *, const char *, uint32_t, int64_t, uint64_t)"
      );
      this._cdb_remove_tag = this._lib.func(
        "int cdb_remove_tag(void *, const char *, const char *, uint32_t, int64_t)"
      );
      this._cdb_intersect_tags = this._lib.func(
        "cdb_result_t cdb_intersect_tags(void *, const char *, const char *, const int64_t *, size_t)"
      );
      this._cdb_free_result = this._lib.func("void cdb_free_result(cdb_result_t *)");
      this._cdb_heap_bytes_used = this._lib.func("size_t cdb_heap_bytes_used(void *)");
      this._cdb_pool_unique_count = this._lib.func(
        "size_t cdb_pool_unique_count(void *, const char *, const char *)"
      );
      this._cdb_last_error = this._lib.func("const char *cdb_last_error(void *)");
      this._handle = this._cdb_open(dataDir);
      if (!this._handle) {
        throw new Error("Failed to open Custom DB handle");
      }
      this._mode = "koffi";
    } else {
      // Graceful fallback via HTTP/Python ctypes bridge
      this._mode = "bridge";
      this._ops = [];
    }
  }

  _runBridge(op, payload) {
    const pySdk = path.resolve(__dirname, "..", "python");
    const script = [
      "import json, sys",
      `sys.path.insert(0, ${JSON.stringify(pySdk)})`,
      "from customdb import CustomDB",
      "req = json.loads(sys.stdin.read())",
      "with CustomDB(req['dataDir']) as db:",
      "    for s in req.get('history', []):",
      "        fn, args = s['op'], s['args']",
      "        getattr(db, fn)(*args)",
      "    out = getattr(db, req['op'])(*req['args'])",
      "    print(json.dumps({'ok': True, 'result': out}))",
    ].join("\n");
    const res = spawnSync("python3", ["-c", script], {
      input: JSON.stringify({ dataDir: this.dataDir, history: this._ops, op, args: payload }),
      encoding: "utf8",
    });
    if (res.status !== 0) {
      throw new Error(res.stderr || "CustomDB bridge execution failed");
    }
    const parsed = JSON.parse(res.stdout.trim());
    return parsed.result;
  }

  exec(sql) {
    if (this._mode === "koffi") {
      const r = this._cdb_exec(this._handle, sql);
      const err = this._cdb_last_error(this._handle);
      const out = r.count > 0 ? koffi.decode(r.row_ids, "uint32_t", r.count) : [];
      this._cdb_free_result(r);
      if (err) throw new Error(err);
      return Array.from(out);
    }
    const r = this._runBridge("exec", [sql]);
    this._ops.push({ op: "exec", args: [sql] });
    return r;
  }

  insertTags(table, col, rowId, tags, metas = null) {
    if (this._mode === "koffi") {
      const rc = this._cdb_insert_tags_meta(
        this._handle, table, col, rowId, tags, metas, tags.length
      );
      if (rc !== 0) throw new Error(this._cdb_last_error(this._handle));
      return;
    }
    this._runBridge("insert_tags", [table, col, rowId, tags, metas]);
    this._ops.push({ op: "insert_tags", args: [table, col, rowId, tags, metas] });
  }

  appendTag(table, col, rowId, tag, meta = 0) {
    if (this._mode === "koffi") {
      const rc = this._cdb_append_tag_meta(this._handle, table, col, rowId, tag, meta);
      if (rc !== 0) throw new Error(this._cdb_last_error(this._handle));
      return;
    }
    this._runBridge("append_tag", [table, col, rowId, tag, meta]);
    this._ops.push({ op: "append_tag", args: [table, col, rowId, tag, meta] });
  }

  removeTag(table, col, rowId, tag) {
    if (this._mode === "koffi") {
      const rc = this._cdb_remove_tag(this._handle, table, col, rowId, tag);
      if (rc !== 0) throw new Error(this._cdb_last_error(this._handle));
      return;
    }
    this._runBridge("remove_tag", [table, col, rowId, tag]);
    this._ops.push({ op: "remove_tag", args: [table, col, rowId, tag] });
  }

  intersectTags(table, col, tags) {
    if (this._mode === "koffi") {
      const r = this._cdb_intersect_tags(this._handle, table, col, tags, tags.length);
      const err = this._cdb_last_error(this._handle);
      const out = r.count > 0 ? koffi.decode(r.row_ids, "uint32_t", r.count) : [];
      this._cdb_free_result(r);
      if (err) throw new Error(err);
      return Array.from(out);
    }
    return this._runBridge("intersect_tags", [table, col, tags]);
  }

  heapBytesUsed() {
    if (this._mode === "koffi") {
      return Number(this._cdb_heap_bytes_used(this._handle));
    }
    return this._runBridge("heap_bytes_used", []);
  }

  poolUniqueCount(table = null, col = null) {
    if (this._mode === "koffi") {
      return Number(this._cdb_pool_unique_count(this._handle, table, col));
    }
    return this._runBridge("pool_unique_count", [table, col]);
  }

  close() {
    if (!this._closed && this._mode === "koffi" && this._handle) {
      this._cdb_close(this._handle);
      this._handle = null;
    }
    this._closed = true;
  }
}

module.exports = { CustomDB };
