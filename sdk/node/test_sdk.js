"use strict";

const assert = require("assert");
const fs = require("fs");
const os = require("os");
const path = require("path");
const { CustomDB } = require("./index");

const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "cdb_node_sdk_"));
const db = new CustomDB(tmpDir);

try {
  db.exec("CREATE TABLE items (id INT PRIMARY KEY, tags MULTI INT);");
  db.insertTags("items", "tags", 0, [10, 20, 30], [1, 2, 3]);
  db.insertTags("items", "tags", 1, [20, 30, 40]);
  assert.strictEqual(db.poolUniqueCount("items", "tags"), 4);

  db.appendTag("items", "tags", 1, 50, 5);
  assert.strictEqual(db.poolUniqueCount("items", "tags"), 5);

  db.removeTag("items", "tags", 0, 10);
  assert.strictEqual(db.poolUniqueCount("items", "tags"), 4);

  assert.deepStrictEqual(db.intersectTags("items", "tags", [20, 30]), [0, 1]);
  assert.ok(db.heapBytesUsed() > 0);
  console.log("Node.js SDK tests passed!");
} finally {
  db.close();
  fs.rmSync(tmpDir, { recursive: true, force: true });
}
