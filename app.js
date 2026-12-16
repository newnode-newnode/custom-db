// Custom DB — Web Workbench Controller
// Zero-Dependency ES6 JavaScript

const ENGINE_MODE = {
  NATIVE: 'NATIVE',
  JS_SANDBOX: 'JS_SANDBOX'
};

// In-Browser JS Fallback Engine

class JsPooledValue {
  constructor(id, val, hexAddr) {
    this.value_id = id;
    this.data = val;
    this.ref_count = 1;
    this.row_ids = [];
    this.addr = hexAddr;
  }

  addRowId(rId) {
    if (!this.row_ids.includes(rId)) {
      this.row_ids.push(rId);
      this.row_ids.sort((a, b) => a - b);
    }
  }

  removeRowId(rId) {
    const idx = this.row_ids.indexOf(rId);
    if (idx !== -1) this.row_ids.splice(idx, 1);
  }
}

class JsCell {
  constructor(hexAddr, cap = 1) {
    this.addr = hexAddr;
    this.items = []; // Contiguous array of JsPooledValue pointers
    this.capacity = cap;
    this.state = 0; // 0 = NULL, 1 = EMPTY_LIST [], 2 = POPULATED
  }

  containsValue(v) {
    return this.items.some(pv => pv.data === v);
  }
}

class JsTable {
  constructor(name, id) {
    this.name = name;
    this.table_id = id;
    this.columns = [];
    this.col_map = {};
    this.pools = {}; // colName -> Map<val, JsPooledValue>
    this.rows = [];
    this.free_row_slots = [];
  }

  addColumn(col) {
    if (this.col_map[col.name] !== undefined) {
      throw new Error(`Error: column '${col.name}' already exists in table '${this.name}'`);
    }
    const idx = this.columns.length;
    this.columns.push(col);
    this.col_map[col.name] = idx;
    this.pools[col.name] = new Map();
  }

  dropColumn(colName) {
    const idx = this.col_map[colName];
    if (idx === undefined) {
      throw new Error(`Error: column '${colName}' not found in table '${this.name}'`);
    }
    // Release pool and clean rows
    for (const r of this.rows) {
      if (r && !r.is_deleted && r.cells[colName]) {
        for (const pv of r.cells[colName].items) {
          pv.ref_count--;
          pv.removeRowId(r.row_id);
        }
        delete r.cells[colName];
        if (r.col_count > 0) r.col_count--;
      }
    }
    delete this.pools[colName];
    this.columns.splice(idx, 1);
    this.col_map = {};
    this.columns.forEach((c, i) => { this.col_map[c.name] = i; });
  }
}

class JsHeapEngine {
  static baseAddr = 0x7ffee12a3000n;
  static nextValId = 1;

  static allocHex(step = 32) {
    JsHeapEngine.baseAddr += BigInt(step);
    return '0x' + JsHeapEngine.baseAddr.toString(16);
  }

  constructor() {
    this.reset();
  }

  reset() {
    this.catalog = {};
    this.current_tx_id = 1;
    this.active_tx = { active: false, tx_id: 0 };
    this.wal_frames = [];
    this.logs = [];
    this.wal_lsn = 1;
    this.seedDefaultData();
  }

  seedDefaultData() {
    const initSql = `
CREATE TABLE depts (id INT PRIMARY KEY, name STRING NOT NULL);
INSERT INTO depts VALUES (1, "Engineering");
INSERT INTO depts VALUES (2, "Design");
CREATE TABLE users (id INT PRIMARY KEY, name STRING NOT NULL, tags MULTI INT, dept_id INT REFERENCES depts(id) ON DELETE RESTRICT);
INSERT INTO users VALUES (1, "Alice", [10, 12, 100], 1);
INSERT INTO users VALUES (2, "Bob", [11, 12, 109], 1);
INSERT INTO users VALUES (3, "Charlie", [12, 50], 1);
INSERT INTO users VALUES (4, "David", [10, 99], 2);
`;
    this.executeBatch(initSql);
  }

  executeBatch(sql) {
    const stmts = sql.split(';').map(s => s.trim()).filter(s => s.length > 0);
    let lastRes = { ok: true, logs: [] };
    this.logs = [];

    for (const stmt of stmts) {
      try {
        const r = this.executeStatement(stmt);
        lastRes = r;
      } catch (err) {
        return { ok: false, error: err.message, logs: this.logs };
      }
    }
    return { ...lastRes, ok: true, logs: this.logs };
  }

  executeStatement(stmt) {
    // Meta commands
    if (stmt.startsWith('.')) {
      return this.executeMeta(stmt);
    }

    const upper = stmt.toUpperCase();

    // Transactions
    if (upper === 'BEGIN' || upper === 'BEGIN TRANSACTION') {
      if (this.active_tx.active) throw new Error("Error: cannot start a transaction within a transaction");
      this.active_tx.active = true;
      this.active_tx.tx_id = this.current_tx_id++;
      this.recordWal('BEGIN_TX', 'BEGIN');
      this.logs.push(`[TX BEGIN] Started transaction TxID=${this.active_tx.tx_id}`);
      return { ok: true, logs: this.logs };
    }

    if (upper === 'COMMIT') {
      if (!this.active_tx.active) throw new Error("Error: cannot commit - no transaction is active");
      this.recordWal('COMMIT_TX', 'COMMIT');
      this.logs.push(`[TX COMMIT] Committed transaction TxID=${this.active_tx.tx_id}`);
      this.active_tx.active = false;
      return { ok: true, logs: this.logs };
    }

    if (upper === 'ROLLBACK') {
      if (!this.active_tx.active) throw new Error("Error: cannot rollback - no transaction is active");
      this.recordWal('ROLLBACK_TX', 'ROLLBACK');
      this.logs.push(`[TX ROLLBACK] Rolled back transaction TxID=${this.active_tx.tx_id}`);
      this.active_tx.active = false;
      return { ok: true, logs: this.logs };
    }

    // CREATE TABLE
    if (upper.startsWith('CREATE TABLE')) {
      return this.handleCreateTable(stmt);
    }

    // DROP TABLE
    if (upper.startsWith('DROP TABLE')) {
      return this.handleDropTable(stmt);
    }

    // ALTER TABLE
    if (upper.startsWith('ALTER TABLE')) {
      return this.handleAlterTable(stmt);
    }

    // INSERT INTO
    if (upper.startsWith('INSERT INTO')) {
      return this.handleInsert(stmt);
    }

    // UPDATE
    if (upper.startsWith('UPDATE')) {
      return this.handleUpdate(stmt);
    }

    // DELETE FROM
    if (upper.startsWith('DELETE FROM')) {
      return this.handleDelete(stmt);
    }

    // SELECT
    if (upper.startsWith('SELECT')) {
      return this.handleSelect(stmt);
    }

    throw new Error(`SyntaxError: Unrecognized statement: ${stmt}`);
  }

  handleCreateTable(stmt) {
    const ifNotExists = stmt.toUpperCase().includes('IF NOT EXISTS');
    const clean = stmt.replace(/CREATE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?/i, '').trim();
    const lparen = clean.indexOf('(');
    const rparen = clean.lastIndexOf(')');
    const tableName = clean.substring(0, lparen).trim();

    // Table Overwrite Guard
    if (this.catalog[tableName]) {
      if (ifNotExists) {
        this.logs.push(`[TRIGGER] Table '${tableName}' already exists (IF NOT EXISTS skipped)`);
        return { ok: true, logs: this.logs };
      }
      throw new Error(`Error: table ${tableName} already exists`);
    }

    const table = new JsTable(tableName, Object.keys(this.catalog).length + 1);
    const colsPart = clean.substring(lparen + 1, rparen).trim();
    const colDefs = colsPart.split(',').map(c => c.trim()).filter(c => c.length > 0);

    for (const cdef of colDefs) {
      const parts = cdef.split(/\s+/);
      const cname = parts[0];
      const isMulti = parts.includes('MULTI');
      const isPK = cdef.toUpperCase().includes('PRIMARY KEY');
      const isNotNull = isPK || cdef.toUpperCase().includes('NOT NULL');
      const isUnique = isPK || cdef.toUpperCase().includes('UNIQUE');

      let refTable = '';
      let refCol = '';
      let onCascade = cdef.toUpperCase().includes('ON DELETE CASCADE');
      const refIdx = parts.findIndex(p => p.toUpperCase() === 'REFERENCES');
      if (refIdx !== -1 && parts[refIdx + 1]) {
        const refRaw = parts[refIdx + 1];
        const match = refRaw.match(/([a-zA-Z0-9_]+)(\(([a-zA-Z0-9_]+)\))?/);
        if (match) {
          refTable = match[1];
          refCol = match[3] || 'id';
        }
      }

      table.addColumn({
        name: cname,
        type: parts.find(p => ['INT', 'STRING', 'DOUBLE'].includes(p.toUpperCase())) || 'INT',
        is_multi: isMulti,
        primary_key: isPK,
        not_null: isNotNull,
        unique: isUnique,
        references_table: refTable,
        references_col: refCol,
        on_delete_cascade: onCascade
      });
    }

    this.catalog[tableName] = table;
    this.recordWal('CREATE_TABLE', tableName);
    this.logs.push(`[TRIGGER] Created table '${tableName}' with ${table.columns.length} columns`);
    return { ok: true, logs: this.logs };
  }

  handleDropTable(stmt) {
    const ifExists = stmt.toUpperCase().includes('IF EXISTS');
    const tblName = stmt.replace(/DROP\s+TABLE\s+(IF\s+EXISTS\s+)?/i, '').trim();

    if (!this.catalog[tblName]) {
      if (ifExists) {
        this.logs.push(`[TRIGGER] Table '${tblName}' does not exist (IF EXISTS skipped)`);
        return { ok: true, logs: this.logs };
      }
      throw new Error(`Error: no such table: ${tblName}`);
    }

    delete this.catalog[tblName];
    this.recordWal('DROP_TABLE', tblName);
    this.logs.push(`[TRIGGER] Dropped table '${tblName}' cleanly.`);
    return { ok: true, logs: this.logs };
  }

  handleAlterTable(stmt) {
    const clean = stmt.replace(/ALTER\s+TABLE\s+/i, '').trim();
    const parts = clean.split(/\s+/);
    const tblName = parts[0];
    const table = this.catalog[tblName];
    if (!table) throw new Error(`Error: no such table: ${tblName}`);

    const action = parts[1].toUpperCase();
    if (action === 'ADD') {
      const colName = parts[parts.indexOf('ADD') + (parts.includes('COLUMN') ? 2 : 1)];
      const type = parts.find(p => ['STRING', 'INT', 'DOUBLE'].includes(p.toUpperCase())) || 'STRING';
      const isMulti = clean.toUpperCase().includes('MULTI');
      table.addColumn({ name: colName, type, is_multi: isMulti });
      this.recordWal('ALTER_TABLE_ADD', `${tblName} ADD ${colName}`);
      this.logs.push(`[ALTER TABLE] Added column '${colName}' in O(1)`);
      return { ok: true, logs: this.logs };
    } else if (action === 'DROP') {
      const colName = parts[parts.indexOf('DROP') + (parts.includes('COLUMN') ? 2 : 1)];
      table.dropColumn(colName);
      this.recordWal('ALTER_TABLE_DROP', `${tblName} DROP ${colName}`);
      this.logs.push(`[ALTER TABLE] Dropped column '${colName}'`);
      return { ok: true, logs: this.logs };
    }
    throw new Error("Invalid ALTER TABLE action");
  }

  handleInsert(stmt) {
    const clean = stmt.replace(/INSERT\s+INTO\s+/i, '').trim();
    const parenValues = clean.indexOf('VALUES');
    if (parenValues === -1) throw new Error("Expected VALUES in INSERT");

    const tablePart = clean.substring(0, parenValues).trim();
    const valuesPart = clean.substring(parenValues + 6).trim();

    const tblName = tablePart.split(/\s+/)[0];
    const table = this.catalog[tblName];
    if (!table) throw new Error(`Error: no such table: ${tblName}`);

    const rawValues = this.parseValuesList(valuesPart);

    if (rawValues.length !== table.columns.length) {
      throw new Error(`Error: table ${tblName} has ${table.columns.length} columns but ${rawValues.length} values were supplied`);
    }

    // Allocate row slot
    let slotId = 0;
    if (table.free_row_slots.length > 0) {
      slotId = table.free_row_slots.pop();
    } else {
      slotId = table.rows.length;
      table.rows.push(null);
    }

    const row = {
      row_id: slotId,
      addr: JsHeapEngine.allocHex(48),
      created_tx: this.active_tx.tx_id,
      expired_tx: 99999999,
      col_count: table.columns.length,
      cells: {},
      is_deleted: false
    };

    // Pre-commit validation & insertion
    for (let c = 0; c < table.columns.length; c++) {
      const col = table.columns[c];
      const valObj = rawValues[c];

      // Intra-cell duplicate verification
      if (col.is_multi && Array.isArray(valObj)) {
        const set = new Set();
        for (const v of valObj) {
          if (set.has(v)) {
            throw new Error(`Error: duplicate value in multivalued cell: ${v}`);
          }
          set.add(v);
        }
      }

      // PK & Unique Check
      if ((col.primary_key || col.unique) && valObj !== null) {
        const pool = table.pools[col.name];
        const existing = pool.get(valObj);
        if (existing && existing.ref_count > 0) {
          throw new Error(`Error: UNIQUE constraint failed: ${tblName}.${col.name}`);
        }
      }

      // Foreign Key Check
      if (col.references_table && valObj !== null) {
        const refTbl = this.catalog[col.references_table];
        if (!refTbl) throw new Error(`Error: foreign key references non-existent table ${col.references_table}`);
        const refPool = refTbl.pools[col.references_col || 'id'];
        const refPv = refPool ? refPool.get(valObj) : null;
        if (!refPv || refPv.ref_count <= 0) {
          throw new Error(`Error: FOREIGN KEY constraint failed: ${tblName}.${col.name}`);
        }
      }

      // Contiguous 16-byte Cell
      const cell = new JsCell(JsHeapEngine.allocHex(16), col.is_multi ? 4 : 1);
      const pool = table.pools[col.name];

      if (valObj === null) {
        cell.state = 0;
      } else if (Array.isArray(valObj) && valObj.length === 0) {
        cell.state = 1; // []
      } else {
        cell.state = 2; // POPULATED
        const itemsToInsert = Array.isArray(valObj) ? valObj : [valObj];
        for (const it of itemsToInsert) {
          let pv = pool.get(it);
          let isNew = false;
          if (!pv) {
            isNew = true;
            pv = new JsPooledValue(JsHeapEngine.nextValId++, it, JsHeapEngine.allocHex(72));
            pool.set(it, pv);
          } else {
            pv.ref_count++;
          }
          pv.addRowId(row.row_id);
          cell.items.push(pv);
          this.logs.push(`${isNew ? '[POOL MISS MALLOC]' : '[POOL HIT INTERN]'} ${col.name}=${it} at ${pv.addr} (ref_count=${pv.ref_count})`);
        }
      }
      row.cells[col.name] = cell;
    }

    table.rows[slotId] = row;
    this.recordWal('INSERT', `${tblName} ${slotId}`);
    this.logs.push(`[INSERT] Inserted RowID=${slotId} into '${tblName}'`);
    return { ok: true, logs: this.logs };
  }

  handleUpdate(stmt) {
    const clean = stmt.replace(/UPDATE\s+/i, '').trim();
    const setIdx = clean.toUpperCase().indexOf('SET');
    const tblName = clean.substring(0, setIdx).trim();
    const table = this.catalog[tblName];
    if (!table) throw new Error(`Error: no such table: ${tblName}`);

    const whereIdx = clean.toUpperCase().indexOf('WHERE');
    const setPart = whereIdx !== -1 ? clean.substring(setIdx + 3, whereIdx).trim() : clean.substring(setIdx + 3).trim();
    const wherePart = whereIdx !== -1 ? clean.substring(whereIdx + 5).trim() : '';

    const setTokens = setPart.split(/\s+/);
    const colName = setTokens[0];
    const pool = table.pools[colName];

    let countUpdated = 0;
    for (const row of table.rows) {
      if (!row || row.is_deleted) continue;
      if (this.evalWhere(wherePart, row)) {
        const cell = row.cells[colName];

        if (setTokens[1].toUpperCase() === 'APPEND') {
          const appendVal = this.parseLiteral(setTokens[2]);
          if (cell.containsValue(appendVal)) {
            throw new Error(`Error: duplicate value in multivalued cell: ${appendVal}`);
          }
          let pv = pool.get(appendVal);
          if (!pv) {
            pv = new JsPooledValue(JsHeapEngine.nextValId++, appendVal, JsHeapEngine.allocHex(72));
            pool.set(appendVal, pv);
          } else {
            pv.ref_count++;
          }
          pv.addRowId(row.row_id);
          cell.items.push(pv);
          cell.state = 2;
          this.logs.push(`[CoW APPEND] Interned ${appendVal} into RowID=${row.row_id}`);
        } else if (setTokens[1].toUpperCase() === 'REMOVE') {
          const removeVal = this.parseLiteral(setTokens[2]);
          const idx = cell.items.findIndex(pv => pv.data === removeVal);
          if (idx !== -1) {
            const oldPv = cell.items.splice(idx, 1)[0];
            oldPv.ref_count--;
            oldPv.removeRowId(row.row_id);
            if (oldPv.ref_count <= 0) pool.delete(oldPv.data);
            if (cell.items.length === 0) cell.state = 1;
            this.logs.push(`[CoW REMOVE] Released ${removeVal} from RowID=${row.row_id}`);
          }
        } else if (setTokens[1] === '=') {
          const newVal = setTokens[2].toUpperCase() === 'NULL' ? null : this.parseLiteral(setTokens[2]);
          // Release old
          for (const oldPv of cell.items) {
            oldPv.ref_count--;
            oldPv.removeRowId(row.row_id);
            if (oldPv.ref_count <= 0) pool.delete(oldPv.data);
          }
          cell.items = [];
          if (newVal === null) {
            cell.state = 0;
          } else {
            let pv = pool.get(newVal);
            if (!pv) {
              pv = new JsPooledValue(JsHeapEngine.nextValId++, newVal, JsHeapEngine.allocHex(72));
              pool.set(newVal, pv);
            } else {
              pv.ref_count++;
            }
            pv.addRowId(row.row_id);
            cell.items.push(pv);
            cell.state = 2;
          }
          this.logs.push(`[CoW SWAP] Replaced cell in RowID=${row.row_id}`);
        }
        countUpdated++;
      }
    }

    this.recordWal('UPDATE', tblName);
    this.logs.push(`[UPDATE] Updated ${countUpdated} rows in '${tblName}'`);
    return { ok: true, logs: this.logs };
  }

  handleDelete(stmt) {
    const clean = stmt.replace(/DELETE\s+FROM\s+/i, '').trim();
    const whereIdx = clean.toUpperCase().indexOf('WHERE');
    const tblName = whereIdx !== -1 ? clean.substring(0, whereIdx).trim() : clean.trim();
    const wherePart = whereIdx !== -1 ? clean.substring(whereIdx + 5).trim() : '';

    const table = this.catalog[tblName];
    if (!table) throw new Error(`Error: no such table: ${tblName}`);

    let countDeleted = 0;
    for (const row of table.rows) {
      if (!row || row.is_deleted) continue;
      if (this.evalWhere(wherePart, row)) {
        // Restrict check
        for (const otherT of Object.values(this.catalog)) {
          for (const col of otherT.columns) {
            if (col.references_table === tblName) {
              const pkCell = row.cells.id;
              if (pkCell && pkCell.items.length > 0) {
                const pkVal = pkCell.items[0].data;
                const fkPool = otherT.pools[col.name];
                const fkPv = fkPool ? fkPool.get(pkVal) : null;
                if (fkPv && fkPv.ref_count > 0) {
                  throw new Error(`Error: FOREIGN KEY constraint failed (ON DELETE RESTRICT): referenced by table ${otherT.name}`);
                }
              }
            }
          }
        }

        // Deallocate row
        for (const cname of Object.keys(row.cells)) {
          const cell = row.cells[cname];
          const pool = table.pools[cname];
          for (const pv of cell.items) {
            pv.ref_count--;
            pv.removeRowId(row.row_id);
            if (pv.ref_count <= 0) {
              pool.delete(pv.data);
              this.logs.push(`[POOL FREE] RefCount hit 0: deallocated pooled value from column ${cname}`);
            }
          }
          cell.items = [];
        }
        row.is_deleted = true;
        table.free_row_slots.push(row.row_id);
        this.logs.push(`[SLOT RECYCLE] RowID=${row.row_id} returned to free_row_slots stack`);
        countDeleted++;
      }
    }

    this.recordWal('DELETE', tblName);
    this.logs.push(`[DELETE] Deleted ${countDeleted} rows from '${tblName}'`);
    return { ok: true, logs: this.logs };
  }

  handleSelect(stmt) {
    const clean = stmt.replace(/SELECT\s+\*\s+FROM\s+/i, '').trim();
    const whereIdx = clean.toUpperCase().indexOf('WHERE');
    const tblName = whereIdx !== -1 ? clean.substring(0, whereIdx).trim() : clean.trim();
    const wherePart = whereIdx !== -1 ? clean.substring(whereIdx + 5).trim() : '';

    const table = this.catalog[tblName];
    if (!table) throw new Error(`Error: no such table: ${tblName}`);

    const matched = [];
    for (const row of table.rows) {
      if (row && !row.is_deleted && this.evalWhere(wherePart, row)) {
        matched.push(row);
      }
    }
    this.logs.push(`[SELECT] Executed SELECT * FROM ${tblName} (Returned ${matched.length} rows)`);
    return { ok: true, logs: this.logs, rows: matched, is_select: true, matched_row_ids: matched.map(r => r.row_id) };
  }

  evalWhere(whereStr, row) {
    if (!whereStr) return true;
    const parts = whereStr.trim().split(/\s+/);
    const col = parts[0];
    const cell = row.cells[col];
    if (!cell) return false;

    if (parts[1].toUpperCase() === 'CONTAINS') {
      const v = this.parseLiteral(parts[2]);
      return cell.containsValue(v);
    }
    if (parts[1] === '=') {
      const v = this.parseLiteral(parts[2]);
      return cell.items.some(pv => pv.data === v);
    }
    if (parts[1].toUpperCase() === 'IS' && parts[2]?.toUpperCase() === 'NULL') {
      return cell.state === 0;
    }
    if (parts[1].toUpperCase() === 'IS' && parts[2]?.toUpperCase() === 'NOT' && parts[3]?.toUpperCase() === 'NULL') {
      return cell.state !== 0;
    }
    return true;
  }

  parseValuesList(str) {
    const clean = str.trim().replace(/^\(/, '').replace(/\)$/, '').trim();
    const items = [];
    let cur = '';
    let inBracket = false;
    let inQuote = false;

    for (let i = 0; i < clean.length; i++) {
      const ch = clean[i];
      if (ch === '"' || ch === '\'') inQuote = !inQuote;
      if (ch === '[' && !inQuote) inBracket = true;
      if (ch === ']' && !inQuote) inBracket = false;

      if (ch === ',' && !inBracket && !inQuote) {
        items.push(this.parseSingleValue(cur.trim()));
        cur = '';
      } else {
        cur += ch;
      }
    }
    if (cur.trim()) items.push(this.parseSingleValue(cur.trim()));
    return items;
  }

  parseSingleValue(vstr) {
    if (vstr.toUpperCase() === 'NULL') return null;
    if (vstr.startsWith('[') && vstr.endsWith(']')) {
      const inner = vstr.slice(1, -1).trim();
      if (!inner) return [];
      return inner.split(',').map(s => this.parseLiteral(s.trim()));
    }
    return this.parseLiteral(vstr);
  }

  parseLiteral(val) {
    if (val.startsWith('"') && val.endsWith('"')) return val.slice(1, -1);
    if (val.startsWith('\'') && val.endsWith('\'')) return val.slice(1, -1);
    if (!isNaN(val)) return Number(val);
    return val;
  }

  recordWal(op, payload) {
    this.wal_frames.push({
      lsn: this.wal_lsn++,
      crc32: '0x' + Math.floor(Math.random() * 0xFFFFFFFF).toString(16),
      op_type: op,
      tx_id: this.active_tx.tx_id,
      payload
    });
  }

  executeMeta(cmd) {
    const parts = cmd.split(/\s+/);
    const m = parts[0].slice(1).toUpperCase();

    if (m === 'MODE') {
      const target = parts[1] ? parts[1].toLowerCase() : 'box';
      if (!['csv', 'box', 'column', 'table', 'json'].includes(target)) {
        throw new Error("Error: mode should be one of: box, column, csv, json, table");
      }
      this.logs.push(`Output mode set to ${target}`);
      return { ok: true, logs: this.logs };
    }

    if (m === 'DUMP') {
      let out = "PRAGMA foreign_keys=OFF;\nBEGIN TRANSACTION;\n";
      for (const t of Object.values(this.catalog)) {
        out += `CREATE TABLE ${t.name} (`;
        out += t.columns.map(c => `${c.name} ${c.is_multi ? 'MULTI ' : ''}${c.type}${c.primary_key ? ' PRIMARY KEY' : ''}${c.references_table ? ` REFERENCES ${c.references_table}(${c.references_col})` : ''}`).join(', ');
        out += ');\n';
        for (const r of t.rows) {
          if (!r || r.is_deleted) continue;
          out += `INSERT INTO ${t.name} VALUES (`;
          out += t.columns.map(c => {
            const cell = r.cells[c.name];
            if (!cell || cell.state === 0) return 'NULL';
            if (cell.state === 1) return '[]';
            const vals = cell.items.map(it => typeof it.data === 'string' ? `"${it.data}"` : it.data).join(', ');
            return c.is_multi ? `[${vals}]` : vals;
          }).join(', ');
          out += ');\n';
        }
      }
      out += 'COMMIT;\n';
      this.logs.push(out);
      return { ok: true, logs: this.logs };
    }

    if (m === 'HELP') {
      let out =
        ".backup ?DB? FILE      Backup DB into FILE\n" +
        ".checkpoint            Flush WAL frames into checkpoint (db.ckpt)\n" +
        ".dump ?TABLE?          Render database content as SQL\n" +
        ".help                  Show this help text\n" +
        ".indexes ?TABLE?       Show column index statistics\n" +
        ".mode MODE             Set output mode (box, column, csv)\n" +
        ".schema ?PATTERN?      Show the CREATE statements matching PATTERN\n" +
        ".stats                 Show memory watermark and pool statistics\n" +
        ".tables                List names of tables\n" +
        ".wal                   Inspect Write-Ahead Log frames (db.wal)";
      this.logs.push(out);
      return { ok: true, logs: this.logs };
    }

    if (m === 'TABLES') {
      let out = "Active Tables in Catalog:\n";
      for (const tname of Object.keys(this.catalog)) {
        const t = this.catalog[tname];
        const activeCount = t.rows.filter(r => r && !r.is_deleted).length;
        out += `  &bull; ${tname} (${t.columns.length} columns, ${activeCount} active rows)\n`;
      }
      this.logs.push(out);
      return { ok: true, logs: this.logs };
    }

    if (m === 'SCHEMA') {
      let out = "";
      for (const t of Object.values(this.catalog)) {
        out += `CREATE TABLE ${t.name} (\n`;
        out += t.columns.map(c => `  ${c.name} ${c.is_multi ? 'MULTI ' : ''}${c.type}${c.primary_key ? ' PRIMARY KEY' : ''}${c.references_table ? ` REFERENCES ${c.references_table}(${c.references_col})` : ''}`).join(',\n');
        out += '\n);\n';
      }
      this.logs.push(out);
      return { ok: true, logs: this.logs };
    }

    if (m === 'STATS') {
      let out = "Database Statistics (JS Sandbox):\n";
      out += `Active Tables: ${Object.keys(this.catalog).length}\n`;
      out += `WAL LSN: ${this.wal_lsn} (Frames: ${this.wal_frames.length})\n`;
      this.logs.push(out);
      return { ok: true, logs: this.logs };
    }

    if (m === 'WAL') {
      let out = `WAL Frames (${this.wal_frames.length}):\n`;
      for (const f of this.wal_frames) {
        out += `LSN=${f.lsn} | CRC32=${f.crc32} | Op=${f.op_type} | TxID=${f.tx_id} | ${f.payload}\n`;
      }
      this.logs.push(out);
      return { ok: true, logs: this.logs };
    }

    throw new Error(`Unknown meta-command: .${m}`);
  }

  getCatalogState(qres = { ok: true, logs: [] }) {
    const tablesObj = {};
    let totalCells = 0;
    let totalPooled = 0;
    let activeRefs = 0;

    for (const [tname, t] of Object.entries(this.catalog)) {
      const activeRows = t.rows.filter(r => r && !r.is_deleted);
      totalCells += activeRows.length * t.columns.length;

      const colPoolsObj = {};
      for (const [cname, pool] of Object.entries(t.pools)) {
        colPoolsObj[cname] = [];
        totalPooled += pool.size;
        for (const pv of pool.values()) {
          activeRefs += pv.ref_count;
          colPoolsObj[cname].push({
            value_id: pv.value_id,
            addr: pv.addr,
            ref_count: pv.ref_count,
            value: typeof pv.data === 'string' ? `"${pv.data}"` : pv.data,
            row_ids: [...pv.row_ids]
          });
        }
      }

      const rowsArr = [];
      for (const r of activeRows) {
        const cellsObj = {};
        for (const c of t.columns) {
          const cell = r.cells[c.name];
          if (cell) {
            cellsObj[c.name] = {
              addr: cell.addr,
              state: cell.state,
              count: cell.items.length,
              capacity: cell.capacity,
              items: cell.items.map(pv => ({
                target_addr: pv.addr,
                value_id: pv.value_id,
                value: typeof pv.data === 'string' ? `"${pv.data}"` : pv.data
              }))
            };
          } else {
            cellsObj[c.name] = { addr: '0x0', state: 0, count: 0, capacity: 0, items: [] };
          }
        }

        rowsArr.push({
          row_id: r.row_id,
          addr: r.addr,
          created_tx: r.created_tx,
          expired_tx: r.expired_tx,
          col_count: r.col_count,
          cells: cellsObj
        });
      }

      tablesObj[tname] = {
        name: t.name,
        table_id: t.table_id,
        columns: t.columns,
        column_pools: colPoolsObj,
        rows: rowsArr,
        free_row_slots: [...t.free_row_slots]
      };
    }

    return {
      ok: qres.ok !== false,
      error: qres.error || '',
      active_tx_id: this.active_tx.tx_id,
      metrics: {
        sizeof_Cell: 16,
        sizeof_PooledValue: 72,
        allocated_heap_bytes: totalCells * 16 + totalPooled * 72,
        max_quota_bytes: 536870912,
        active_tables_count: Object.keys(this.catalog).length,
        total_cells_count: totalCells,
        total_pooled_values: totalPooled,
        active_refs_sum: activeRefs,
        wal_lsn: this.wal_lsn,
        wal_frames_count: this.wal_frames.length
      },
      logs: qres.logs || this.logs,
      is_select: qres.is_select || false,
      matched_row_ids: qres.matched_row_ids || [],
      tables: tablesObj
    };
  }
}

// 2. Dual-Engine Visualizer & Router Controller

class WorkbenchApp {
  constructor() {
    this.serverUrl = (window.location.protocol === 'http:' || window.location.protocol === 'https:')
      ? window.location.origin
      : 'http://127.0.0.1:8080';
    this.activeEngine = ENGINE_MODE.NATIVE;
    this.jsEngine = new JsHeapEngine();
    this.currentState = null;
    this.activeTable = 'users';

    this.replHistory = [];
    this.historyIdx = -1;
    this.outputMode = 'box';
    this.logHistory = [];

    // Viewport transform
    this.zoomLevel = 1.0;
    this.panX = 0;
    this.panY = 0;
    this.isPanning = false;

    this.initDOM();
    this.bindEvents();
    this.restoreUiCache();
    this.initRouter();
    this.detectEngine();
  }

  saveUiCache() {
    try {
      localStorage.setItem('customdb_repl_history', JSON.stringify(this.replHistory.slice(-200)));
      localStorage.setItem('customdb_output_mode', this.outputMode);
      if (this.replEntries) {
        localStorage.setItem('customdb_repl_entries_html', this.replEntries.innerHTML);
      }
      localStorage.setItem('customdb_logs', JSON.stringify(this.logHistory.slice(-500)));
    } catch (_) {
      // Ignore storage quota errors
    }
  }

  restoreUiCache() {
    try {
      const savedHistory = localStorage.getItem('customdb_repl_history');
      if (savedHistory) {
        const parsed = JSON.parse(savedHistory);
        if (Array.isArray(parsed)) this.replHistory = parsed;
      }
      const savedMode = localStorage.getItem('customdb_output_mode');
      if (savedMode) this.outputMode = savedMode;

      const savedEntries = localStorage.getItem('customdb_repl_entries_html');
      if (savedEntries && this.replEntries) {
        this.replEntries.innerHTML = savedEntries;
        if (this.replOutput) this.replOutput.scrollTop = this.replOutput.scrollHeight;
      }

      const savedLogs = localStorage.getItem('customdb_logs');
      if (savedLogs) {
        const logs = JSON.parse(savedLogs);
        if (Array.isArray(logs)) {
          logs.forEach(line => this.appendLogEntry(line, false));
        }
      }
    } catch (_) {
      // Ignore malformed cache
    }
  }

  initDOM() {
    // Header & Status
    this.statusPill = document.getElementById('engine-status-pill');
    this.statusText = document.getElementById('engine-status-text');
    this.btnReconnect = document.getElementById('btn-reconnect');
    this.btnAuthToken = document.getElementById('btn-auth-token');
    this.btnSwitchEngine = document.getElementById('btn-switch-engine');

    // Telemetry
    this.metricHeapBytes = document.getElementById('metric-heap-bytes');
    this.quotaMeterFill = document.getElementById('quota-meter-fill');
    this.metricUniquePooled = document.getElementById('metric-unique-pooled');
    this.metricActiveRefs = document.getElementById('metric-active-refs');
    this.metricWalLsn = document.getElementById('metric-wal-lsn');
    this.metricWalFrames = document.getElementById('metric-wal-frames');

    // Route views
    this.navTabs = document.querySelectorAll('.nav-tab');
    this.viewPanels = document.querySelectorAll('.view-panel');

    // CLI Route
    this.replOutput = document.getElementById('repl-output');
    this.replEntries = document.getElementById('repl-entries');
    this.replInput = document.getElementById('repl-input');
    this.replActiveLine = document.getElementById('repl-active-line');
    this.cliTerminalPane = document.getElementById('cli-terminal-pane');
    this.btnClearRepl = document.getElementById('btn-clear-repl');
    this.btnResetDb = document.getElementById('btn-reset-db');
    this.btnRefreshCatalog = document.getElementById('btn-refresh-catalog');
    this.catalogTree = document.getElementById('catalog-tree');
    this.presetButtons = document.querySelectorAll('.preset-btn');

    // Visualizer Route
    this.vizTableSelect = document.getElementById('viz-table-select');
    this.vizActiveTableBadge = document.getElementById('viz-active-table-badge');
    this.vizRowCountBadge = document.getElementById('viz-row-count-badge');
    this.logicalMatrixContainer = document.getElementById('logical-matrix-container');
    this.heapViewport = document.getElementById('heap-viewport');
    this.heapCanvas = document.getElementById('heap-canvas');
    this.svgCurvesGroup = document.getElementById('svg-curves-group');
    this.heapRowsList = document.getElementById('heap-rows-list');
    this.heapPoolsList = document.getElementById('heap-pools-list');

    this.btnZoomIn = document.getElementById('btn-zoom-in');
    this.btnZoomOut = document.getElementById('btn-zoom-out');
    this.btnZoomReset = document.getElementById('btn-zoom-reset');

    // Logs Route
    this.fullLogStream = document.getElementById('full-log-stream');
    this.logFilterChips = document.querySelectorAll('.filter-chip');
    this.btnClearTrace = document.getElementById('btn-clear-trace');

    // WAL Route
    this.walDialogLsn = document.getElementById('wal-dialog-lsn');
    this.walDialogFrames = document.getElementById('wal-dialog-frames');
    this.walFramesStream = document.getElementById('wal-frames-stream');
    this.btnCreateCheckpoint = document.getElementById('btn-create-checkpoint');
    this.btnCrashRecover = document.getElementById('btn-crash-recover');
    this.checkpointStatus = document.getElementById('checkpoint-status');

    // Schema Route
    this.alterAddTable = document.getElementById('alter-add-table');
    this.alterAddName = document.getElementById('alter-add-name');
    this.alterAddType = document.getElementById('alter-add-type');
    this.btnAlterAdd = document.getElementById('btn-alter-add');

    this.alterDropTable = document.getElementById('alter-drop-table');
    this.alterDropName = document.getElementById('alter-drop-name');
    this.btnAlterDrop = document.getElementById('btn-alter-drop');
    this.schemaTriggersMatrix = document.getElementById('schema-triggers-matrix');
    this.schemaStatusMsg = document.getElementById('schema-status-msg');
    this.activeLogFilter = 'ALL';

    // Modal
    this.modalOverlay = document.getElementById('node-inspector-modal');
    this.inspectTitle = document.getElementById('inspect-title');
    this.inspectBody = document.getElementById('inspect-body');
    this.btnCloseModal = document.getElementById('btn-close-modal');
  }

  bindEvents() {
    this.btnReconnect.addEventListener('click', () => this.detectEngine(true));
    if (this.btnAuthToken) {
      this.btnAuthToken.addEventListener('click', () => {
        const cur = localStorage.getItem('cdb_api_token') || '';
        const next = window.prompt('Enter API Bearer Token (leave empty to clear):', cur);
        if (next !== null) {
          if (next.trim()) {
            localStorage.setItem('cdb_api_token', next.trim());
          } else {
            localStorage.removeItem('cdb_api_token');
          }
          this.detectEngine(true);
        }
      });
    }
    this.btnSwitchEngine.addEventListener('click', () => this.toggleEngine());

    // REPL Focus & Keyboard
    if (this.cliTerminalPane) {
      this.cliTerminalPane.addEventListener('click', (e) => {
        if (!e.target.closest('.terminal-actions')) {
          this.replInput.focus();
        }
      });
    }

    const autoResizeRepl = () => {
      this.replInput.style.height = 'auto';
      this.replInput.style.height = `${this.replInput.scrollHeight}px`;
    };
    this.replInput.addEventListener('input', autoResizeRepl);

    this.replInput.addEventListener('keydown', (e) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'l') {
        e.preventDefault();
        this.clearTerminal();
      } else if (e.key === 'Enter' && !e.shiftKey) {
        e.preventDefault();
        this.runReplCommand();
      } else if (e.key === 'ArrowUp') {
        const val = this.replInput.value;
        const pos = this.replInput.selectionStart || 0;
        const onFirstLine = !val.slice(0, pos).includes('\n');
        if (onFirstLine) {
          e.preventDefault();
          if (this.historyIdx + 1 < this.replHistory.length) {
            this.historyIdx++;
            this.replInput.value = this.replHistory[this.replHistory.length - 1 - this.historyIdx];
            autoResizeRepl();
          }
        }
      } else if (e.key === 'ArrowDown') {
        const val = this.replInput.value;
        const pos = this.replInput.selectionStart || 0;
        const onLastLine = !val.slice(pos).includes('\n');
        if (onLastLine) {
          e.preventDefault();
          if (this.historyIdx > 0) {
            this.historyIdx--;
            this.replInput.value = this.replHistory[this.replHistory.length - 1 - this.historyIdx];
            autoResizeRepl();
          } else if (this.historyIdx === 0) {
            this.historyIdx = -1;
            this.replInput.value = '';
            autoResizeRepl();
          }
        }
      }
    });

    document.addEventListener('keydown', (e) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'l') {
        const cliView = document.getElementById('view-cli');
        if (cliView && cliView.classList.contains('active')) {
          e.preventDefault();
          this.clearTerminal();
        }
      }
    });

    this.btnClearRepl.addEventListener('click', () => this.clearTerminal(true));

    this.btnResetDb.addEventListener('click', () => this.resetDatabase());

    if (this.btnRefreshCatalog) {
      this.btnRefreshCatalog.addEventListener('click', () => this.refreshCatalog());
    }

    // Presets
    this.presetButtons.forEach(btn => {
      btn.addEventListener('click', () => this.handlePresetClick(btn.dataset.preset));
    });

    // Visualizer table selector
    this.vizTableSelect.addEventListener('change', (e) => {
      this.activeTable = e.target.value;
      this.renderVisualizer();
    });

    // Zoom & Pan
    this.btnZoomIn.addEventListener('click', () => this.setZoom(this.zoomLevel * 1.15));
    this.btnZoomOut.addEventListener('click', () => this.setZoom(this.zoomLevel / 1.15));
    this.btnZoomReset.addEventListener('click', () => { this.panX = 0; this.panY = 0; this.setZoom(1.0); });

    this.heapViewport.addEventListener('wheel', (e) => {
      if (e.ctrlKey || e.metaKey || e.altKey) {
        e.preventDefault();
        const factor = e.deltaY < 0 ? 1.1 : 0.9;
        this.setZoom(this.zoomLevel * factor);
      }
    }, { passive: false });

    this.heapViewport.addEventListener('mousedown', (e) => {
      if (e.target.closest('.cell-box-card') || e.target.closest('.pooled-value-card')) return;
      this.isPanning = true;
      this.startPanX = e.clientX - this.panX;
      this.startPanY = e.clientY - this.panY;
    });

    window.addEventListener('mousemove', (e) => {
      if (!this.isPanning) return;
      this.panX = e.clientX - this.startPanX;
      this.panY = e.clientY - this.startPanY;
      this.applyTransform();
    });

    window.addEventListener('mouseup', () => { this.isPanning = false; });

    // WAL & Durability Buttons
    this.btnCreateCheckpoint.addEventListener('click', () => this.createCheckpoint());
    this.btnCrashRecover.addEventListener('click', () => this.simulateCrashAndRecover());

    // Schema Evolution
    this.btnAlterAdd.addEventListener('click', async () => {
      const tbl = this.alterAddTable.value;
      const name = this.alterAddName.value.trim();
      const type = this.alterAddType.value;
      if (!tbl || !name) {
        this.setSchemaStatus('Enter a column name.', false);
        return;
      }
      const sql = `ALTER TABLE ${tbl} ADD COLUMN ${name} ${type};`;
      const res = await this.executeAndLogToRepl(sql);
      if (res && res.ok) {
        this.alterAddName.value = '';
        this.setSchemaStatus(`Added ${name} (${type}) to ${tbl}`, true);
      } else {
        this.setSchemaStatus((res && res.error) ? res.error : 'Failed to add column', false);
      }
    });

    this.btnAlterDrop.addEventListener('click', async () => {
      const tbl = this.alterDropTable.value;
      const name = this.alterDropName.value.trim();
      if (!tbl || !name) {
        this.setSchemaStatus('Enter a column name.', false);
        return;
      }
      const sql = `ALTER TABLE ${tbl} DROP COLUMN ${name};`;
      const res = await this.executeAndLogToRepl(sql);
      if (res && res.ok) {
        this.alterDropName.value = '';
        this.setSchemaStatus(`Dropped ${name} from ${tbl}`, true);
      } else {
        this.setSchemaStatus((res && res.error) ? res.error : 'Failed to drop column', false);
      }
    });

    // Logs filter
    this.logFilterChips.forEach(chip => {
      chip.addEventListener('click', () => {
        this.logFilterChips.forEach(c => c.classList.remove('active'));
        chip.classList.add('active');
        this.activeLogFilter = chip.dataset.filter || 'ALL';
        this.filterLogs(this.activeLogFilter);
      });
    });

    this.btnClearTrace.addEventListener('click', () => {
      this.fullLogStream.innerHTML = '';
      this.logHistory = [];
      this.saveUiCache();
    });

    // Modal close
    this.btnCloseModal.addEventListener('click', () => this.modalOverlay.classList.add('hidden'));
    this.modalOverlay.addEventListener('click', (e) => {
      if (e.target === this.modalOverlay) this.modalOverlay.classList.add('hidden');
    });

    window.addEventListener('resize', () => this.renderPointerCurves());
  }

  initRouter() {
    window.addEventListener('hashchange', () => this.handleRoute());
    if (!window.location.hash) {
      window.location.hash = '#/cli';
    } else {
      this.handleRoute();
    }
  }

  handleRoute() {
    const hash = window.location.hash || '#/cli';
    const route = hash.replace('#/', '').split('?')[0] || 'cli';

    this.navTabs.forEach(tab => {
      tab.classList.toggle('active', tab.dataset.route === route);
    });

    this.viewPanels.forEach(panel => {
      panel.classList.toggle('active', panel.id === `view-${route}`);
    });

    if (route === 'visualizer') {
      setTimeout(() => this.renderVisualizer(), 50);
    } else if (route === 'wal') {
      this.renderWalView();
    } else if (route === 'schema') {
      this.renderSchemaView();
    }
  }

  authHeaders(extra = {}) {
    const tok = localStorage.getItem('cdb_api_token') || '';
    return tok ? { ...extra, 'Authorization': `Bearer ${tok}` } : { ...extra };
  }

  // Engine Auto-Ping & Toggle
  async detectEngine(notify = false) {
    this.statusPill.className = 'status-pill status-connecting';
    this.statusText.textContent = 'CHECKING (8080)...';

    try {
      const ctrl = new AbortController();
      const tid = setTimeout(() => ctrl.abort(), 1200);
      const res = await fetch(`${this.serverUrl}/catalog`, {
        headers: this.authHeaders(),
        signal: ctrl.signal
      });
      clearTimeout(tid);

      if (res.ok) {
        this.activeEngine = ENGINE_MODE.NATIVE;
        this.statusPill.className = 'status-pill status-native';
        this.statusText.textContent = `C++ NATIVE ENGINE (${window.location.port || 'HTTPS'})`;
        const data = await res.json();
        this.updateState(data);
        if (notify) this.addReplEntry('System', `Connected to C++ Native Engine at ${window.location.host}`);
        return;
      }
    } catch (e) { }

    this.activeEngine = ENGINE_MODE.JS_SANDBOX;
    this.statusPill.className = 'status-pill status-js';
    this.statusText.textContent = 'JS SANDBOX FALLBACK';
    this.updateState(this.jsEngine.getCatalogState());
    if (notify) this.addReplEntry('System', 'Offline or error: fell back to In-Browser JS Heap Simulator');
  }

  toggleEngine() {
    if (this.activeEngine === ENGINE_MODE.NATIVE) {
      this.activeEngine = ENGINE_MODE.JS_SANDBOX;
      this.statusPill.className = 'status-pill status-js';
      this.statusText.textContent = 'JS SANDBOX FALLBACK';
      this.updateState(this.jsEngine.getCatalogState());
      this.addReplEntry('System', 'Switched to JS Sandbox Simulator');
    } else {
      this.detectEngine(true);
    }
  }

  // Query Execution
  async executeSql(sql) {
    let result;
    if (this.activeEngine === ENGINE_MODE.NATIVE) {
      try {
        const resp = await fetch(`${this.serverUrl}/query`, {
          method: 'POST',
          headers: this.authHeaders({ 'Content-Type': 'application/json' }),
          body: JSON.stringify({ sql })
        });
        result = await resp.json();
      } catch (err) {
        this.addReplEntry('System', `C++ Engine unreachable (${err.message}). Falling back to JS Sandbox.`);
        this.activeEngine = ENGINE_MODE.JS_SANDBOX;
        this.statusPill.className = 'status-pill status-js';
        this.statusText.textContent = 'JS SANDBOX FALLBACK';
        const qres = this.jsEngine.executeBatch(sql);
        result = this.jsEngine.getCatalogState(qres);
      }
    } else {
      const qres = this.jsEngine.executeBatch(sql);
      result = this.jsEngine.getCatalogState(qres);
    }

    if (result && result.output_mode) {
      this.outputMode = result.output_mode;
    }

    this.updateState(result);
    return result;
  }

  clearTerminal(clearInput = false) {
    if (this.replEntries) this.replEntries.innerHTML = '';
    if (clearInput && this.replInput) {
      this.replInput.value = '';
      this.replInput.style.height = 'auto';
    }
    this.saveUiCache();
    if (this.replInput) this.replInput.focus();
  }

  splitSqlStatements(rawSql) {
    const statements = [];
    let current = '';
    let inSingle = false;
    let inDouble = false;
    let escape = false;

    for (let i = 0; i < rawSql.length; i++) {
      const ch = rawSql[i];
      const next = rawSql[i + 1];

      if (escape) {
        current += ch;
        escape = false;
        continue;
      }
      if ((inSingle || inDouble) && ch === '\\') {
        current += ch;
        escape = true;
        continue;
      }
      if (ch === '\'' && !inDouble) {
        inSingle = !inSingle;
        current += ch;
        continue;
      }
      if (ch === '"' && !inSingle) {
        inDouble = !inDouble;
        current += ch;
        continue;
      }

      if (!inSingle && !inDouble) {
        // Strip -- single-line comments until newline
        if (ch === '-' && next === '-') {
          while (i < rawSql.length && rawSql[i] !== '\n') i++;
          if (i < rawSql.length && rawSql[i] === '\n') {
            if (current.trim().startsWith('.')) {
              statements.push(current.trim());
              current = '';
            } else {
              current += '\n';
            }
          }
          continue;
        }

        // Meta-commands (.tables, .schema, .recover, .set_quota 1024, etc.) terminate on newline or ;
        if (current.trim().startsWith('.') && (ch === '\n' || ch === ';')) {
          const stmt = current.trim();
          if (stmt) statements.push(stmt);
          current = '';
          continue;
        }

        if (ch === ';') {
          const stmt = current.trim();
          if (stmt) statements.push(stmt + ';');
          current = '';
          continue;
        }
      }

      current += ch;
    }

    const tail = current.trim();
    if (tail) statements.push(tail);
    return statements;
  }

  async runReplCommand() {
    const raw = this.replInput.value.trim();
    if (!raw) return;
    this.replInput.value = '';
    this.replInput.style.height = 'auto';
    await this.executeAndLogToRepl(raw);
  }

  async executeAndLogToRepl(rawSql) {
    if (!rawSql || !rawSql.trim()) return;
    const cleanRaw = rawSql.trim();
    this.replHistory.push(cleanRaw);
    this.historyIdx = -1;

    if (/^\.?clear;?$/i.test(cleanRaw)) {
      this.clearTerminal(true);
      return;
    }

    const statements = this.splitSqlStatements(cleanRaw);
    if (statements.length === 0) {
      const entryDiv = document.createElement('div');
      entryDiv.className = 'repl-entry';
      entryDiv.innerHTML = cleanRaw.split('\n').map((line, idx) => {
        const prompt = idx === 0 ? 'custom&gt;' : '   ...&gt;';
        return `<div class="repl-cmd-line"><span class="repl-prompt-symbol">${prompt}</span> <span>${this.escapeHtml(line)}</span></div>`;
      }).join('');
      if (this.replEntries) this.replEntries.appendChild(entryDiv);
      else this.replOutput.appendChild(entryDiv);
      this.replOutput.scrollTop = this.replOutput.scrollHeight;
      return;
    }

    let lastResult = null;
    for (const stmt of statements) {
      if (/^\.?clear;?$/i.test(stmt)) {
        this.clearTerminal(true);
        continue;
      }
      lastResult = await this.executeSingleStatementToRepl(stmt);
    }

    if (this.replInput) {
      this.replInput.value = '';
      this.replInput.style.height = 'auto';
      this.replInput.focus();
    }
    return lastResult;
  }

  async executeSingleStatementToRepl(cleanSql) {
    const entryDiv = document.createElement('div');
    entryDiv.className = 'repl-entry';

    const lines = cleanSql.split('\n');
    let cmdHtml = '';
    lines.forEach((line, idx) => {
      const prompt = idx === 0 ? 'custom&gt;' : '   ...&gt;';
      cmdHtml += `<div class="repl-cmd-line"><span class="repl-prompt-symbol">${prompt}</span> <span>${this.escapeHtml(line)}</span></div>`;
    });
    entryDiv.innerHTML = cmdHtml;
    if (this.replEntries) this.replEntries.appendChild(entryDiv);
    else this.replOutput.appendChild(entryDiv);

    const result = await this.executeSql(cleanSql);

    // Print trigger check events (e.g. PRIMARY KEY validation, FOREIGN KEY checks, etc.)
    const triggerLogs = (result.logs || []).filter(l =>
      l.startsWith('[TRIGGER]') ||
      l.startsWith('[TX') ||
      l.startsWith('[ALTER') ||
      l.startsWith('[CHECKPOINT') ||
      l.startsWith('[CRASH') ||
      l.startsWith('[CASCADE') ||
      l.startsWith('[INDEX') ||
      l.startsWith('[INSERT') ||
      l.startsWith('[UPDATE') ||
      l.startsWith('[DELETE') ||
      l.startsWith('[CoW')
    );
    triggerLogs.forEach(log => {
      const logDiv = document.createElement('div');
      logDiv.className = 'repl-trigger-line';
      logDiv.textContent = `-- ${log}`;
      entryDiv.appendChild(logDiv);
    });

    const resBox = document.createElement('div');
    resBox.className = 'repl-result-box';

    if (!result.ok) {
      const rawErr = result.error || 'Unknown error';
      const cleanErr = rawErr.startsWith('Runtime error:')
        ? rawErr
        : `Runtime error: ${rawErr.replace(/^Error:\s*/, '')}`;
      resBox.innerHTML = `<div class="repl-err-msg">${this.escapeHtml(cleanErr)}</div>`;
    } else {
      if (cleanSql.startsWith('.')) {
        if (cleanSql.toUpperCase().startsWith('.MODE')) {
          const parts = cleanSql.split(/\s+/);
          if (parts[1]) {
            const targetMode = parts[1].toLowerCase();
            if (['csv', 'box', 'column', 'table', 'json', 'list'].includes(targetMode)) {
              this.outputMode = targetMode;
            }
          }
        }
        // Meta command output
        const metaLogs = (result.logs || []).filter(l => !l.startsWith('[TRIGGER]') && !l.startsWith('[TX') && !l.startsWith('[CoW') && !l.startsWith('[INDEX') && !l.startsWith('[ALTER'));
        const text = metaLogs.join('\n');
        if (text) {
          resBox.innerHTML = `<pre class="repl-meta-out">${this.escapeHtml(text)}</pre>`;
        }
      } else if (result.is_select || /^\s*SELECT\b/i.test(cleanSql)) {
        resBox.innerHTML = this.formatResultTableHtml(cleanSql, result);
      } else {
        if (result.formatted_output) {
          resBox.innerHTML = `<div style="color:#10b981; font-family:var(--font-mono); font-size:11.5px; margin-top:2px;">${this.escapeHtml(result.formatted_output)}</div>`;
        } else if (result.rows_affected > 0) {
          resBox.innerHTML = `<div style="color:#10b981; font-family:var(--font-mono); font-size:11.5px; margin-top:2px;">Rows affected: ${result.rows_affected}</div>`;
        }
      }
    }

    entryDiv.appendChild(resBox);
    this.replOutput.scrollTop = this.replOutput.scrollHeight;
    return result;
  }

  formatResultTableHtml(sql, result) {
    const isBoxFormatted = result.formatted_output && result.formatted_output.trim().startsWith('+');
    if (result.formatted_output) {
      if (this.outputMode === 'csv' && isBoxFormatted) {
        // Fall through to manual CSV generation
      } else if (this.outputMode === 'column' && isBoxFormatted) {
        // Fall through to manual column generation
      } else {
        return `<pre class="repl-meta-out" style="color:#e2e8f0; font-family:var(--font-mono); font-size:12px; margin:4px 0; line-height:1.4;">${this.escapeHtml(result.formatted_output)}</pre>`;
      }
    }

    const match = sql.match(/FROM\s+([a-zA-Z0-9_]+)/i);
    const tblName = match ? match[1] : Object.keys(result.tables || {})[0];
    const table = result.tables ? result.tables[tblName] : null;
    if (!table) return `<div class="text-muted">No table found for ${tblName}</div>`;

    // Filter rows if matched_row_ids is present
    let rowsToDisplay = table.rows || [];
    if (result.is_select && Array.isArray(result.matched_row_ids)) {
      const idSet = new Set(result.matched_row_ids);
      rowsToDisplay = rowsToDisplay.filter(r => idSet.has(r.row_id));
    }

    if (this.outputMode === 'csv') {
      let csv = table.columns.map(c => c.name).join(',') + '\n';
      rowsToDisplay.forEach(r => {
        const line = table.columns.map(c => {
          const cell = r.cells[c.name];
          if (!cell || cell.state === 0) return 'NULL';
          if (cell.state === 1) return '[]';
          const vals = cell.items.map(it => it.value).join(', ');
          const valStr = c.is_multi ? `[${vals}]` : String(vals);
          return valStr.includes(',') ? `"${valStr}"` : valStr;
        }).join(',');
        csv += line + '\n';
      });
      return `<pre class="repl-meta-out" style="color:#e2e8f0; font-family:var(--font-mono); font-size:12px; margin:4px 0; line-height:1.4;">${this.escapeHtml(csv)}</pre>`;
    }

    if (this.outputMode === 'column') {
      const headers = table.columns.map(c => c.name);
      const matrix = [headers];
      rowsToDisplay.forEach(r => {
        const rowVals = [];
        table.columns.forEach(c => {
          const cell = r.cells[c.name];
          if (!cell || cell.state === 0) rowVals.push('NULL');
          else if (cell.state === 1) rowVals.push('[]');
          else {
            const vals = cell.items.map(it => it.value).join(', ');
            rowVals.push(c.is_multi ? `[${vals}]` : String(vals));
          }
        });
        matrix.push(rowVals);
      });
      const colWidths = headers.map((_, ci) => Math.max(...matrix.map(row => row[ci].length), 2));
      let out = '';
      out += matrix[0].map((h, ci) => h.padEnd(colWidths[ci])).join('  ') + '\n';
      out += colWidths.map(w => '-'.repeat(w)).join('  ') + '\n';
      for (let ri = 1; ri < matrix.length; ri++) {
        out += matrix[ri].map((v, ci) => v.padEnd(colWidths[ci])).join('  ') + '\n';
      }
      return `<pre class="repl-meta-out" style="color:#e2e8f0; font-family:var(--font-mono); font-size:12px; margin:4px 0; line-height:1.4;">${this.escapeHtml(out)}</pre>`;
    }

    if (this.outputMode === 'list') {
      let out = '';
      rowsToDisplay.forEach(r => {
        const line = table.columns.map(c => {
          const cell = r.cells[c.name];
          if (!cell || cell.state === 0) return '';
          if (cell.state === 1) return '[]';
          const vals = cell.items.map(it => it.value).join(', ');
          return c.is_multi ? `[${vals}]` : String(vals);
        }).join('|');
        out += line + '\n';
      });
      return `<pre class="repl-meta-out" style="color:#e2e8f0; font-family:var(--font-mono); font-size:12px; margin:4px 0; line-height:1.4;">${this.escapeHtml(out)}</pre>`;
    }

    if (this.outputMode === 'json') {
      const records = rowsToDisplay.map(r => {
        const obj = {};
        table.columns.forEach(c => {
          const cell = r.cells[c.name];
          if (!cell || cell.state === 0) obj[c.name] = null;
          else if (cell.state === 1) obj[c.name] = [];
          else if (c.is_multi) obj[c.name] = cell.items.map(it => it.value);
          else obj[c.name] = cell.items[0] ? cell.items[0].value : null;
        });
        return obj;
      });
      return `<pre class="repl-meta-out" style="color:#e2e8f0; font-family:var(--font-mono); font-size:12px; margin:4px 0; line-height:1.4;">${this.escapeHtml(JSON.stringify(records, null, 2))}</pre>`;
    }

    let html = `<table class="repl-table"><thead><tr><th>RowID</th>`;
    table.columns.forEach(c => { html += `<th>${c.name}</th>`; });
    html += `</tr></thead><tbody>`;

    if (!rowsToDisplay || rowsToDisplay.length === 0) {
      html += `<tr><td colspan="${table.columns.length + 1}" style="text-align:center; color:var(--text-muted); font-style:italic;">0 rows returned</td></tr>`;
    } else {
      rowsToDisplay.forEach(r => {
        html += `<tr><td>${r.row_id}</td>`;
        table.columns.forEach(c => {
          const cell = r.cells[c.name];
          if (!cell || cell.state === 0) {
            html += `<td><span class="val-pill pill-null">NULL</span></td>`;
          } else if (cell.state === 1) {
            html += `<td><span class="val-pill pill-empty">[]</span></td>`;
          } else {
            const vals = cell.items.map(it => it.value).join(', ');
            html += `<td>${c.is_multi ? '[' + vals + ']' : vals}</td>`;
          }
        });
        html += `</tr>`;
      });
    }

    html += `</tbody></table>`;
    html += `<div style="font-size:11px; color:var(--text-muted); font-family:var(--font-mono); margin-top:3px;">(${rowsToDisplay.length} rows returned)</div>`;
    return html;
  }

  addReplEntry(title, msg) {
    const div = document.createElement('div');
    div.className = 'repl-entry';
    div.innerHTML = `<div style="color:var(--text-accent); font-weight:700;">[${title}]</div><div style="color:#e2e8f0;">${this.escapeHtml(msg)}</div>`;
    if (this.replEntries) this.replEntries.appendChild(div);
    else this.replOutput.appendChild(div);
    this.replOutput.scrollTop = this.replOutput.scrollHeight;
  }

  // State Updates & Visualizer Rendering
  updateState(state) {
    this.currentState = state;

    // Telemetry
    if (state.metrics) {
      const m = state.metrics;
      this.metricHeapBytes.textContent = `${m.allocated_heap_bytes.toLocaleString()} B`;
      const pct = Math.min(100, (m.allocated_heap_bytes / m.max_quota_bytes) * 100);
      this.quotaMeterFill.style.width = `${Math.max(1, pct)}%`;

      this.metricUniquePooled.textContent = m.total_pooled_values;
      this.metricActiveRefs.textContent = m.active_refs_sum;
      this.metricWalLsn.textContent = m.wal_lsn;
      this.metricWalFrames.textContent = m.wal_frames_count;
    }

    // Update Catalog Sidebar Tree & Dropdowns
    this.renderCatalogTree();

    // Logs
    if (state.logs) {
      state.logs.forEach(l => this.appendLogEntry(l));
    }

    // Refresh active views
    this.renderVisualizer();
    this.renderWalView();
    this.renderSchemaView();
  }

  renderCatalogTree() {
    if (!this.currentState || !this.currentState.tables) return;
    const tables = this.currentState.tables;

    // Table select options
    const prevVal = this.vizTableSelect.value;
    this.vizTableSelect.innerHTML = '';
    this.alterAddTable.innerHTML = '';
    this.alterDropTable.innerHTML = '';

    for (const tname of Object.keys(tables)) {
      const opt = document.createElement('option');
      opt.value = tname; opt.textContent = tname;
      this.vizTableSelect.appendChild(opt);

      const optAdd = opt.cloneNode(true);
      this.alterAddTable.appendChild(optAdd);

      const optDrop = opt.cloneNode(true);
      this.alterDropTable.appendChild(optDrop);
    }

    if (Object.keys(tables).length === 0) {
      this.vizTableSelect.innerHTML = '<option value="">(no tables)</option>';
      this.alterAddTable.innerHTML = '<option value="">(no tables)</option>';
      this.alterDropTable.innerHTML = '<option value="">(no tables)</option>';
      this.activeTable = '';
      this.catalogTree.innerHTML = '<div style="padding:10px 4px; color:var(--text-muted); font-family:var(--font-mono); font-size:11px;">No tables in catalog</div>';
      return;
    }

    if (tables[prevVal]) {
      this.vizTableSelect.value = prevVal;
      this.activeTable = prevVal;
    } else {
      this.activeTable = Object.keys(tables)[0] || '';
      this.vizTableSelect.value = this.activeTable;
    }

    // Tree display
    let treeHtml = '';
    for (const [tname, t] of Object.entries(tables)) {
      const activeCount = t.rows ? t.rows.length : 0;
      treeHtml += `
        <div class="tree-table-item">
          <div class="tree-table-header">
            <span>&bull; ${tname}</span>
            <span style="font-size:10px; color:var(--text-muted);">${activeCount} rows</span>
          </div>
          <div class="tree-col-list">
      `;
      t.columns.forEach(col => {
        let badgeHtml = '';
        if (col.primary_key) badgeHtml += '<span class="tree-badge tree-pk">PK</span>';
        if (col.references_table) badgeHtml += `<span class="tree-badge tree-fk">FK &rarr; ${col.references_table}</span>`;
        if (col.is_multi) badgeHtml += '<span class="tree-badge tree-multi">MULTI</span>';

        treeHtml += `
          <div class="tree-col-item">
            <span>${col.name} <span style="color:var(--text-muted); font-size:9px;">(${col.type})</span></span>
            <div>${badgeHtml}</div>
          </div>
        `;
      });
      treeHtml += `</div></div>`;
    }
    this.catalogTree.innerHTML = treeHtml;
  }

  // ROUTE 2: Physical Heap & Pointer Graph Visualizer
  renderVisualizer() {
    if (!this.currentState || !this.currentState.tables) return;
    const table = this.currentState.tables[this.activeTable];
    if (!table) {
      this.vizActiveTableBadge.textContent = 'No Tables';
      this.vizRowCountBadge.textContent = '0 Rows';
      this.logicalMatrixContainer.innerHTML = '<div style="padding:28px; text-align:center; color:var(--text-muted); font-family:var(--font-mono); font-size:12px;">No tables in catalog. Run CREATE TABLE in the Terminal.</div>';
      this.heapRowsList.innerHTML = '<div style="padding:20px; color:var(--text-muted); font-family:var(--font-mono); font-size:11.5px;">No active row slots (heap empty)</div>';
      this.heapPoolsList.innerHTML = '<div style="padding:20px; color:var(--text-muted); font-family:var(--font-mono); font-size:11.5px;">No column value pools</div>';
      this.svgCurvesGroup.innerHTML = '';
      return;
    }

    this.vizActiveTableBadge.textContent = `Table: ${table.name}`;
    this.vizRowCountBadge.textContent = `${table.rows ? table.rows.length : 0} Rows`;

    // 1. Render Top Panel: Logical Table & Row Metadata Matrix
    let matrixHtml = `
      <table class="logical-table-matrix">
        <thead>
          <tr>
            <th>RowID</th>
            <th>Hex Address</th>
            <th>MVCC (Created/Expired Tx)</th>
            <th>ColCount</th>
    `;
    table.columns.forEach(c => {
      matrixHtml += `<th>${c.name} ${c.is_multi ? '(MULTI)' : ''}</th>`;
    });
    matrixHtml += `</tr></thead><tbody>`;

    if (!table.rows || table.rows.length === 0) {
      matrixHtml += `<tr><td colspan="${table.columns.length + 4}" style="text-align:center; color:var(--text-muted); padding:20px;">Table is empty</td></tr>`;
    } else {
      table.rows.forEach(r => {
        matrixHtml += `
          <tr>
            <td><b style="color:var(--text-accent);">#${r.row_id}</b></td>
            <td style="font-family:var(--font-mono); font-size:10px; color:#94a3b8;">${r.addr}</td>
            <td>Tx ${r.created_tx} &bull; ${r.expired_tx === 99999999 ? 'ACTIVE' : 'EXP:' + r.expired_tx}</td>
            <td>${r.col_count} cols</td>
        `;
        table.columns.forEach(c => {
          const cell = r.cells[c.name];
          if (!cell || cell.state === 0) {
            matrixHtml += `<td><span class="val-pill pill-null">NULL (state 0)</span></td>`;
          } else if (cell.state === 1) {
            matrixHtml += `<td><span class="val-pill pill-empty">[] (state 1)</span></td>`;
          } else {
            const pills = cell.items.map(it => `<span class="val-pill" data-target="${it.target_addr}">${it.value}</span>`).join(' ');
            matrixHtml += `<td><div class="cell-pill-list">${pills}</div></td>`;
          }
        });
        matrixHtml += `</tr>`;
      });
    }
    matrixHtml += `</tbody></table>`;
    this.logicalMatrixContainer.innerHTML = matrixHtml;

    // 2. Render Bottom Panel: Physical Heap (Row Lanes & Contiguous Cells)
    let rowsHtml = '';
    if (!table.rows || table.rows.length === 0) {
      rowsHtml = '<div style="color:var(--text-muted); padding:20px;">No rows in heap.</div>';
    } else {
      // Attribute Schema Header Bar
      rowsHtml += `
        <div class="table-attributes-header-bar">
          <div class="attr-header-title">ATTRIBUTES:</div>
          <div class="attr-header-cols">
      `;
      table.columns.forEach(col => {
        const pkBadge = col.primary_key ? '<span class="attr-badge-pk">PK</span>' : '';
        const fkBadge = col.references_table ? `<span class="attr-badge-fk">&rarr; ${col.references_table}.${col.references_col}</span>` : '';
        rowsHtml += `
          <div class="attr-header-col-item">
            <span class="attr-col-name">${col.name}</span>
            <span class="attr-col-type">${col.type}${col.is_multi ? '[]' : ''}</span>
            ${pkBadge}
            ${fkBadge}
          </div>
        `;
      });
      rowsHtml += `</div></div>`;

      table.rows.forEach(r => {
        rowsHtml += `
          <div class="heap-row-lane" id="row-${r.row_id}">
            <div class="row-lane-title">
              <span>SLOT #${r.row_id} &bull; ${r.addr}</span>
            </div>
            <div class="row-cells-grid">
        `;

        table.columns.forEach(col => {
          const cell = r.cells[col.name];
          if (cell) {
            rowsHtml += `
              <div class="cell-box-card"
                   data-cell-addr="${cell.addr}"
                   data-row-id="${r.row_id}"
                   data-col-name="${col.name}">
                <div class="cell-card-meta">
                  <span class="cell-name-tag">
                    ${col.name}
                    <span class="cell-attr-type">${col.type}${col.is_multi ? '[]' : ''}</span>
                  </span>
                  <span class="cell-addr-tag">${cell.addr}</span>
                </div>
                <div style="font-size:9.5px; color:var(--text-muted); font-family:var(--font-mono);">
                  ${cell.state === 0 ? 'NULL' : cell.state === 1 ? '[]' : `${cell.count}/${cell.capacity}`}
                </div>
                <div class="cell-slots-container">
            `;
            cell.items.forEach((item, slotIdx) => {
              rowsHtml += `
                <div class="cell-slot-entry"
                     data-slot-idx="${slotIdx}"
                     data-target-hex="${item.target_addr}"
                     id="slot-${cell.addr}-${slotIdx}">
                  <span class="slot-arrow">&rarr;</span>
                  <span class="slot-attr-name">${col.name}:</span>
                  <span class="slot-target-hex">${item.target_addr}</span>
                  <span class="slot-val">${item.value}</span>
                </div>
              `;
            });
            rowsHtml += `</div></div>`;
          }
        });

        rowsHtml += `</div></div>`;
      });
    }
    this.heapRowsList.innerHTML = rowsHtml;

    // 3. Render Bottom Panel: Column Value Pools (Shared Immutable Nodes)
    let poolsHtml = '';
    const pools = table.column_pools || {};

    for (const [cname, pValues] of Object.entries(pools)) {
      poolsHtml += `
        <div class="pool-col-card">
          <div class="pool-col-title">
            POOL: <span class="pool-attr-highlight">${cname}</span>
            <span style="font-weight:400; color:var(--text-muted); margin-left:6px;">(${pValues.length} unique)</span>
          </div>
          <div class="pool-values-list">
      `;
      pValues.forEach(pv => {
        poolsHtml += `
          <div class="pooled-value-card"
               id="pv-${pv.addr}"
               data-pv-addr="${pv.addr}"
               data-val-id="${pv.value_id}"
               data-col="${cname}">
            <div class="pv-header">
              <div class="pv-attr-badge-group">
                <span class="pv-attr-name">${cname}</span>
                <span class="pv-addr">${pv.addr}</span>
              </div>
              <span class="pv-rc-badge">ref: ${pv.ref_count}</span>
            </div>
            <div class="pv-payload">
              <span class="pv-payload-attr">${cname} = </span><span class="pv-payload-val">${pv.value}</span>
            </div>
            <div class="pv-inverted-index">
              rows: [${pv.row_ids.join(', ')}]
            </div>
          </div>
        `;
      });
      poolsHtml += `</div></div>`;
    }
    this.heapPoolsList.innerHTML = poolsHtml;

    // Attach Click Inspector Listeners
    this.attachInspectorEvents();

    // Render Curves
    requestAnimationFrame(() => this.renderPointerCurves());
  }

  // SVG Bézier Pointer Curves & Cross-Highlighting
  renderPointerCurves() {
    this.svgCurvesGroup.innerHTML = '';
    const slots = Array.from(this.heapRowsList.querySelectorAll('.cell-slot-entry'));
    if (slots.length === 0) return;

    const canvasRect = this.heapCanvas.getBoundingClientRect();
    const svg = document.getElementById('svg-pointer-layer');
    if (svg) {
      svg.setAttribute('width', Math.max(this.heapCanvas.scrollWidth, 1400));
      svg.setAttribute('height', Math.max(this.heapCanvas.scrollHeight, 900));
    }

    slots.forEach(slot => {
      const targetHex = slot.dataset.targetHex;
      const targetCard = document.getElementById(`pv-${targetHex}`);
      if (!targetCard) return;

      const slotRect = slot.getBoundingClientRect();
      const targetRect = targetCard.getBoundingClientRect();

      const x1 = (slotRect.right - canvasRect.left) / this.zoomLevel;
      const y1 = (slotRect.top + slotRect.height / 2 - canvasRect.top) / this.zoomLevel;
      const x2 = (targetRect.left - canvasRect.left) / this.zoomLevel;
      const y2 = (targetRect.top + targetRect.height / 2 - canvasRect.top) / this.zoomLevel;

      const dx = Math.max(40, (x2 - x1) * 0.5);
      const d = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;

      const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
      path.setAttribute('d', d);
      path.setAttribute('class', 'curve-pointer');
      path.setAttribute('marker-end', 'url(#arrow-pointer)');
      path.dataset.fromSlot = slot.id;
      path.dataset.toPv = targetHex;
      path.style.opacity = '0';
      path.style.visibility = 'hidden';

      this.svgCurvesGroup.appendChild(path);
    });
  }

  attachInspectorEvents() {
    // Hover cross-highlighting on Row cards
    const rowCards = this.heapRowsList.querySelectorAll('.heap-row-card');
    rowCards.forEach(rowCard => {
      rowCard.addEventListener('mouseenter', (e) => {
        if (e.target.closest('.cell-box-card') || e.target.closest('.cell-slot-entry')) return;
        this.highlightRow(rowCard);
      });
      rowCard.addEventListener('mouseleave', () => this.clearCrossHighlight());
    });

    // Hover cross-highlighting on PooledValue cards
    const pvCards = this.heapPoolsList.querySelectorAll('.pooled-value-card');
    pvCards.forEach(card => {
      card.addEventListener('mouseenter', () => this.highlightPooledValue(card.dataset.pvAddr));
      card.addEventListener('mouseleave', () => this.clearCrossHighlight());
      card.addEventListener('click', () => this.inspectPooledValue(card.dataset.pvAddr));
    });

    // Hover on Cell cards
    const cellCards = this.heapRowsList.querySelectorAll('.cell-box-card');
    cellCards.forEach(card => {
      card.addEventListener('mouseenter', (e) => {
        if (e.target.closest('.cell-slot-entry')) return;
        this.highlightCell(card);
      });
      card.addEventListener('mouseleave', () => this.clearCrossHighlight());
      card.addEventListener('click', () => this.inspectCell(card));
    });

    // Hover on individual Cell Slot entries (granular pointer tracing)
    const slotEntries = this.heapRowsList.querySelectorAll('.cell-slot-entry');
    slotEntries.forEach(slot => {
      slot.addEventListener('mouseenter', (e) => {
        e.stopPropagation();
        this.highlightSingleSlot(slot);
      });
      slot.addEventListener('mouseleave', (e) => {
        e.stopPropagation();
        this.clearCrossHighlight();
      });
    });
  }

  highlightRow(rowCard) {
    const allCells = this.heapRowsList.querySelectorAll('.cell-box-card');
    const allPvs = this.heapPoolsList.querySelectorAll('.pooled-value-card');
    const allCurves = this.svgCurvesGroup.querySelectorAll('.curve-pointer');

    allCells.forEach(c => c.classList.add('node-dimmed'));
    allPvs.forEach(p => p.classList.add('node-dimmed'));

    rowCard.querySelectorAll('.cell-box-card').forEach(c => {
      c.classList.remove('node-dimmed');
      c.classList.add('node-illuminated');
    });

    const slots = rowCard.querySelectorAll('.cell-slot-entry');
    slots.forEach(slot => {
      const targetHex = slot.dataset.targetHex;
      const targetPv = document.getElementById(`pv-${targetHex}`);
      if (targetPv) {
        targetPv.classList.remove('node-dimmed');
        targetPv.classList.add('node-illuminated');
      }
      allCurves.forEach(curve => {
        if (curve.dataset.fromSlot === slot.id) {
          curve.classList.add('illuminated');
          curve.style.opacity = '1';
          curve.style.visibility = 'visible';
          curve.setAttribute('marker-end', 'url(#arrow-pointer-glow)');
        }
      });
    });
  }

  highlightSingleSlot(slot) {
    const allCells = this.heapRowsList.querySelectorAll('.cell-box-card');
    const allPvs = this.heapPoolsList.querySelectorAll('.pooled-value-card');
    const allCurves = this.svgCurvesGroup.querySelectorAll('.curve-pointer');

    allCells.forEach(c => c.classList.add('node-dimmed'));
    allPvs.forEach(p => p.classList.add('node-dimmed'));

    const parentCell = slot.closest('.cell-box-card');
    if (parentCell) {
      parentCell.classList.remove('node-dimmed');
      parentCell.classList.add('node-illuminated');
    }

    const targetHex = slot.dataset.targetHex;
    const targetPv = document.getElementById(`pv-${targetHex}`);
    if (targetPv) {
      targetPv.classList.remove('node-dimmed');
      targetPv.classList.add('node-illuminated');
    }

    allCurves.forEach(curve => {
      if (curve.dataset.fromSlot === slot.id) {
        curve.classList.add('illuminated');
        curve.style.opacity = '1';
        curve.style.visibility = 'visible';
        curve.setAttribute('marker-end', 'url(#arrow-pointer-glow)');
      }
    });
  }

  highlightPooledValue(addr) {
    const allCells = this.heapRowsList.querySelectorAll('.cell-box-card');
    const allPvs = this.heapPoolsList.querySelectorAll('.pooled-value-card');
    const allCurves = this.svgCurvesGroup.querySelectorAll('.curve-pointer');

    allCells.forEach(c => c.classList.add('node-dimmed'));
    allPvs.forEach(p => p.classList.add('node-dimmed'));

    const pv = document.getElementById(`pv-${addr}`);
    if (pv) {
      pv.classList.remove('node-dimmed');
      pv.classList.add('node-illuminated');
    }

    allCurves.forEach(curve => {
      if (curve.dataset.toPv === addr) {
        curve.classList.add('illuminated');
        curve.style.opacity = '1';
        curve.style.visibility = 'visible';
        curve.setAttribute('marker-end', 'url(#arrow-pointer-glow)');
        const slot = document.getElementById(curve.dataset.fromSlot);
        if (slot) {
          const parentCell = slot.closest('.cell-box-card');
          if (parentCell) {
            parentCell.classList.remove('node-dimmed');
            parentCell.classList.add('node-illuminated');
          }
        }
      }
    });
  }

  highlightCell(cellCard) {
    const allCells = this.heapRowsList.querySelectorAll('.cell-box-card');
    const allPvs = this.heapPoolsList.querySelectorAll('.pooled-value-card');
    const allCurves = this.svgCurvesGroup.querySelectorAll('.curve-pointer');

    allCells.forEach(c => c.classList.add('node-dimmed'));
    allPvs.forEach(p => p.classList.add('node-dimmed'));

    cellCard.classList.remove('node-dimmed');
    cellCard.classList.add('node-illuminated');

    const slots = cellCard.querySelectorAll('.cell-slot-entry');
    slots.forEach(slot => {
      const targetHex = slot.dataset.targetHex;
      const targetPv = document.getElementById(`pv-${targetHex}`);
      if (targetPv) {
        targetPv.classList.remove('node-dimmed');
        targetPv.classList.add('node-illuminated');
      }
      allCurves.forEach(curve => {
        if (curve.dataset.fromSlot === slot.id) {
          curve.classList.add('illuminated');
          curve.style.opacity = '1';
          curve.style.visibility = 'visible';
          curve.setAttribute('marker-end', 'url(#arrow-pointer-glow)');
        }
      });
    });
  }

  clearCrossHighlight() {
    this.heapRowsList.querySelectorAll('.cell-box-card').forEach(c => {
      c.classList.remove('node-dimmed');
      c.classList.remove('node-illuminated');
    });
    this.heapPoolsList.querySelectorAll('.pooled-value-card').forEach(p => {
      p.classList.remove('node-dimmed');
      p.classList.remove('node-illuminated');
    });
    this.svgCurvesGroup.querySelectorAll('.curve-pointer').forEach(curve => {
      curve.classList.remove('illuminated');
      curve.style.opacity = '0';
      curve.style.visibility = 'hidden';
      curve.setAttribute('marker-end', 'url(#arrow-pointer)');
    });
  }

  // Modal: Heap Node & Struct Memory Inspector
  inspectPooledValue(addr) {
    const table = this.currentState?.tables?.[this.activeTable];
    if (!table) return;

    let targetPv = null;
    let colName = '';
    for (const [cn, pvs] of Object.entries(table.column_pools || {})) {
      const found = pvs.find(p => p.addr === addr);
      if (found) { targetPv = found; colName = cn; break; }
    }
    if (!targetPv) return;

    this.inspectTitle.textContent = `Struct Inspector: PooledValue (${addr})`;
    this.inspectBody.innerHTML = `
      <div class="modal-row"><span class="modal-row-key">Memory Address:</span><span class="modal-row-val">${targetPv.addr}</span></div>
      <div class="modal-row"><span class="modal-row-key">Struct Size:</span><span class="modal-row-val text-emerald">sizeof(PooledValue) = 72 Bytes</span></div>
      <div class="modal-row"><span class="modal-row-key">Logical ValueID:</span><span class="modal-row-val">${targetPv.value_id}</span></div>
      <div class="modal-row"><span class="modal-row-key">Column Pool:</span><span class="modal-row-val">${colName}</span></div>
      <div class="modal-row"><span class="modal-row-key">Payload (Immutable):</span><span class="modal-row-val" style="color:#38bdf8;">${targetPv.value}</span></div>
      <div class="modal-row"><span class="modal-row-key">Atomic ref_count:</span><span class="modal-row-val text-amber">${targetPv.ref_count}</span></div>
      <div class="modal-row"><span class="modal-row-key">Embedded Inverted Index:</span><span class="modal-row-val">row_ids: [${targetPv.row_ids.join(', ')}]</span></div>
      <div class="modal-row"><span class="modal-row-key">Immutability Rule:</span><span class="modal-row-val text-muted">Never mutated in place; Copy-on-Write (CoW) on UPDATE</span></div>
    `;
    this.modalOverlay.classList.remove('hidden');
  }

  inspectCell(cellCard) {
    const cellAddr = cellCard.dataset.cellAddr;
    const rId = cellCard.dataset.rowId;
    const colName = cellCard.dataset.colName;

    const table = this.currentState?.tables?.[this.activeTable];
    const row = table?.rows?.find(r => String(r.row_id) === String(rId));
    const cell = row?.cells?.[colName];
    if (!cell) return;

    this.inspectTitle.textContent = `Struct Inspector: Contiguous Cell (${cellAddr})`;
    this.inspectBody.innerHTML = `
      <div class="modal-row"><span class="modal-row-key">Header Memory Address:</span><span class="modal-row-val">${cell.addr}</span></div>
      <div class="modal-row"><span class="modal-row-key">Struct Size:</span><span class="modal-row-val text-emerald">sizeof(Cell) = 16 Bytes</span></div>
      <div class="modal-row"><span class="modal-row-key">Layout:</span><span class="modal-row-val">[PooledValue** items: 8B | count: 2B | capacity: 2B | state: 1B | pad: 3B]</span></div>
      <div class="modal-row"><span class="modal-row-key">Contiguous Array State:</span><span class="modal-row-val">${cell.state === 0 ? '0 (CELL_NULL)' : cell.state === 1 ? '1 (EMPTY_LIST [])' : '2 (CELL_POPULATED)'}</span></div>
      <div class="modal-row"><span class="modal-row-key">Pointers (count/capacity):</span><span class="modal-row-val">${cell.count} / ${cell.capacity}</span></div>
      <div class="modal-row"><span class="modal-row-key">Pointed Targets:</span><span class="modal-row-val">${cell.items.map(it => it.target_addr).join(' | ') || 'None'}</span></div>
      <div class="modal-row"><span class="modal-row-key">Cache Prefetcher Optimization:</span><span class="modal-row-val text-emerald">Contiguous pointer array (0 pointer chasing / DLL overhead)</span></div>
    `;
    this.modalOverlay.classList.remove('hidden');
  }

  // Logs, WAL & Schema Renderers
  async refreshCatalog() {
    if (this.activeEngine === ENGINE_MODE.NATIVE) {
      try {
        const resp = await fetch(`${this.serverUrl}/catalog`, { headers: this.authHeaders() });
        const res = await resp.json();
        this.updateState(res);
      } catch (err) {
        this.detectEngine(false);
      }
    } else {
      this.updateState(this.jsEngine.getCatalogState());
    }
  }

  setSchemaStatus(msg, ok) {
    if (!this.schemaStatusMsg) return;
    this.schemaStatusMsg.textContent = msg;
    this.schemaStatusMsg.style.color = ok ? '#a1a1aa' : '#ef4444';
  }

  appendLogEntry(line) {
    const div = document.createElement('div');
    div.className = 'log-row-item';

    const tags = new Set();
    let primaryTag = 'TRIGGER';
    let tagClass = 'tag-trigger';

    if (line.includes('POOL')) { tags.add('POOL'); primaryTag = 'POOL'; tagClass = 'tag-pool'; }
    if (line.includes('MALLOC')) { tags.add('MALLOC'); if (primaryTag === 'TRIGGER') { primaryTag = 'MALLOC'; tagClass = 'tag-malloc'; } }
    if (line.includes('INDEX')) { tags.add('INDEX'); primaryTag = 'INDEX'; tagClass = 'tag-index'; }
    if (line.includes('CoW')) { tags.add('CoW'); tags.add('TRIGGER'); primaryTag = 'CoW'; tagClass = 'tag-cow'; }
    if (line.includes('FREE')) { tags.add('FREE'); tags.add('POOL'); if (primaryTag === 'TRIGGER') { primaryTag = 'FREE'; tagClass = 'tag-free'; } }
    if (tags.size === 0 || line.includes('TRIGGER') || line.includes('TX') || line.includes('ALTER') || line.includes('CASCADE') || line.includes('INSERT') || line.includes('UPDATE') || line.includes('DELETE') || line.includes('CHECKPOINT') || line.includes('CRASH')) {
      tags.add('TRIGGER');
    }

    div.dataset.tags = Array.from(tags).join(' ');
    div.innerHTML = `
      <span class="log-tag-badge ${tagClass}">[${primaryTag}]</span>
      <span style="color:#e2e8f0;">${this.escapeHtml(line)}</span>
    `;
    if (this.activeLogFilter && this.activeLogFilter !== 'ALL' && !tags.has(this.activeLogFilter)) {
      div.style.display = 'none';
    }
    this.fullLogStream.appendChild(div);
  }

  filterLogs(filter) {
    const rows = this.fullLogStream.querySelectorAll('.log-row-item');
    rows.forEach(r => {
      const rowTags = (r.dataset.tags || '').split(' ');
      if (filter === 'ALL' || rowTags.includes(filter)) {
        r.style.display = 'flex';
      } else {
        r.style.display = 'none';
      }
    });
  }

  renderWalView() {
    if (!this.currentState) return;
    const m = this.currentState.metrics;
    if (m) {
      this.walDialogLsn.textContent = m.wal_lsn;
      this.walDialogFrames.textContent = m.wal_frames_count;
    }

    const frames = this.activeEngine === ENGINE_MODE.JS_SANDBOX
      ? (this.jsEngine.wal_frames || [])
      : (this.currentState.wal_frames || []);

    if (frames.length === 0) {
      this.walFramesStream.innerHTML = '<div style="color:var(--text-muted);">No WAL frames recorded.</div>';
      return;
    }

    const opNames = { 1: 'INSERT', 2: 'UPDATE', 3: 'DELETE', 4: 'CREATE', 5: 'ALTER', 6: 'DROP', 7: 'CHECKPOINT', 8: 'TX' };
    this.walFramesStream.innerHTML = frames.map(f => {
      const op = opNames[f.op_type] || `OP_${f.op_type}`;
      return `<div style="padding:3px 0; border-bottom:1px solid var(--border-subtle); font-family:var(--font-mono); font-size:11.5px;">LSN=${f.lsn} | CRC32=${f.crc32} | Op=${op} | TxID=${f.tx_id} | ${this.escapeHtml(f.payload)}</div>`;
    }).join('');
  }

  renderSchemaView() {
    if (!this.currentState || !this.currentState.tables) return;
    if (Object.keys(this.currentState.tables).length === 0) {
      this.schemaTriggersMatrix.innerHTML = '<div style="padding:16px; color:var(--text-muted); font-family:var(--font-mono); font-size:12px;">No tables in catalog</div>';
      return;
    }
    let html = '';
    for (const [tname, t] of Object.entries(this.currentState.tables)) {
      html += `
        <div class="schema-action-card">
          <span class="card-title">TABLE: ${tname} (${t.columns.length} columns)</span>
          <div style="font-family:var(--font-mono); font-size:11px; margin-top:8px;">
      `;
      t.columns.forEach(c => {
        html += `
          <div style="display:flex; justify-content:space-between; padding:3px 0; border-bottom:1px dashed var(--border-subtle);">
            <span><b>${c.name}</b> (${c.is_multi ? 'MULTI ' : ''}${c.type})</span>
            <span style="color:var(--text-accent);">
              ${c.primary_key ? 'PRIMARY KEY ' : ''}
              ${c.not_null ? 'NOT NULL ' : ''}
              ${c.references_table ? `REFERENCES ${c.references_table}(${c.references_col}) ${c.on_delete_cascade ? 'CASCADE' : 'RESTRICT'}` : ''}
            </span>
          </div>
        `;
      });
      html += `</div></div>`;
    }
    this.schemaTriggersMatrix.innerHTML = html;
  }

  async createCheckpoint() {
    if (this.activeEngine === ENGINE_MODE.NATIVE) {
      const resp = await fetch(`${this.serverUrl}/checkpoint`, { method: 'POST', headers: this.authHeaders() });
      const res = await resp.json();
      this.updateState(res);
    }
    this.checkpointStatus.textContent = "Checkpoint saved to db.ckpt";
  }

  async simulateCrashAndRecover() {
    let res;
    if (this.activeEngine === ENGINE_MODE.NATIVE) {
      const resp = await fetch(`${this.serverUrl}/crash_recovery`, { method: 'POST', headers: this.authHeaders() });
      res = await resp.json();
    } else {
      this.jsEngine.reset();
      res = this.jsEngine.getCatalogState();
    }
    this.updateState(res);
    this.checkpointStatus.textContent = "Recovered from db.ckpt + db.wal";
  }

  async resetDatabase() {
    if (this.activeEngine === ENGINE_MODE.NATIVE) {
      const resp = await fetch(`${this.serverUrl}/reset?reseed=1`, { method: 'POST', headers: this.authHeaders() });
      const res = await resp.json();
      this.updateState(res);
    } else {
      this.jsEngine.reset();
      this.updateState(this.jsEngine.getCatalogState());
    }
    const logDiv = document.createElement('div');
    logDiv.className = 'repl-trigger-line';
    logDiv.textContent = `-- [TRIGGER] Database reset and pre-populated with default tables and records.`;
    if (this.replEntries) this.replEntries.appendChild(logDiv);
    else this.replOutput.appendChild(logDiv);
    this.replOutput.scrollTop = this.replOutput.scrollHeight;
    if (this.replInput) this.replInput.focus();
  }

  // Verification Presets (Command Presets)
  handlePresetClick(presetNum) {
    let sql = '';
    switch (presetNum) {
      case '1':
        sql = `INSERT INTO users VALUES (5, "Eve", [20, 22, 200], 1);`;
        break;
      case '2':
        sql = `INSERT INTO users VALUES (6, "Frank", [12, 88], 2);`;
        break;
      case '3':
        sql = `SELECT * FROM users WHERE tags CONTAINS 12;`;
        break;
      case '4':
        sql = `UPDATE users SET tags APPEND 55 WHERE id = 1;`;
        break;
      case '5':
        sql = `DELETE FROM users WHERE id = 3;`;
        break;
      case '6':
        sql = `UPDATE users SET tags APPEND 12 WHERE id = 1;`;
        break;
      case '7':
        sql = `CREATE TABLE users (id INT PRIMARY KEY);`;
        break;
      case '8':
        sql = `ALTER TABLE users ADD COLUMN role STRING;`;
        break;
      case '9':
        sql = `DELETE FROM depts WHERE id = 1;`;
        break;
      case '10':
        sql = `BEGIN;\nINSERT INTO users (id, name, tags, dept_id) VALUES (7, "Grace", [77], 1);\nROLLBACK;`;
        break;
    }
    if (sql) {
      this.executeAndLogToRepl(sql);
    }
  }

  setZoom(zoom) {
    this.zoomLevel = Math.max(0.4, Math.min(2.5, zoom));
    this.applyTransform();
  }

  applyTransform() {
    this.heapCanvas.style.transform = `translate(${this.panX}px, ${this.panY}px) scale(${this.zoomLevel})`;
  }

  escapeHtml(str) {
    if (typeof str !== 'string') return String(str);
    return str.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  }
}

// Instantiate on load
window.addEventListener('DOMContentLoaded', () => {
  window.workbenchApp = new WorkbenchApp();
  window.app = window.workbenchApp;
});
