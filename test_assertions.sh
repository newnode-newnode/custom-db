#!/usr/bin/env bash
set -euo pipefail

URL="http://127.0.0.1:8080"

run_sql() {
    local sql="$1"
    local expect_ok="$2"
    local resp
    resp=$(curl -s -X POST "$URL/query" \
        -H "Content-Type: application/json" \
        -d "{\"sql\": $(printf '%s' "$sql" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')}")
    
    local ok
    ok=$(printf '%s' "$resp" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("ok", False))')
    
    if [[ "$ok" == "$expect_ok" ]]; then
        echo "[PASS] ($expect_ok) -> $sql"
    else
        echo "[FAIL] Expected ok=$expect_ok, got ok=$ok -> $sql"
        echo "       Response: $resp"
        exit 1
    fi
}

curl -s -X POST "$URL/reset?clean=1" > /dev/null

# Valid operations (expect True)
run_sql 'CREATE TABLE depts (id INT PRIMARY KEY, name STRING UNIQUE NOT NULL);' "True"
run_sql 'CREATE TABLE users (id INT PRIMARY KEY, name STRING NOT NULL, age INT, tags MULTI INT, dept_id INT REFERENCES depts(id) ON DELETE RESTRICT);' "True"
run_sql 'INSERT INTO depts VALUES (10, "Systems");' "True"
run_sql 'INSERT INTO users VALUES (1, "Alice", 22, [10, 12, 100], 10);' "True"
run_sql 'INSERT INTO users VALUES (2, "Bob", 25, [11, 12, 109], 10);' "True"
run_sql 'INSERT INTO users VALUES (3, "Charlie", 30, [], NULL);' "True"
run_sql 'UPDATE users SET tags REMOVE 12 WHERE id = 1;' "True"
run_sql 'ALTER TABLE users ADD COLUMN role STRING;' "True"
run_sql 'ALTER TABLE users DROP COLUMN role;' "True"
run_sql '.checkpoint' "True"

# Expected errors / guardrails (expect False)
run_sql 'CREATE TABLE depts (id INT PRIMARY KEY);' "False"
run_sql 'INSERT INTO users VALUES (4, "DupCell", 20, [5, 5], 10);' "False"
run_sql 'INSERT INTO users VALUES (1, "DupPK", 20, [5], 10);' "False"
run_sql 'INSERT INTO users VALUES (4, "BadFK", 20, [5], 999);' "False"
run_sql 'DELETE FROM depts WHERE id = 10;' "False"

echo "All automated C++ engine assertions passed!"
