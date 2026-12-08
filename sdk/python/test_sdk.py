"""Verification tests for the Python ctypes CustomDB SDK."""

import tempfile
from customdb import CustomDB, CustomDBError


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="cdb_py_sdk_") as tmpdir:
        with CustomDB(tmpdir) as db:
            db.exec("CREATE TABLE items (id INT PRIMARY KEY, tags MULTI INT);")
            db.insert_tags("items", "tags", 0, [10, 20, 30], metas=[100, 200, 300])
            db.insert_tags("items", "tags", 1, [20, 30, 40])
            assert db.pool_unique_count("items", "tags") == 4
            assert db.heap_bytes_used() > 0

            db.append_tag("items", "tags", 1, 50, meta=500)
            assert db.pool_unique_count("items", "tags") == 5

            db.remove_tag("items", "tags", 0, 10)
            assert db.pool_unique_count("items", "tags") == 4

            assert db.intersect_tags("items", "tags", [20, 30]) == [0, 1]
            assert db.intersect_tags("items", "tags", [20, 50]) == [1]

            # String tags + UTF-8 / quotes / empty / large payload
            db.exec("CREATE TABLE docs (id INT PRIMARY KEY, tags MULTI STRING);")
            db.insert_tags("docs", "tags", 0, ["ai", "db"], metas=[10, 20])
            db.insert_tags("docs", "tags", 1, ["ai", "systems"], metas=[50, 60])
            db.insert_tags("docs", "tags", 2, ["café", "🚀", "", "x" * 2048])
            assert db.pool_unique_count("docs", "tags") == 7
            assert db.intersect_tags("docs", "tags", ["ai"]) == [0, 1]
            assert db.intersect_tags("docs", "tags", ["café", "🚀"]) == [2]
            assert db.intersect_tags("docs", "tags", [""]) == [2]
            assert db.exec(
                'SELECT * FROM docs WHERE tags CONTAINS "ai" META >= 50;'
            ) == [1]

            # Error propagation
            try:
                db.append_tag("items", "tags", 1, 50)
                assert False, "Expected duplicate tag error"
            except CustomDBError:
                pass

    print("Python SDK tests passed!")


if __name__ == "__main__":
    main()
