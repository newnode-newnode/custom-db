"""Python ctypes SDK FFI overhead benchmark (Area 4)."""

import random
import statistics
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sdk" / "python"))
from customdb import CustomDB


def pct(vals: list[float], q: float) -> float:
    idx = int(q * (len(vals) - 1))
    return vals[idx]


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="cdb_py_bench_") as d:
        with CustomDB(d) as db:
            db.exec("CREATE TABLE f (id INT PRIMARY KEY, tags MULTI INT);")
            for r in range(100000):
                db.insert_tags("f", "tags", r, [1, 100 + (r % 50), 1000 + (r % 2000)])

            rng = random.Random(777)
            n_q = 10000
            lats: list[float] = []
            for _ in range(n_q):
                q = [1, 100 + rng.randrange(50), 1000 + rng.randrange(2000)]
                t0 = time.perf_counter_ns()
                _ = db.intersect_tags("f", "tags", q)
                t1 = time.perf_counter_ns()
                lats.append((t1 - t0) / 1000.0)

            lats.sort()
            print(
                f"| Python ctypes (`intersect_tags`) | {n_q} | "
                f"{statistics.mean(lats):.2f} | {pct(lats, 0.50):.2f} | "
                f"{pct(lats, 0.99):.2f} | {pct(lats, 0.999):.2f} |"
            )


if __name__ == "__main__":
    main()
