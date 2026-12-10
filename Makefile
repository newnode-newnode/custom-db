CXX := g++
CXXFLAGS := -std=c++17 -O3 -Wall -Wextra -Werror -pthread
BENCH_FLAGS := -std=c++17 -O3 -DNDEBUG -march=native -Wall -Wextra -Werror -pthread
ASAN_FLAGS := -std=c++17 -O1 -g -Wall -Wextra -Werror -fsanitize=address,undefined -fno-omit-frame-pointer -pthread
TSAN_FLAGS := -std=c++17 -O2 -g -Wall -Wextra -Werror -fsanitize=thread -pthread
DUCKDB_LD := $(if $(wildcard /usr/include/duckdb.hpp /usr/local/include/duckdb.hpp /opt/homebrew/include/duckdb.hpp),-lduckdb,)

UNAME_S := $(shell uname -s)
ifeq ($(UNAME_S),Darwin)
  SHARED_EXT := dylib
  SHARED_FLAGS := -dynamiclib -fPIC
else
  SHARED_EXT := so
  SHARED_FLAGS := -shared -fPIC
endif
SHARED_LIB := libcustomdb.$(SHARED_EXT)

.PHONY: all shared asan tsan bench bench-suite test clean

all: libcustomdb.a db_engine

shared: $(SHARED_LIB)

$(SHARED_LIB): customdb.cpp customdb.h
	$(CXX) $(CXXFLAGS) $(SHARED_FLAGS) customdb.cpp -o $(SHARED_LIB)

customdb.o: customdb.cpp customdb.h
	$(CXX) $(CXXFLAGS) -c customdb.cpp -o customdb.o

libcustomdb.a: customdb.o
	ar rcs libcustomdb.a customdb.o

db_engine: server_main.cpp libcustomdb.a customdb.h
	$(CXX) $(CXXFLAGS) server_main.cpp libcustomdb.a -o db_engine

bench: libcustomdb.a benchmarks/bench.cpp customdb.h
	$(CXX) $(BENCH_FLAGS) -I. benchmarks/bench.cpp libcustomdb.a -lsqlite3 $(DUCKDB_LD) -o bench

bench-suite: libcustomdb.a benchmarks/bench_suite.cpp customdb.h
	$(CXX) $(BENCH_FLAGS) -I. benchmarks/bench_suite.cpp libcustomdb.a -lsqlite3 -o bench_suite

asan: customdb.cpp customdb.h tests/test_c_abi.cpp tests/test_differential.cpp tests/test_recovery.cpp tests/test_phase1_durability.cpp tests/test_phase2_perf.cpp tests/test_phase3_resilience.cpp tests/test_fuzz_smoke.cpp
	$(CXX) $(ASAN_FLAGS) -I. tests/test_c_abi.cpp customdb.cpp -o test_c_abi
	$(CXX) $(ASAN_FLAGS) -I. tests/test_differential.cpp customdb.cpp -o test_differential
	$(CXX) $(ASAN_FLAGS) -I. tests/test_recovery.cpp customdb.cpp -o test_recovery
	$(CXX) $(ASAN_FLAGS) -I. tests/test_phase1_durability.cpp customdb.cpp -o test_phase1_durability
	$(CXX) $(ASAN_FLAGS) -I. tests/test_phase2_perf.cpp customdb.cpp -o test_phase2_perf
	$(CXX) $(ASAN_FLAGS) -I. tests/test_phase3_resilience.cpp customdb.cpp -o test_phase3_resilience
	$(CXX) $(ASAN_FLAGS) -I. tests/test_fuzz_smoke.cpp customdb.cpp -o test_fuzz_smoke

fuzz: customdb.cpp customdb.h fuzz/fuzz_exec.cpp fuzz/fuzz_recovery.cpp
	clang++ -std=c++17 -O1 -g -fsanitize=fuzzer,address,undefined -fno-omit-frame-pointer -pthread -I. fuzz/fuzz_exec.cpp customdb.cpp -o fuzz_exec
	clang++ -std=c++17 -O1 -g -fsanitize=fuzzer,address,undefined -fno-omit-frame-pointer -pthread -I. fuzz/fuzz_recovery.cpp customdb.cpp -o fuzz_recovery

tsan: customdb.cpp customdb.h tests/test_concurrency.cpp
	$(CXX) $(TSAN_FLAGS) -I. tests/test_concurrency.cpp customdb.cpp -o test_concurrency

test: asan
	./test_c_abi

clean:
	rm -f customdb.o libcustomdb.a libcustomdb.so libcustomdb.dylib db_engine test_c_abi test_differential test_recovery test_phase1_durability test_phase2_perf test_phase3_resilience test_fuzz_smoke test_concurrency fuzz_exec fuzz_recovery bench bench_suite db.wal db.ckpt LOCK
	rm -rf *.dSYM scripts/__pycache__ sdk/python/__pycache__ /tmp/cdb_test_* /tmp/cdb_bench_* /tmp/cdb_suite_*
