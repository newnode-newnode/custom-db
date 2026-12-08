CXX := g++
CXXFLAGS := -std=c++17 -O3 -Wall -Wextra -Werror -pthread
ASAN_FLAGS := -std=c++17 -O1 -g -Wall -Wextra -Werror -fsanitize=address,undefined -fno-omit-frame-pointer -pthread

.PHONY: all asan test clean

all: libcustomdb.a db_engine

customdb.o: customdb.cpp customdb.h
	$(CXX) $(CXXFLAGS) -c customdb.cpp -o customdb.o

libcustomdb.a: customdb.o
	ar rcs libcustomdb.a customdb.o

db_engine: server_main.cpp libcustomdb.a customdb.h
	$(CXX) $(CXXFLAGS) server_main.cpp libcustomdb.a -o db_engine

asan: customdb.cpp customdb.h tests/test_c_abi.cpp
	$(CXX) $(ASAN_FLAGS) -I. tests/test_c_abi.cpp customdb.cpp -o test_c_abi

test: asan
	./test_c_abi

clean:
	rm -f customdb.o libcustomdb.a db_engine test_c_abi db.wal db.ckpt
	rm -rf /tmp/cdb_test_*
