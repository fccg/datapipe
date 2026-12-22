CXX := clang++
CXXFLAGS := -std=c++23 -Wall -Wextra -Wpedantic -Iinclude
OPTFLAGS := -O3 -DNDEBUG

.PHONY: all test test-asan test-tsan bench clean

all: test

test:
	@mkdir -p build
	$(CXX) $(CXXFLAGS) -O2 tests/spsc_ring_buffer_test.cpp -o build/spsc_test
	./build/spsc_test

test-asan:
	@mkdir -p build
	$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer \
		tests/spsc_ring_buffer_test.cpp -o build/spsc_test_asan
	./build/spsc_test_asan

test-tsan:
	@mkdir -p build
	$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=thread -fno-omit-frame-pointer \
		tests/spsc_ring_buffer_test.cpp -o build/spsc_test_tsan
	./build/spsc_test_tsan

bench:
	@mkdir -p build
	$(CXX) $(CXXFLAGS) $(OPTFLAGS) benchmarks/spsc_bench.cpp -o build/spsc_bench
	./build/spsc_bench

clean:
	rm -rf build