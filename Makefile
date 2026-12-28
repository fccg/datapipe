CXX := clang++
CXXFLAGS := -std=c++23 -Wall -Wextra -Wpedantic -Iinclude
OPTFLAGS := -O3 -DNDEBUG

TESTS := spsc_ring_buffer_test core_types_test inmem_pipe_test merge_receiver_test dispatch_sender_test topology_integration_test file_wal_test

.PHONY: all test test-asan test-tsan example bench bench-topology clean

all: test

test:
	@mkdir -p build
	@for t in $(TESTS); do \
		$(CXX) $(CXXFLAGS) -O2 tests/$$t.cpp -o build/$$t && ./build/$$t || exit 1; \
	done

test-asan:
	@mkdir -p build
	@for t in $(TESTS); do \
		$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer \
			tests/$$t.cpp -o build/$${t}_asan && ./build/$${t}_asan || exit 1; \
	done

test-tsan:
	@mkdir -p build
	@for t in $(TESTS); do \
		$(CXX) $(CXXFLAGS) -O1 -g -fsanitize=thread -fno-omit-frame-pointer \
			tests/$$t.cpp -o build/$${t}_tsan && ./build/$${t}_tsan || exit 1; \
	done

bench:
	@mkdir -p build
	$(CXX) $(CXXFLAGS) $(OPTFLAGS) benchmarks/spsc_bench.cpp -o build/spsc_bench
	./build/spsc_bench

example:
	@mkdir -p build
	$(CXX) $(CXXFLAGS) -O2 examples/multi_camera_inference.cpp -o build/multi_camera_inference
	./build/multi_camera_inference

bench-topology:
	@mkdir -p build
	$(CXX) $(CXXFLAGS) $(OPTFLAGS) benchmarks/topology_bench.cpp -o build/topology_bench
	./build/topology_bench


clean:
	rm -rf build