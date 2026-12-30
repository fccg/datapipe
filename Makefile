CXX := clang++
AR  := ar
CXXFLAGS := -std=c++23 -Wall -Wextra -Wpedantic -Iinclude
OPTFLAGS := -O3 -DNDEBUG
ASANFLAGS := -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer
TSANFLAGS := -O1 -g -fsanitize=thread -fno-omit-frame-pointer

ifeq ($(OS),Windows_NT)
	SOCKET_LIBS := -lws2_32
else
	SOCKET_LIBS :=
endif

LIB_SRCS := \
	src/inmem_transport.cpp \
	src/file_wal_transport.cpp \
	src/socket_transport.cpp \
	src/transport_factory.cpp

LIB_OBJS      := $(patsubst src/%.cpp,build/obj/%.o,$(LIB_SRCS))
LIB_OBJS_ASAN := $(patsubst src/%.cpp,build/obj_asan/%.o,$(LIB_SRCS))
LIB_OBJS_TSAN := $(patsubst src/%.cpp,build/obj_tsan/%.o,$(LIB_SRCS))
LIB_OBJS_OPT  := $(patsubst src/%.cpp,build/obj_opt/%.o,$(LIB_SRCS))

LIB      := build/libdatapipe.a
LIB_ASAN := build/libdatapipe_asan.a
LIB_TSAN := build/libdatapipe_tsan.a
LIB_OPT  := build/libdatapipe_opt.a

TESTS := spsc_ring_buffer_test core_types_test inmem_pipe_test merge_receiver_test dispatch_sender_test topology_integration_test file_wal_test socket_transport_test

.PHONY: all lib test test-asan test-tsan example bench bench-topology clean

all: test

lib: $(LIB)

build/obj/%.o: src/%.cpp
	@mkdir -p build/obj
	$(CXX) $(CXXFLAGS) -O2 -Isrc -c $< -o $@

$(LIB): $(LIB_OBJS)
	$(AR) rcs $@ $^

build/obj_asan/%.o: src/%.cpp
	@mkdir -p build/obj_asan
	$(CXX) $(CXXFLAGS) $(ASANFLAGS) -Isrc -c $< -o $@

$(LIB_ASAN): $(LIB_OBJS_ASAN)
	$(AR) rcs $@ $^

build/obj_tsan/%.o: src/%.cpp
	@mkdir -p build/obj_tsan
	$(CXX) $(CXXFLAGS) $(TSANFLAGS) -Isrc -c $< -o $@

$(LIB_TSAN): $(LIB_OBJS_TSAN)
	$(AR) rcs $@ $^

build/obj_opt/%.o: src/%.cpp
	@mkdir -p build/obj_opt
	$(CXX) $(CXXFLAGS) $(OPTFLAGS) -Isrc -c $< -o $@

$(LIB_OPT): $(LIB_OBJS_OPT)
	$(AR) rcs $@ $^

test: $(LIB)
	@for t in $(TESTS); do \
		$(CXX) $(CXXFLAGS) -O2 tests/$$t.cpp $(LIB) -o build/$$t $(SOCKET_LIBS) && ./build/$$t || exit 1; \
	done

test-asan: $(LIB_ASAN)
	@for t in $(TESTS); do \
		$(CXX) $(CXXFLAGS) $(ASANFLAGS) tests/$$t.cpp $(LIB_ASAN) -o build/$${t}_asan $(SOCKET_LIBS) && ./build/$${t}_asan || exit 1; \
	done

test-tsan: $(LIB_TSAN)
	@for t in $(TESTS); do \
		$(CXX) $(CXXFLAGS) $(TSANFLAGS) tests/$$t.cpp $(LIB_TSAN) -o build/$${t}_tsan $(SOCKET_LIBS) && ./build/$${t}_tsan || exit 1; \
	done

bench:
	@mkdir -p build
	$(CXX) $(CXXFLAGS) $(OPTFLAGS) benchmarks/spsc_bench.cpp -o build/spsc_bench
	./build/spsc_bench

example: $(LIB)
	$(CXX) $(CXXFLAGS) -O2 examples/multi_camera_inference.cpp $(LIB) -o build/multi_camera_inference $(SOCKET_LIBS)
	./build/multi_camera_inference

bench-topology: $(LIB_OPT)
	$(CXX) $(CXXFLAGS) $(OPTFLAGS) benchmarks/topology_bench.cpp $(LIB_OPT) -o build/topology_bench $(SOCKET_LIBS)
	./build/topology_bench

clean:
	rm -rf build
