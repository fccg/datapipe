CXX := clang++
AR  := ar
CXXFLAGS := -std=c++23 -Wall -Wextra -Wpedantic -Iinclude
OPTFLAGS := -O3 -DNDEBUG
ASANFLAGS := -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer
TSANFLAGS := -O1 -g -fsanitize=thread -fno-omit-frame-pointer

ifeq ($(OS),Windows_NT)
	SOCKET_LIBS := -lws2_32
	EXE_EXT := .exe

	# Unpacked librdkafka.redist NuGet package (Windows x64).
	RDKAFKA_ROOT ?= .deps/librdkafka
	KAFKA_INCLUDE := $(RDKAFKA_ROOT)/build/native/include
	KAFKA_BIN := $(RDKAFKA_ROOT)/runtimes/win-x64/native
	KAFKA_IMPLIB := $(firstword $(wildcard $(RDKAFKA_ROOT)/build/native/lib/win/x64/win-x64-Release/*/librdkafka.lib))
	ifneq ($(and $(wildcard $(KAFKA_INCLUDE)/librdkafka/rdkafka.h),$(KAFKA_IMPLIB),$(wildcard $(KAFKA_BIN)/librdkafka.dll)),)
		KAFKA_CXXFLAGS := -DDATAPIPE_WITH_RDKAFKA -isystem $(KAFKA_INCLUDE)
		KAFKA_LIBS := $(KAFKA_IMPLIB)
		KAFKA_DLLS := $(patsubst $(KAFKA_BIN)/%,build/%,$(wildcard $(KAFKA_BIN)/*.dll))
	endif
else ifneq ($(wildcard /opt/homebrew/include/librdkafka/rdkafka.h),)
	KAFKA_CXXFLAGS := -DDATAPIPE_WITH_RDKAFKA -I/opt/homebrew/include
	KAFKA_LIBS     := -L/opt/homebrew/lib -lrdkafka
endif

LIB_SRCS := \
	src/inmem_transport.cpp \
	src/file_wal_transport.cpp \
	src/socket_transport.cpp \
	src/transport_factory.cpp \
	src/kafka_transport.cpp

LIB_OBJS      := $(patsubst src/%.cpp,build/obj/%.o,$(LIB_SRCS))
LIB_OBJS_ASAN := $(patsubst src/%.cpp,build/obj_asan/%.o,$(LIB_SRCS))
LIB_OBJS_TSAN := $(patsubst src/%.cpp,build/obj_tsan/%.o,$(LIB_SRCS))
LIB_OBJS_OPT  := $(patsubst src/%.cpp,build/obj_opt/%.o,$(LIB_SRCS))

LIB      := build/libdatapipe.a
LIB_ASAN := build/libdatapipe_asan.a
LIB_TSAN := build/libdatapipe_tsan.a
LIB_OPT  := build/libdatapipe_opt.a

TESTS := spsc_ring_buffer_test core_types_test inmem_pipe_test merge_receiver_test dispatch_sender_test topology_integration_test file_wal_test socket_transport_test

.PHONY: all lib test test-kafka test-asan test-tsan example bench bench-topology clean

all: test

lib: $(LIB)

ifeq ($(OS),Windows_NT)
# The same source builds either the stub or the real transport.
ifneq ($(KAFKA_CXXFLAGS),$(file <build/kafka.flags))
.PHONY: build/kafka.flags
endif
build/kafka.flags:
	@mkdir -p build
	@echo "$(KAFKA_CXXFLAGS)" > $@

$(filter %/kafka_transport.o,$(LIB_OBJS) $(LIB_OBJS_ASAN) $(LIB_OBJS_TSAN) $(LIB_OBJS_OPT)): build/kafka.flags

ifneq ($(KAFKA_DLLS),)
# Keep the runtime next to the executables without changing the user's PATH.
$(LIB) $(LIB_ASAN) $(LIB_TSAN) $(LIB_OPT): | $(KAFKA_DLLS)
$(KAFKA_DLLS): build/%.dll: $(KAFKA_BIN)/%.dll
	@mkdir -p build
	@cp "$<" "$@"
endif
endif

build/obj/%.o: src/%.cpp
	@mkdir -p build/obj
	$(CXX) $(CXXFLAGS) $(KAFKA_CXXFLAGS) -O2 -Isrc -c $< -o $@

$(LIB): $(LIB_OBJS)
	$(AR) rcs $@ $^

build/obj_asan/%.o: src/%.cpp
	@mkdir -p build/obj_asan
	$(CXX) $(CXXFLAGS) $(KAFKA_CXXFLAGS) $(ASANFLAGS) -Isrc -c $< -o $@

$(LIB_ASAN): $(LIB_OBJS_ASAN)
	$(AR) rcs $@ $^

build/obj_tsan/%.o: src/%.cpp
	@mkdir -p build/obj_tsan
	$(CXX) $(CXXFLAGS) $(KAFKA_CXXFLAGS) $(TSANFLAGS) -Isrc -c $< -o $@

$(LIB_TSAN): $(LIB_OBJS_TSAN)
	$(AR) rcs $@ $^

build/obj_opt/%.o: src/%.cpp
	@mkdir -p build/obj_opt
	$(CXX) $(CXXFLAGS) $(KAFKA_CXXFLAGS) $(OPTFLAGS) -Isrc -c $< -o $@

$(LIB_OPT): $(LIB_OBJS_OPT)
	$(AR) rcs $@ $^

test: $(LIB)
	@for t in $(TESTS); do \
		$(CXX) $(CXXFLAGS) -O2 tests/$$t.cpp $(LIB) -o build/$$t $(SOCKET_LIBS) $(KAFKA_LIBS) && ./build/$$t || exit 1; \
	done

ifneq ($(KAFKA_LIBS),)
test-kafka: build/kafka_transport_test$(EXE_EXT)
	./$<

build/kafka_transport_test$(EXE_EXT): tests/kafka_transport_test.cpp $(LIB)
	$(CXX) $(CXXFLAGS) -O2 $< $(LIB) -o $@ $(SOCKET_LIBS) $(KAFKA_LIBS)
else
test-kafka:
	$(error librdkafka not found. On Windows x64 unpack librdkafka.redist into .deps/librdkafka or set RDKAFKA_ROOT)
endif

test-asan: $(LIB_ASAN)
	@for t in $(TESTS); do \
		$(CXX) $(CXXFLAGS) $(ASANFLAGS) tests/$$t.cpp $(LIB_ASAN) -o build/$${t}_asan $(SOCKET_LIBS) $(KAFKA_LIBS) && ./build/$${t}_asan || exit 1; \
	done

test-tsan: $(LIB_TSAN)
	@for t in $(TESTS); do \
		$(CXX) $(CXXFLAGS) $(TSANFLAGS) tests/$$t.cpp $(LIB_TSAN) -o build/$${t}_tsan $(SOCKET_LIBS) $(KAFKA_LIBS) && ./build/$${t}_tsan || exit 1; \
	done

bench:
	@mkdir -p build
	$(CXX) $(CXXFLAGS) $(OPTFLAGS) benchmarks/spsc_bench.cpp -o build/spsc_bench
	./build/spsc_bench

example: $(LIB)
	$(CXX) $(CXXFLAGS) -O2 examples/multi_camera_inference.cpp $(LIB) -o build/multi_camera_inference $(SOCKET_LIBS) $(KAFKA_LIBS)
	./build/multi_camera_inference

bench-topology: $(LIB_OPT)
	$(CXX) $(CXXFLAGS) $(OPTFLAGS) benchmarks/topology_bench.cpp $(LIB_OPT) -o build/topology_bench $(SOCKET_LIBS) $(KAFKA_LIBS)
	./build/topology_bench

clean:
	rm -rf build
