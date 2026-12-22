#include "datapipe/spsc_ring_buffer.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <ios>
#include <iostream>
#include <thread>
#include <vector>

namespace {

struct UnalignedSpsc {
  explicit UnalignedSpsc(std::size_t cap) : buf(cap), mask(cap - 1) {}

  bool TryPush(std::uint64_t v) {
    const std::size_t h = head.load(std::memory_order_relaxed);
    if (h - tail.load(std::memory_order_acquire) == buf.size())
      return false;
    buf[h & mask] = v;
    head.store(h + 1, std::memory_order_release);
    return true;
  }

  bool TryPop(std::uint64_t &out) {
    const std::size_t t = tail.load(std::memory_order_relaxed);
    if (t == head.load(std::memory_order_acquire))
      return false;
    out = buf[t & mask];
    tail.store(t + 1, std::memory_order_release);
    return true;
  }

  std::vector<std::uint64_t> buf;
  std::size_t mask;
  std::atomic<std::size_t> head{0};
  std::atomic<std::size_t> tail{0};
};

template <typename Queue>
double RunBench(const char *name, std::uint64_t count) {
  Queue q(4096);
  const auto start = std::chrono::steady_clock::now();

  std::jthread producer([&] {
    for (std::uint64_t i = 0; i < count; ++i) {
      while (!q.TryPush(i)) {
      }
    }
  });

  std::uint64_t val = 0;
  std::uint64_t sum = 0;
  for (std::uint64_t i = 0; i < count; ++i) {
    while (!q.TryPop(val)) {
    }
    sum += val;
  }
  producer.join();

  const auto end = std::chrono::steady_clock::now();
  const double sec = std::chrono::duration<double>(end - start).count();
  const double mops = (static_cast<double>(count) / sec) / 1e6;
  std::cout << std::left << std::setw(28) << name << ": " << std::fixed
            << std::setprecision(2) << mops
            << " M ops/sec  (elapsed=" << sec * 1000.0
            << " ms, checksum=" << sum << ")\n";
  return mops;
}

} // namespace

int main() {
  constexpr std::uint64_t kCount = 20000000;
  const double baseline =
      RunBench<UnalignedSpsc>("Unaligned SPSC (baseline)", kCount);
  const double optimized = RunBench<datapipe::SpscRingBuffer<std::uint64_t>>(
      "Aligned+Cached SpscRingBuf", kCount);
  std::cout << "Speedup: " << std::fixed << std::setprecision(2)
            << (optimized / baseline) << "x\n";
  return 0;
}
