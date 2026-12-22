#include "datapipe/spsc_ring_buffer.hpp"

#include <atomic>
#include <cassert>
#include <cstdint>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <thread>

namespace {

struct MoveOnlyPayload {
  static inline std::atomic<int> alive_count{0};
  int id = 0;
  std::unique_ptr<int> owned;

  MoveOnlyPayload() = default;
  explicit MoveOnlyPayload(int v)
      : id(v), owned(std::make_unique<int>(v * 10)) {
    alive_count.fetch_add(1, std::memory_order_relaxed);
  }
  MoveOnlyPayload(const MoveOnlyPayload &) = delete;
  MoveOnlyPayload &operator=(const MoveOnlyPayload &) = delete;

  MoveOnlyPayload(MoveOnlyPayload &&other) noexcept
      : id(other.id), owned(std::move(other.owned)) {
    if (owned) {
      alive_count.fetch_add(1, std::memory_order_relaxed);
    }
  }
  MoveOnlyPayload &operator=(MoveOnlyPayload &&other) noexcept {
    if (this != &other) {
      if (owned) {
        alive_count.fetch_sub(1, std::memory_order_relaxed);
      }
      id = other.id;
      owned = std::move(other.owned);
    }
    return *this;
  }

  ~MoveOnlyPayload() {
    if (owned) {
      alive_count.fetch_sub(1, std::memory_order_relaxed);
    }
  }
};

void TestBasicAndBounds() {
  bool threw = false;
  try {
    datapipe::SpscRingBuffer<int> bad(0);
  } catch (const std::invalid_argument &) {
    threw = true;
  }
  assert(threw);

  datapipe::SpscRingBuffer<int> q(3);
  assert(q.Capacity() == 4);

  int out = -1;
  assert(!q.TryPop(out));

  for (int i = 0; i < 4; ++i) {
    assert(q.TryPush(i));
  }
  assert(!q.TryPush(99));

  for (int i = 0; i < 4; ++i) {
    assert(q.TryPop(out));
    assert(out == i);
  }
  assert(!q.TryPop(out));
}

void TestMoveOnlyAndDestructorCleanup() {
  MoveOnlyPayload::alive_count.store(0);
  {
    datapipe::SpscRingBuffer<MoveOnlyPayload> q(8);
    assert(q.TryEmplace(1));
    assert(q.TryEmplace(2));
    assert(q.TryEmplace(3));
    assert(MoveOnlyPayload::alive_count.load() == 3);

    MoveOnlyPayload out;
    assert(q.TryPop(out));
    assert(out.id == 1 && *out.owned == 10);
  }
  assert(MoveOnlyPayload::alive_count.load() == 0);
}

void TestConcurrentSpscIntegrity() {
  constexpr std::uint64_t kTotal = 1000000;
  datapipe::SpscRingBuffer<std::uint64_t> q(1024);

  std::jthread producer([&] {
    for (std::uint64_t i = 0; i < kTotal; ++i) {
      while (!q.TryPush(i)) {
        std::this_thread::yield();
      }
    }
  });

  std::uint64_t expected = 0;
  std::uint64_t val = 0;
  while (expected < kTotal) {
    if (q.TryPop(val)) {
      assert(val == expected);
      ++expected;
    } else {
      std::this_thread::yield();
    }
  }
  producer.join();
  assert(q.EmptyApprox());
}

} // namespace

int main() {
  TestBasicAndBounds();
  TestMoveOnlyAndDestructorCleanup();
  TestConcurrentSpscIntegrity();
  std::cout << "[PASS] All SpscRingBuffer tests passed.\n";
  return 0;
}
