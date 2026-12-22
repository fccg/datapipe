#pragma once

#include <atomic>
#include <bit>
#include <cstddef>
#include <memory>
#include <new>
#include <stdexcept>
#include <utility>

namespace datapipe {

#if defined(__APPLE__) && defined(__aarch64__)
inline constexpr std::size_t kCacheLineSize = 128;
#else
inline constexpr std::size_t kCacheLineSize = 64;
#endif

template <typename T> class SpscRingBuffer {
public:
  explicit SpscRingBuffer(std::size_t min_capacity)
      : capacity_(NormalizeCapacity(min_capacity)), mask_(capacity_ - 1),
        slots_(std::make_unique<Slot[]>(capacity_)) {}

  ~SpscRingBuffer() noexcept {
    std::size_t tail = tail_.load(std::memory_order_relaxed);
    const std::size_t head = head_.load(std::memory_order_relaxed);
    while (tail != head) {
      std::destroy_at(SlotPtr(tail & mask_));
      ++tail;
    }
  }

  SpscRingBuffer(const SpscRingBuffer &) = delete;
  SpscRingBuffer &operator=(const SpscRingBuffer &) = delete;
  SpscRingBuffer(SpscRingBuffer &&) = delete;
  SpscRingBuffer &operator=(SpscRingBuffer &&) = delete;

  template <typename... Args> [[nodiscard]] bool TryEmplace(Args &&...args) {
    const std::size_t head = head_.load(std::memory_order_relaxed);
    if (head - cache_tail_ == capacity_) [[unlikely]] {
      cache_tail_ = tail_.load(std::memory_order_acquire);
      if (head - cache_tail_ == capacity_) {
        return false;
      }
    }

    std::construct_at(RawSlotptr(head & mask_), std::forward<Args>(args)...);
    head_.store(head + 1, std::memory_order_release);
    return true;
  }

  [[nodiscard]] bool TryPush(const T &item)
    requires std::is_copy_constructible_v<T>
  {
    return TryEmplace(item);
  }

  [[nodiscard]] bool TryPush(T &&item) { return TryEmplace(std::move(item)); }

  [[nodiscard]] bool TryPop(T &out) {
    const std::size_t tail = tail_.load(std::memory_order_relaxed);
    if (tail == cache_head_) [[unlikely]] {
      cache_head_ = head_.load(std::memory_order_acquire);
      if (tail == cache_head_) {
        return false;
      }
    }

    T *ptr = SlotPtr(tail & mask_);
    out = std::move(*ptr);
    std::destroy_at(ptr);
    tail_.store(tail + 1, std::memory_order_release);
    return true;
  }

  [[nodiscard]] std::size_t Capacity() const noexcept { return capacity_; }

  [[nodiscard]] std::size_t SizeApprox() const noexcept {
    const std::size_t head = head_.load(std::memory_order_acquire);
    const std::size_t tail = tail_.load(std::memory_order_acquire);
    return head - tail;
  }

  [[nodiscard]] bool EmptyApprox() const noexcept { return SizeApprox() == 0; }

private:
  struct Slot {
    alignas(T) std::byte storage[sizeof(T)];
  };

  static std::size_t NormalizeCapacity(std::size_t n) {
    if (n == 0) {
      throw std::invalid_argument("SpscRingBuffer capacity must be > 0");
    }

    return std::bit_ceil(n);
  }

  T *RawSlotptr(std::size_t index) noexcept {
    return reinterpret_cast<T *>(slots_[index].storage);
  };

  T *SlotPtr(std::size_t index) noexcept {
    return std::launder(RawSlotptr(index));
  }

  const std::size_t capacity_;
  const std::size_t mask_;
  std::unique_ptr<Slot[]> slots_;

  alignas(kCacheLineSize) std::atomic<std::size_t> head_{0};
  std::size_t cache_tail_{0};

  alignas(kCacheLineSize) std::atomic<std::size_t> tail_{0};
  std::size_t cache_head_{0};
};

} // namespace datapipe
