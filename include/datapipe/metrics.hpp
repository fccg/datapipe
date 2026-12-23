#pragma once

#include <atomic>
#include <cstdint>
namespace datapipe {

struct PipeMetricsSnapshot {
  std::uint64_t sent_total = 0;
  std::uint64_t received_total = 0;
  std::uint64_t acked_total = 0;
  std::uint64_t nacked_total = 0;
  std::uint64_t dropped_total = 0;
  std::uint64_t timeout_total = 0;
};

class PipeMetrics {
public:
  void IncSent(std::uint64_t n = 1) noexcept {
    sent_.fetch_add(n, std::memory_order_relaxed);
  }

  void IncReceived(std::uint64_t n = 1) noexcept {
    received_.fetch_add(n, std::memory_order_relaxed);
  }

  void IncAcked(std::uint64_t n = 1) noexcept {
    acked_.fetch_add(n, std::memory_order_relaxed);
  }

  void IncNacked(std::uint64_t n = 1) noexcept {
    nacked_.fetch_add(n, std::memory_order_relaxed);
  }

  void IncDropped(std::uint64_t n = 1) noexcept {
    dropped_.fetch_add(n, std::memory_order_relaxed);
  }

  void IncTimeout(std::uint64_t n = 1) noexcept {
    timeout_.fetch_add(n, std::memory_order_relaxed);
  }

  [[nodiscard]] PipeMetricsSnapshot Snapshot() const noexcept {
    return PipeMetricsSnapshot{
        .sent_total = sent_.load(std::memory_order_relaxed),
        .received_total = received_.load(std::memory_order_relaxed),
        .acked_total = acked_.load(std::memory_order_relaxed),
        .nacked_total = nacked_.load(std::memory_order_relaxed),
        .dropped_total = dropped_.load(std::memory_order_relaxed),
        .timeout_total = timeout_.load(std::memory_order_relaxed),
    };
  }

private:
  std::atomic<std::uint64_t> sent_{0};
  std::atomic<std::uint64_t> received_{0};
  std::atomic<std::uint64_t> acked_{0};
  std::atomic<std::uint64_t> nacked_{0};
  std::atomic<std::uint64_t> dropped_{0};
  std::atomic<std::uint64_t> timeout_{0};
};

} // namespace datapipe