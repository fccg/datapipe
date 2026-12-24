#pragma once

#include "datapipe/delivery.hpp"
#include "datapipe/error.hpp"
#include "datapipe/pipe_receiver.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <fstream>
#include <iterator>
#include <memory>
#include <sys/wait.h>
#include <utility>
#include <vector>
namespace datapipe::topology {

struct MergeOptions {
  std::size_t per_input_quota = 8;
  std::chrono::milliseconds wait_slice{1};
};

template <typename T, typename C = void> class MergeReceiver {
public:
  explicit MergeReceiver(
      std::vector<std::unique_ptr<PipeReceiver<T, C>>> inputs,
      MergeOptions options = {})
      : inputs_(std::move(inputs)), options_(options) {
    if (inputs_.empty()) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              " MergeReceiver requires at least one input ");
    }

    for (const auto &input : inputs_) {
      if (!input) {
        throw DataPipeException(ErrorCode::kInvalidConfig,
                                "MergeReceiver input must not be null");
      }
    }

    if (options_.per_input_quota == 0) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "MergeOptions::per_input_quota must be > 0");
    }

    if (options_.wait_slice.count() <= 0) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "MergeOptions::wait_slice must be > 0");
    }
  }

  ~MergeReceiver() noexcept { Close(); }

  MergeReceiver(const MergeReceiver &) = delete;
  MergeReceiver &operator=(const MergeReceiver &) = delete;

  std::size_t PollBatch(std::size_t max_count,
                        std::chrono::milliseconds timeout,
                        std::vector<Delivery<T>> &out) {
    if (closed_.load(std::memory_order_acquire) || max_count == 0) {
      return 0;
    }

    const std::size_t fast = PollNonBlocking(max_count, out);
    if (fast > 0 || timeout.count() <= 0) {
      return fast;
    }

    const bool infinite = (timeout == std::chrono::milliseconds::max());
    const auto deadline = infinite
                              ? std::chrono::steady_clock::time_point::max()
                              : std::chrono::steady_clock::now() + timeout;

    while (!closed_.load(std::memory_order_acquire)) {
      std::chrono::milliseconds slice = options_.wait_slice;
      if (!infinite) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
          break;
        }

        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline -
                                                                  now);
        if (remaining.count() <= 0) {
          break;
        }

        slice = std::min(slice, remaining);
      }

      const std::size_t wait_idx = wait_cursor_;
      wait_cursor_ = (wait_cursor_ + 1) % inputs_.size();

      const std::size_t first_limit =
          std::min(options_.per_input_quota, max_count);
      const std::size_t first =
          inputs_[wait_idx]->PollBatch(first_limit, slice, out);
      if (first > 0) {
        cursor_ = (wait_idx + 1) % inputs_.size();
        if (first < max_count) {
          return first + PollNonBlocking(max_count - first, out);
        }
        return first;
      }

      const std::size_t scanned = PollNonBlocking(max_count, out);
      if (scanned > 0) {
        return scanned;
      }
    }
    return 0;
  }

  void Close() noexcept {
    if (closed_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    for (auto &input : inputs_) {
      if (input) {
        input->Close();
      }
    }
  }

  [[nodiscard]] std::size_t InputCount() const noexcept {
    return inputs_.size();
  }

private:
  std::size_t PollNonBlocking(std::size_t max_count,
                              std::vector<Delivery<T>> &out) {
    std::size_t total = 0;
    const std::size_t num_inputs = inputs_.size();

    while (total < max_count) {
      bool progressed = false;
      const std::size_t start = cursor_;
      for (std::size_t i = 0; i < num_inputs && total < max_count; ++i) {
        const std::size_t idx = (start + i) % num_inputs;
        const std::size_t quota =
            std::min(options_.per_input_quota, max_count - total);
        const std::size_t n =
            inputs_[idx]->PollBatch(quota, std::chrono::milliseconds(0), out);
        if (n > 0) {
          total += n;
          progressed = true;
          cursor_ = (idx + 1) % num_inputs;
        }
      }
      if (!progressed) {
        break;
      }
    }
    return total;
  }

  std::vector<std::unique_ptr<PipeReceiver<T, C>>> inputs_;
  MergeOptions options_;
  std::size_t cursor_ = 0;
  std::size_t wait_cursor_ = 0;
  std::atomic_bool closed_{false};
};

} // namespace datapipe::topology