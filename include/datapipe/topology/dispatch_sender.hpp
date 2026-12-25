#pragma once

#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include "datapipe/pipe_sender.hpp"
#include "datapipe/topology/routing_policy.hpp"
#include <atomic>
#include <chrono>
#include <cstddef>
#include <iterator>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

namespace datapipe::topology {

template <typename T, typename C = void> class DispatchSender {
public:
  explicit DispatchSender(
      std::vector<std::unique_ptr<PipeSender<T, C>>> outputs,
      RoutingPolicy policy = RoutingPolicy::kRoundRobin)
      : outputs_(std::move(outputs)), policy_(policy) {
    if (outputs_.empty()) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "DispatchSender requires at least one output");
    }
    for (const auto &output : outputs_) {
      if (!output) {
        throw DataPipeException(ErrorCode::kInvalidConfig,
                                "DispatchSender output must not be null");
      }
    }
  }

  ~DispatchSender() noexcept { Close(); }

  DispatchSender(const DispatchSender &) = delete;
  DispatchSender &operator=(const DispatchSender &) = delete;

  [[nodiscard]] SendResult
  Send(Envelope<T> msg,
       std::chrono::milliseconds timeout = std::chrono::milliseconds::max()) {
    if (closed_.load(std::memory_order_acquire)) {
      throw DataPipeException(ErrorCode::kClosed, "DispatchSender is closed");
    }

    const std::size_t idx = SelectTarget(msg.key);
    return outputs_[idx]->Send(std::move(msg), timeout);
  }

  void Flush(std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    if (closed_.load(std::memory_order_acquire)) {
      return;
    }

    for (auto &output : outputs_) {
      if (output) {
        output->Flush(timeout);
      }
    }
  }

  void Close() noexcept {
    if (closed_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    for (auto &output : outputs_) {
      if (output) {
        output->Close();
      }
    }
  }

  [[nodiscard]] std::size_t OutputCount() const noexcept {
    return outputs_.size();
  }

  [[nodiscard]] RoutingPolicy Policy() const noexcept { return policy_; }

private:
  [[nodiscard]] std::size_t SelectTarget(std::string_view key) noexcept {
    if (policy_ == RoutingPolicy::kKeyHash) {
      return static_cast<std::size_t>(StableHash64(key) % outputs_.size());
    }

    const std::size_t idx = rr_cursor_;
    rr_cursor_ = (rr_cursor_ + 1) % outputs_.size();
    return idx;
  }

  std::vector<std::unique_ptr<PipeSender<T, C>>> outputs_;
  RoutingPolicy policy_;
  std::size_t rr_cursor_ = 0;
  std::atomic_bool closed_{false};
};

} // namespace datapipe::topology
