#pragma once

#include "config.hpp"
#include "envelope.hpp"
#include "error.hpp"
#include "spsc_ring_buffer.hpp"
#include "transport.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <iterator>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
namespace datapipe {

template <typename Item> class InMemChannel {
public:
  explicit InMemChannel(std::size_t capacity) : ring_(capacity) {}

  SendResult Push(Item item, OverflowPolicy policy,
                  std::chrono::milliseconds timeout) {
    if (closed_.load(std::memory_order_acquire)) {
      throw DataPipeException(ErrorCode::kClosed, "InMemChannel is closed");
    }

    if (ring_.TryPush(std::move(item))) {
      NotifyConsumer();
      return SendResult::kOk;
    }

    if (policy == OverflowPolicy::kDropNewest) {
      return SendResult::kDroppedNewest;
    }

    const auto deadline = ComputeDeadline(timeout);
    std::unique_lock<std::mutex> lock(mu_);
    while (true) {
      if (closed_.load(std::memory_order_acquire)) {
        throw DataPipeException(ErrorCode::kClosed, "InMemChannel is closed");
      }
      if (ring_.TryPush(std::move(item))) {
        lock.unlock();
        NotifyConsumer();
        return SendResult::kOk;
      }
      if (cv_not_full_.wait_until(lock, deadline) == std::cv_status::timeout) {
        if (ring_.TryPush(std::move(item))) {
          lock.unlock();
          NotifyConsumer();
          return SendResult::kOk;
        }
        return SendResult::kTimeout;
      }
    }
  }

  std::size_t PopBatch(std::size_t max_count, std::chrono::milliseconds timeout,
                       std::vector<Item> &out) {
    std::size_t count = DrainAvailable(max_count, out);
    if (count > 0 || timeout.count() <= 0) {
      if (count > 0)
        NotifyProducer();
      return count;
    }

    const auto deadline = ComputeDeadline(timeout);
    std::unique_lock<std::mutex> lock(mu_);
    while (true) {
      count = DrainAvailable(max_count, out);
      if (count > 0) {
        lock.unlock();
        NotifyProducer();
        return count;
      }
      if (closed_.load(std::memory_order_acquire)) {
        return 0;
      }
      if (cv_not_empty_.wait_until(lock, deadline) == std::cv_status::timeout) {
        count = DrainAvailable(max_count, out);
        if (count > 0) {
          lock.unlock();
          NotifyProducer();
        }
        return count;
      }
    }
  }

  void Requeue(Item item) {
    {
      std::lock_guard<std::mutex> lock(requeue_mu_);
      requeue_buf_.push_front(std::move(item));
    }
    NotifyConsumer();
  }

  void Close() noexcept {
    {
      std::lock_guard<std::mutex> lock(mu_);
      closed_.store(true, std::memory_order_release);
    }
    cv_not_empty_.notify_all();
    cv_not_full_.notify_all();
  }

  [[nodiscard]] bool IsClosed() const noexcept {
    return closed_.load(std::memory_order_acquire);
  }

private:
  static std::chrono::steady_clock::time_point
  ComputeDeadline(std::chrono::milliseconds timeout) {
    if (timeout == std::chrono::milliseconds::max()) {
      return std::chrono::steady_clock::now() + std::chrono::hours(24 * 365);
    }
    return std::chrono::steady_clock::now() + timeout;
  }

  std::size_t DrainAvailable(std::size_t max_count, std::vector<Item> &out) {
    std::size_t count = 0;
    {
      std::lock_guard<std::mutex> lock(requeue_mu_);
      while (count < max_count && !requeue_buf_.empty()) {
        out.push_back(std::move(requeue_buf_.front()));
        requeue_buf_.pop_front();
        ++count;
      }
    }

    while (count < max_count) {
      Item item{};
      if (!ring_.TryPop(item))
        break;
      out.push_back(std::move(item));
      ++count;
    }
    return count;
  }

  void NotifyConsumer() noexcept {
    {
      std::lock_guard<std::mutex> lock(mu_);
    }
    cv_not_empty_.notify_one();
  }

  void NotifyProducer() noexcept {
    {
      std::lock_guard<std::mutex> lock(mu_);
    }
    cv_not_full_.notify_one();
  }

  SpscRingBuffer<Item> ring_;
  std::mutex requeue_mu_;
  std::deque<Item> requeue_buf_;

  std::mutex mu_;
  std::condition_variable cv_not_empty_;
  std::condition_variable cv_not_full_;
  std::atomic_bool closed_{false};
};

template <typename Item> class InMemChannelRegistry {
public:
  static std::shared_ptr<InMemChannel<Item>>
  GetOrCreate(const std::string &channel_id, std::size_t capacity) {
    if (channel_id.empty()) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "InMemConfig::channel_id must not be empty");
    }

    std::lock_guard<std::mutex> lock(Mutex());
    auto &table = Table();
    auto it = table.find(channel_id);
    if (it != table.end()) {
      if (auto existing = it->second.lock()) {
        return existing;
      }
    }

    auto ch = std::make_shared<InMemChannel<Item>>(capacity);
    table[channel_id] = ch;
    return ch;
  }

private:
  static std::mutex &Mutex() {
    static std::mutex mu;
    return mu;
  }

  static std::unordered_map<std::string, std::weak_ptr<InMemChannel<Item>>> &
  Table() {
    static std::unordered_map<std::string, std::weak_ptr<InMemChannel<Item>>>
        tbl;
    return tbl;
  }
};

class InMemBytesTransportSender final : public ITransportSender {
public:
  InMemBytesTransportSender(std::string channel_id, std::size_t capacity,
                            OverflowPolicy policy)
      : channel_id_(std::move(channel_id)), capacity_(capacity),
        policy_(policy) {}
  void Open() override {
    channel_ =
        InMemChannelRegistry<RawEnvelope>::GetOrCreate(channel_id_, capacity_);
  }

  SendResult Send(RawEnvelope env, std::chrono::milliseconds timeout) override {
    return channel_->Push(std::move(env), policy_, timeout);
  }

  void Flush(std::chrono::milliseconds /*timeout*/) override {}

  void Close() noexcept override {
    if (channel_)
      channel_->Close();
  }

private:
  std::string channel_id_;
  std::size_t capacity_;
  OverflowPolicy policy_;
  std::shared_ptr<InMemChannel<RawEnvelope>> channel_;
};

class InMemBytesTransportReceiver final : public ITransportReceiver {
public:
  InMemBytesTransportReceiver(std::string channel_id, std::size_t capacity)
      : channel_id_(channel_id), capacity_(capacity) {}

  void Open() override {
    channel_ =
        InMemChannelRegistry<RawEnvelope>::GetOrCreate(channel_id_, capacity_);
  }

  std::size_t PollBatch(std::size_t max_count,
                        std::chrono::milliseconds timeout,
                        std::vector<RawEnvelope> &out) override {
    std::vector<RawEnvelope> raw;
    raw.reserve(max_count);
    const std::size_t n = channel_->PopBatch(max_count, timeout, raw);
    if (n == 0)
      return 0;

    std::lock_guard<std::mutex> lock(inflight_mu_);
    for (auto &env : raw) {
      const std::uint64_t token = next_token_++;
      env.ack_token = token;
      inflight_[token] = env;
      out.push_back(std::move(env));
    }
    return n;
  }

  void Ack(std::uint64_t ack_token) override {
    std::lock_guard<std::mutex> lock(inflight_mu_);
    inflight_.erase(ack_token);
  }

  void Nack(std::uint64_t ack_token, bool requeue) override {
    RawEnvelope env;
    bool found = false;
    {
      std::lock_guard<std::mutex> lock(inflight_mu_);
      auto it = inflight_.find(ack_token);
      if (it != inflight_.end()) {
        env = std::move(it->second);
        inflight_.erase(it);
        found = true;
      }
    }
    if (found && requeue && channel_ && !channel_->IsClosed()) {
      channel_->Requeue(std::move(env));
    }
  }

  void Close() noexcept override {
    if (channel_)
      channel_->Close();
  }

private:
  std::string channel_id_;
  std::size_t capacity_;
  std::shared_ptr<InMemChannel<RawEnvelope>> channel_;

  std::mutex inflight_mu_;
  std::uint64_t next_token_ = 1;
  std::unordered_map<std::uint64_t, RawEnvelope> inflight_;
};

} // namespace datapipe