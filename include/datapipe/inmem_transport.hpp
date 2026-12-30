#pragma once

#include "datapipe/config.hpp"
#include "datapipe/detail/deadline.hpp"
#include "datapipe/error.hpp"
#include "datapipe/spsc_ring_buffer.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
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

    const auto deadline = detail::Deadline::FromTimeout(timeout);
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
      if (deadline.WaitTimeout(cv_not_full_, lock)) {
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

    const auto deadline = detail::Deadline::FromTimeout(timeout);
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
      if (deadline.WaitTimeout(cv_not_empty_, lock)) {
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

} // namespace datapipe