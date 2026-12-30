#include "datapipe/inmem_transport.hpp"
#include "transport_internal.hpp"
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace datapipe {
namespace {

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
      : channel_id_(std::move(channel_id)), capacity_(capacity) {}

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
} // namespace

namespace detail {

std::unique_ptr<ITransportSender>
CreateInMemBytesSender(const InMemConfig &cfg, const CommonPipeConfig &common) {
  return std::make_unique<InMemBytesTransportSender>(
      cfg.channel_id, common.queue_capacity, common.overflow_policy);
}

std::unique_ptr<ITransportReceiver>
CreateInMemBytesReceiver(const InMemConfig &cfg,
                         const CommonPipeConfig &common) {
  return std::make_unique<InMemBytesTransportReceiver>(cfg.channel_id,
                                                       common.queue_capacity);
}

} // namespace detail
} // namespace datapipe
