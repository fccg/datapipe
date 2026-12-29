#pragma once

#include "datapipe/config.hpp"
#include "datapipe/delivery.hpp"
#include "datapipe/detail/overloaded.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include "datapipe/file_wal_transport.hpp"
#include "datapipe/inmem_transport.hpp"
#include "datapipe/metrics.hpp"
#include "datapipe/transport.hpp"
#include "datapipe/socket_transport.hpp"
#include "socket_transport.hpp"
#include <atomic>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <thread>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>
namespace datapipe {

template <typename T, typename C = void> class PipeReceiver {
public:
  using MessageHandler = std::function<void(Delivery<T>)>;

  static std::unique_ptr<PipeReceiver> Create(const ReceiverConfig &cfg) {
    auto recv = std::unique_ptr<PipeReceiver>(new PipeReceiver(cfg));
    recv->Open();
    return recv;
  }

  ~PipeReceiver() noexcept { Close(); }

  PipeReceiver(const PipeReceiver &) = delete;
  PipeReceiver &operator=(const PipeReceiver &) = delete;

  std::size_t PollBatch(std::size_t max_count,
                        std::chrono::milliseconds timeout,
                        std::vector<Delivery<T>> &out) {
    if (closed_.load(std::memory_order_acquire) || max_count == 0) {
      return 0;
    }

    if (direct_channel_) {
      std::vector<Envelope<T>> envs;
      envs.reserve(max_count);
      const std::size_t n = direct_channel_->PopBatch(max_count, timeout, envs);
      if (n == 0)
        return 0;

      metrics_.IncReceived(n);
      for (auto &env : envs) {
        out.emplace_back(std::move(env), [this](bool ack, bool /*requeue*/) {
          if (ack) {
            metrics_.IncAcked();
          } else {
            metrics_.IncNacked();
          }
        });
      }
      return n;
    }

    if constexpr (std::is_void_v<C>) {
      throw DataPipeException(
          ErrorCode::kInvalidConfig,
          "Codec must be provided when bypass_codec is false");
    } else {
      static_assert(Codec<C, T>, "C must satisfy datapipe::Codec<C, T>");
      std::vector<RawEnvelope> raw;
      raw.reserve(max_count);
      const std::size_t n = transport_->PollBatch(max_count, timeout, raw);
      if (n == 0)
        return 0;

      metrics_.IncReceived(n);
      for (auto &r : raw) {
        Envelope<T> env{
            .key = std::move(r.key),
            .timestamp_us = r.timestamp_us,
            .headers = std::move(r.headers),
        };

        C::Decode(*r.payload, env.payload);
        const std::uint64_t token = r.ack_token;
        out.emplace_back(std::move(env), [this, token](bool ack, bool requeue) {
          if (ack) {
            metrics_.IncAcked();
            transport_->Ack(token);
          } else {
            metrics_.IncNacked();
            transport_->Nack(token, requeue);
          }
        });
      }
      return n;
    }
  }

  void StartConsume(
      MessageHandler handler, std::size_t batch_size = 32,
      std::chrono::milliseconds poll_timeout = std::chrono::milliseconds(20)) {
    if (worker_.joinable()) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "StartConsume already running");
    }

    worker_ = std::jthread([this, cb = std::move(handler), batch_size,
                            poll_timeout](std::stop_token st) {
      std::vector<Delivery<T>> batch;
      batch.reserve(batch_size);
      while (!st.stop_requested() && !closed_.load(std::memory_order_acquire)) {
        batch.clear();
        const std::size_t n = PollBatch(batch_size, poll_timeout, batch);
        for (std::size_t i = 0; i < n; i++) {
          cb(std::move(batch[i]));
        }
      }
    });
  }

  void Close() noexcept {
    if (closed_.exchange(true, std::memory_order_acq_rel))
      return;
    if (worker_.joinable()) {
      worker_.request_stop();
    }
    if (direct_channel_)
      direct_channel_->Close();
    if (transport_)
      transport_->Close();
    if (worker_.joinable()) {
      worker_.join();
    }
  }

  [[nodiscard]] PipeMetricsSnapshot Metrics() const noexcept {
    return metrics_.Snapshot();
  }

private:
  explicit PipeReceiver(ReceiverConfig cfg) : cfg_(std::move(cfg)) {}

  void Open() {
    std::visit(detail::Overloaded{
                   [this](const InMemConfig &inmem) {
                     if (inmem.bypass_codec) {
                       direct_channel_ =
                           InMemChannelRegistry<Envelope<T>>::GetOrCreate(
                               inmem.channel_id, cfg_.common.queue_capacity);
                     } else {
                       transport_ =
                           std::make_unique<InMemBytesTransportReceiver>(
                               inmem.channel_id, cfg_.common.queue_capacity);
                       transport_->Open();
                     }
                   },
                   [this](const FileWalConfig &wal) {
                     transport_ =
                         std::make_unique<FileWalTransportReceiver>(wal);
                     transport_->Open();
                   },
                   [this](const NativeSocketConfig& sock){
                    transport_ = std::make_unique<NativeSocketTransportReceiver>(sock);
                    transport_->Open();
                   },
               },
               cfg_.transport);
  }

  ReceiverConfig cfg_;
  std::shared_ptr<InMemChannel<Envelope<T>>> direct_channel_;
  std::unique_ptr<ITransportReceiver> transport_;
  PipeMetrics metrics_;
  std::atomic_bool closed_{false};
  std::jthread worker_;
};

} // namespace datapipe