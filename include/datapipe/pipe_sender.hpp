#pragma once

#include "datapipe/config.hpp"
#include "datapipe/detail/overloaded.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include "datapipe/file_wal_transport.hpp"
#include "datapipe/inmem_transport.hpp"
#include "datapipe/metrics.hpp"
#include "datapipe/transport.hpp"
#include "socket_transport.hpp"
#include <atomic>
#include <chrono>
#include <iterator>
#include <memory>
#include <ratio>
#include <type_traits>
#include <utility>
#include <variant>
namespace datapipe {

template <typename T, typename C = void> class PipeSender {
public:
  static std::unique_ptr<PipeSender> Create(const SenderConfig &cfg) {
    auto sender = std::unique_ptr<PipeSender>(new PipeSender(cfg));
    sender->Open();
    return sender;
  }

  ~PipeSender() noexcept { Close(); }

  PipeSender(const PipeSender &) = delete;
  PipeSender &operator=(const PipeSender &) = delete;

  [[nodiscard]] SendResult
  Send(Envelope<T> msg,
       std::chrono::milliseconds timeout = std::chrono::milliseconds::max()) {
    if (closed_.load(std::memory_order_acquire)) {
      throw DataPipeException(ErrorCode::kClosed, "PipeSender is closed");
    }

    SendResult res = SendResult::kOk;
    if (direct_channel_) {
      res = direct_channel_->Push(std::move(msg), cfg_.common.overflow_policy,
                                  timeout);
    } else {
      if constexpr (std::is_void_v<C>) {
        throw DataPipeException(
            ErrorCode::kInvalidConfig,
            "Codec must be provided when bypass_codec is false");
      } else {
        static_assert(Codec<C, T>, "C must satisfy datapipe::Codec<C, T>");
        auto buf = std::make_shared<ByteBuffer>();
        C::Encode(msg.payload, *buf);
        RawEnvelope raw{
            .key = std::move(msg.key),
            .timestamp_us = msg.timestamp_us,
            .headers = std::move(msg.headers),
            .payload = std::move(buf),
        };
        res = transport_->Send(std::move(raw), timeout);
      }
    }

    if (res == SendResult::kOk) {
      metrics_.IncSent();
    } else if (res == SendResult::kDroppedNewest) {
      metrics_.IncDropped();
    } else if (res == SendResult::kTimeout) {
      metrics_.IncTimeout();
    }
    return res;
  }

  void Flush(std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    if (transport_)
      transport_->Flush(timeout);
  }

  void Close() noexcept {
    if (closed_.exchange(true, std::memory_order_acq_rel))
      return;
    if (direct_channel_)
      direct_channel_->Close();
    if (transport_)
      transport_->Close();
  }

  [[nodiscard]] PipeMetricsSnapshot Metrics() const noexcept {
    return metrics_.Snapshot();
  }

private:
  explicit PipeSender(SenderConfig cfg) : cfg_(std::move(cfg)) {}

  void Open() {
    std::visit(detail::Overloaded{
                   [this](const InMemConfig &inmem) {
                     if (inmem.bypass_codec) {
                       direct_channel_ =
                           InMemChannelRegistry<Envelope<T>>::GetOrCreate(
                               inmem.channel_id, cfg_.common.queue_capacity);
                     } else {
                       transport_ = std::make_unique<InMemBytesTransportSender>(
                           inmem.channel_id, cfg_.common.queue_capacity,
                           cfg_.common.overflow_policy);
                       transport_->Open();
                     }
                   },
                   [this](const FileWalConfig &wal) {
                     transport_ = std::make_unique<FileWalTransportSender>(wal);
                     transport_->Open();
                   },
                   [this](const NativeSocketConfig& sock){
                    transport_ = std::make_unique<NativeSocketTransportSender>(sock);
                    transport_->Open();
                   },
               },
               cfg_.transport);
  }

  SenderConfig cfg_;
  std::shared_ptr<InMemChannel<Envelope<T>>> direct_channel_;
  std::unique_ptr<ITransportSender> transport_;
  PipeMetrics metrics_;
  std::atomic_bool closed_{false};
};

} // namespace datapipe