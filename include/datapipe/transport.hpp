#pragma once

#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <vector>
namespace datapipe {

class ITransportSender {
public:
  virtual ~ITransportSender() = default;
  virtual void Open() = 0;
  virtual SendResult Send(RawEnvelope env,
                          std::chrono::milliseconds timeout) = 0;
  virtual void Flush(std::chrono::milliseconds timeout) = 0;
  virtual void Close() noexcept = 0;
};

class ITransportReceiver {
public:
  virtual ~ITransportReceiver() = default;
  virtual void Open() = 0;
  virtual std::size_t PollBatch(std::size_t max_count,
                                std::chrono::milliseconds timeout,
                                std::vector<RawEnvelope> &out) = 0;
  virtual void Ack(std::uint64_t ack_token) = 0;
  virtual void Nack(std::uint64_t ack_token, bool requeue) = 0;
  virtual void Close() noexcept = 0;
};

} // namespace datapipe