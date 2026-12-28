#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>
namespace datapipe {

enum class ErrorCode : std::uint8_t {
  kInvalidConfig,
  kClosed,
  kCodecError,
  kTransportIoError,
  kCorruptedFrame,
  kTimeout,
  kInternalError,
  kIoError,
};

class DataPipeException : public std::runtime_error {
public:
  DataPipeException(ErrorCode code, std::string msg)
      : std::runtime_error(std::move(msg)), code_(code) {}

  [[nodiscard]] ErrorCode code() const noexcept { return code_; };

private:
  ErrorCode code_;
};

enum class SendResult : std::uint8_t {
  kOk,
  kDroppedNewest,
  kDroppedOldest,
  kTimeout,
};

} // namespace datapipe