#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <variant>
namespace datapipe {

enum class OverflowPolicy : std::uint8_t {
  kBlock,
  kDropNewest,
};

struct CommonPipeConfig {
  std::string pipe_name = "default";
  std::size_t queue_capacity = 1024;
  OverflowPolicy overflow_policy = OverflowPolicy::kBlock;
};

struct InMemConfig {
  std::string channel_id;
  bool bypass_codec = true;
};

struct FileWalConfig {
  std::string data_dir;
  std::size_t max_segment_bytes = 64 * 1024 * 1024;
  bool fsync_on_flush = false;
};

using TransportConfig = std::variant<InMemConfig, FileWalConfig>;

struct SenderConfig {
  CommonPipeConfig common;
  TransportConfig transport;
};

struct ReceiverConfig {
  CommonPipeConfig common;
  TransportConfig transport;
};

} // namespace datapipe