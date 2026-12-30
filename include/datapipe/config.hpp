#pragma once

#include <chrono>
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

enum class SocketProtocol : std::uint8_t {
  kTcp,
  kUdp,
  kUds,
};

struct NativeSocketConfig {
  SocketProtocol protocol = SocketProtocol::kTcp;
  std::string endpoint;
  bool require_app_ack = false;
  std::size_t recv_buffer_bytes = 64 * 1024;
  std::chrono::milliseconds connect_timeout{3000};
};

struct KafkaConfig {
  std::string brokers = "127.0.0.1:9092";
  std::string topic;
  std::string group_id;
  bool enable_idempotence = true;
  std::chrono::milliseconds produce_timeout{5000};
  bool enable_file_dlq = false;
  std::string dlq_dir;
  std::size_t dlq_max_segment_bytes = 64 * 1024 * 1024;
};

using TransportConfig =
    std::variant<InMemConfig, FileWalConfig, NativeSocketConfig, KafkaConfig>;

struct SenderConfig {
  CommonPipeConfig common{};
  TransportConfig transport;
};

struct ReceiverConfig {
  CommonPipeConfig common{};
  TransportConfig transport;
};

} // namespace datapipe