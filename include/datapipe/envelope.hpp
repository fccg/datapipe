#pragma once

#include "datapipe/error.hpp"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>
namespace datapipe {
using ByteBuffer = std::vector<std::byte>;
using HeaderList = std::vector<std::pair<std::string, std::string>>;

template <typename T> struct Envelope {
  std::string key{};
  std::int64_t timestamp_us = 0;
  HeaderList headers{};
  T payload{};
};

struct RawEnvelope {
  std::string key;
  std::int64_t timestamp_us = 0;
  HeaderList headers;
  std::shared_ptr<const ByteBuffer> payload;
  std::uint64_t ack_token = 0;
};

template <typename C, typename T>
concept Codec = requires(const T &obj, ByteBuffer &out,
                         std::span<const std::byte> in, T &parsed) {
  { C::Encode(obj, out) } -> std::same_as<void>;
  { C::Decode(in, parsed) } -> std::same_as<void>;
};

template <typename T>
  requires std::is_trivially_copyable_v<T>
struct TrivialCodec {
  static void Encode(const T &obj, ByteBuffer &out) {
    out.resize(sizeof(T));
    std::memcpy(out.data(), &obj, sizeof(T));
  }

  static void Decode(std::span<const std::byte> in, T &parsed) {
    if (in.size() != sizeof(T)) {
      throw DataPipeException(ErrorCode::kCodecError,
                              "TrivialCodec::Decode size mismatch: expected " +
                                  std::to_string(sizeof(T)) + ", got " +
                                  std::to_string(in.size()));
    }
    std::memcpy(&parsed, in.data(), sizeof(T));
  }
};
} // namespace datapipe
