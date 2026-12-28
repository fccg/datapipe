#pragma once

#include "datapipe/envelope.hpp"
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <mdspan>
#include <memory>
#include <span>
#include <string>
#include <utility>

namespace datapipe {

inline constexpr std::uint32_t kFrameMagic = 0x44504631U;
inline constexpr std::size_t kFrameHeaderSize = 12;
inline constexpr std::size_t kMaxFrameBodyBytes = 64 * 1024 * 1024;

enum class FrameDecodeStatus : std::uint8_t {
  kOk,
  kIncomplete,
  kCorrupt,
};

namespace detail {

constexpr std::array<std::uint32_t, 256> MakeCrc32Table() noexcept {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t i = 0; i < 256; ++i) {
    std::uint32_t c = i;
    for (int bit = 0; bit < 8; ++bit) {
      c = (c & 1U) ? (0xEDB88320U ^ (c >> 1)) : (c >> 1);
    }
    table[i] = c;
  }

  return table;
}

inline constexpr auto kCrc32Table = MakeCrc32Table();

inline void AppendU32LE(ByteBuffer &out, std::uint32_t v) {
  for (int i = 0; i < 4; ++i) {
    out.push_back(static_cast<std::byte>((v >> (i * 8)) & 0xFFU));
  }
}

inline void AppendU64LE(ByteBuffer &out, std::uint64_t v) {
  for (int i = 0; i < 8; ++i) {
    out.push_back(static_cast<std::byte>((v >> (i * 8)) & 0xFFU));
  }
}

inline void AppendBytes(ByteBuffer &out, const void *data, std::size_t len) {
  if (len == 0)
    return;
  const auto *p = static_cast<const std::byte *>(data);
  out.insert(out.end(), p, p + len);
}

inline bool ReadU32LE(std::span<const std::byte> src, std::size_t &pos,
                      std::uint32_t &out) noexcept {
  if (pos + 4 > src.size())
    return false;

  std::uint32_t v = 0;
  for (int i = 0; i < 4; ++i) {
    v |= static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(src[pos + i]))
         << (i * 8);
  }
  pos += 4;
  out = v;
  return true;
}

inline bool ReadU64LE(std::span<const std::byte> src, std::size_t &pos,
                      std::uint64_t &out) noexcept {
  if (pos + 8 > src.size())
    return false;
  std::uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v |= static_cast<std::uint64_t>(std::to_integer<std::uint8_t>(src[pos + i]))
         << (i * 8);
  }
  pos += 8;
  out = v;
  return true;
}

inline bool ReadString(std::span<const std::byte> src, std::size_t &pos,
                       std::string &out) {
  std::uint32_t len = 0;
  if (!ReadU32LE(src, pos, len) || pos + len > src.size())
    return false;

  out.resize(len);
  if (len > 0) {
    std::memcpy(out.data(), src.data() + pos, len);
    pos += len;
  }
  return true;
}

} // namespace detail

[[nodiscard]] inline std::uint32_t
Crc32(std::span<const std::byte> data) noexcept {
  std::uint32_t crc = 0xFFFFFFFFU;
  for (const std::byte b : data) {
    const auto idx =
        static_cast<std::uint8_t>(crc ^ std::to_integer<std::uint8_t>(b)) &
        0xFFU;
    crc = detail::kCrc32Table[idx] ^ (crc >> 8);
  }
  return crc ^ 0xFFFFFFFFU;
}

inline void EncodeFrame(const RawEnvelope &env, ByteBuffer &out) {
  ByteBuffer body;
  const std::size_t payload_size = env.payload ? env.payload->size() : 0;
  body.reserve(24 + env.key.size() + payload_size);

  detail::AppendU64LE(body, env.timestamp_us);
  detail::AppendU32LE(body, static_cast<std::uint32_t>(env.key.size()));
  detail::AppendBytes(body, env.key.data(), env.key.size());

  detail::AppendU32LE(body, static_cast<std::uint32_t>(env.headers.size()));
  for (const auto &[k, v] : env.headers) {
    detail::AppendU32LE(body, static_cast<std::uint32_t>(k.size()));
    detail::AppendBytes(body, k.data(), k.size());
    detail::AppendU32LE(body, static_cast<std::uint32_t>(v.size()));
    detail::AppendBytes(body, v.data(), v.size());
  }

  detail::AppendU32LE(body, static_cast<std::uint32_t>(payload_size));
  if (payload_size > 0) {
    detail::AppendBytes(body, env.payload->data(), payload_size);
  }

  const std::uint32_t crc = Crc32(body);
  out.reserve(out.size() + kFrameHeaderSize + body.size());
  detail::AppendU32LE(out, kFrameMagic);
  detail::AppendU32LE(out, static_cast<std::uint32_t>(body.size()));
  detail::AppendU32LE(out, crc);
  detail::AppendBytes(out, body.data(), body.size());
}

[[nodiscard]] inline FrameDecodeStatus
DecodeFrame(std::span<const std::byte> buf, RawEnvelope &out,
            std::size_t &consumed_bytes) {
  consumed_bytes = 0;
  if (buf.size() < kFrameHeaderSize) {
    return FrameDecodeStatus::kIncomplete;
  }

  std::size_t pos = 0;
  std::uint32_t magic = 0;
  std::uint32_t body_len = 0;
  std::uint32_t expected_crc = 0;
  detail::ReadU32LE(buf, pos, magic);
  detail::ReadU32LE(buf, pos, body_len);
  detail::ReadU32LE(buf, pos, expected_crc);

  if (magic != kFrameMagic || body_len > kMaxFrameBodyBytes) {
    return FrameDecodeStatus::kCorrupt;
  }

  if (buf.size() < kFrameHeaderSize + body_len) {
    return FrameDecodeStatus::kIncomplete;
  }

  const auto body = buf.subspan(kFrameHeaderSize, body_len);
  if (Crc32(body) != expected_crc) {
    return FrameDecodeStatus::kCorrupt;
  }

  std::size_t bpos = 0;
  RawEnvelope parsed;
  std::uint64_t ts = 0;
  if (!detail::ReadU64LE(body, bpos, ts)) {
    return FrameDecodeStatus::kCorrupt;
  }
  parsed.timestamp_us = static_cast<std::int64_t>(ts);
  if (!detail::ReadString(body, bpos, parsed.key)) {
    return FrameDecodeStatus::kCorrupt;
  }

  std::uint32_t header_cout = 0;
  if (!detail::ReadU32LE(body, bpos, header_cout)) {
    return FrameDecodeStatus::kCorrupt;
  }

  parsed.headers.reserve(header_cout);
  for (std::uint32_t i = 0; i < header_cout; ++i) {
    std::string k;
    std::string v;
    if (!detail::ReadString(body, bpos, k) ||
        !detail::ReadString(body, bpos, v)) {
      return FrameDecodeStatus::kCorrupt;
    }
    parsed.headers.emplace_back(std::move(k), std::move(v));
  }

  std::uint32_t payload_len = 0;
  if (!detail::ReadU32LE(body, bpos, payload_len) ||
      bpos + payload_len != body.size()) {
    return FrameDecodeStatus::kCorrupt;
  }
  auto payload = std::make_shared<ByteBuffer>(payload_len);
  if (payload_len > 0) {
    std::memcpy(payload->data(), body.data() + bpos, payload_len);
  }
  parsed.payload = std::move(payload);

  out = std::move(parsed);
  consumed_bytes = kFrameHeaderSize + body_len;
  return FrameDecodeStatus::kOk;
}

} // namespace datapipe
