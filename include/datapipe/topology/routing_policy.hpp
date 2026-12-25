#pragma once

#include <cstdint>
#include <string_view>
namespace datapipe::topology {

enum class RoutingPolicy : std::uint8_t {
  kRoundRobin,
  kKeyHash,
};

[[nodiscard]] constexpr std::uint64_t
StableHash64(std::string_view key) noexcept {
  constexpr std::uint64_t kOffsetBasis = 14695981039346656037ULL;
  constexpr std::uint64_t kPrime = 1099511628211ULL;

  std::uint64_t hash = kOffsetBasis;
  for (const unsigned char ch : key) {
    hash ^= static_cast<std::uint64_t>(ch);
    hash *= kPrime;
  }
  return hash;
}

} // namespace datapipe::topology