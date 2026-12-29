#pragma once

namespace datapipe::detail {

template <class... Ts> struct Overloaded : Ts... {
  using Ts::operator()...;
};

} // namespace datapipe::detail