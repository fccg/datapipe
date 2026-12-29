#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>
namespace datapipe::detail {

class Deadline {
public:
  using Clock = std::chrono::steady_clock;

  static Deadline FromTimeout(std::chrono::milliseconds timeout) noexcept {
    if (timeout == std::chrono::milliseconds::max()) {
      return Deadline(true, Clock::time_point::max());
    }
    return Deadline(false, Clock::now() + timeout);
  }

  [[nodiscard]] bool IsInfinite() const noexcept { return infinite_; }

  [[nodiscard]] bool IsExpired() const noexcept {
    return !infinite_ && Clock::now() >= time_point_;
  }

  [[nodiscard]] std::chrono::milliseconds Remaining() const noexcept {
    if (infinite_) {
      return std::chrono::milliseconds::max();
    }
    const auto now = Clock::now();
    if (now >= time_point_) {
      return std::chrono::milliseconds(0);
    }
    return std::chrono::duration_cast<std::chrono::milliseconds>(time_point_ -
                                                                 now);
  }

  [[nodiscard]] bool WaitTimeout(std::condition_variable &cv,
                                 std::unique_lock<std::mutex> &lock) const {
    if (infinite_) {
      cv.wait(lock);
      return false;
    }
    return cv.wait_until(lock, time_point_) == std::cv_status::timeout;
  }

private:
  Deadline(bool infinite, Clock::time_point tp) noexcept
      : infinite_(infinite), time_point_(tp) {}

  bool infinite_ = false;
  Clock::time_point time_point_{};
};

} // namespace datapipe::detail