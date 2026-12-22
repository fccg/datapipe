#pragma once

#include "datapipe/envelope.hpp"

#include <algorithm>
#include <functional>
#include <utility>
namespace datapipe {

template <typename T> class Delivery {
public:
  using AckCallback = std::function<void(bool ack, bool requeue)>;

  Delivery(Envelope<T> env, AckCallback ack_fn) noexcept
      : env_(std::move(env)), ack_fn_(std::move(ack_fn)) {}

  Delivery(Delivery &&other) noexcept
      : env_(std::move(other.env_)), ack_fn_(std::move(other.ack_fn_)),
        settled_(std::exchange(other.settled_, true)) {}

  Delivery &operator=(Delivery &&other) noexcept {
    if (this != &other) {
      SettleOnDrop();
      env_ = std::move(other.env_);
      ack_fn_ = std::move(other.ack_fn_);
      settled_ = std::exchange(other.settled_, true);
    }
    return *this;
  }

  Delivery(const Delivery &) = delete;
  Delivery &operator=(const Delivery &) = delete;

  ~Delivery() noexcept { SettleOnDrop(); }

  [[nodiscard]] const Envelope<T> &message() const noexcept { return env_; };

  [[nodiscard]] Envelope<T> take_message() && noexcept {
    return std::move(env_);
  }

  [[nodiscard]] bool settled() const noexcept { return settled_; }

  void Ack() {
    if (!settled_) {
      settled_ = true;
      if (ack_fn_) {
        ack_fn_(true, false);
      }
    }
  }

  void Nack(bool requeue = true) {
    if (!settled_) {
      settled_ = true;
      if (ack_fn_) {
        ack_fn_(false, requeue);
      }
    }
  }

private:
  void SettleOnDrop() noexcept {
    if (!settled_) {
      settled_ = true;
      if (ack_fn_) {
        try {
          ack_fn_(false, true);
        } catch (...) {
        }
      }
    }
  }

  Envelope<T> env_;
  AckCallback ack_fn_;
  bool settled_ = false;
};
} // namespace datapipe