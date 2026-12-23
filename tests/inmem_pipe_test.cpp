#include "datapipe/pipe_receiver.hpp"
#include "datapipe/pipe_sender.hpp"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <iostream>
#include <memory>
#include <ratio>
#include <stdatomic.h>
#include <system_error>
#include <thread>
#include <vector>

namespace {

struct MoveOnlyFrame {
  int seq = 0;
  std::unique_ptr<int> tensor;
};

struct FeatureEvent {
  std::uint64_t track_id = 0;
  float score = 0.0f;
};

void TestDirectZeroCopyMode() {
  datapipe::SenderConfig scfg{
      .common = {.pipe_name = "direct", .queue_capacity = 16},
      .transport = datapipe::InMemConfig{.channel_id = "ch_direct",
                                         .bypass_codec = true},
  };

  datapipe::ReceiverConfig rcfg{
      .common = {.pipe_name = "direct", .queue_capacity = 16},
      .transport = datapipe::InMemConfig{.channel_id = "ch_direct",
                                         .bypass_codec = true},
  };

  auto sender = datapipe::PipeSender<MoveOnlyFrame>::Create(scfg);
  auto recevier = datapipe::PipeReceiver<MoveOnlyFrame>::Create(rcfg);

  for (int i = 1; i <= 5; ++i) {
    datapipe::Envelope<MoveOnlyFrame> env{
        .key = "cam-1",
        .timestamp_us = i * 100,
        .payload = {.seq = i, .tensor = std::make_unique<int>(i * 100)},
    };
    assert(sender->Send(std::move(env)) == datapipe::SendResult::kOk);
  }

  std::vector<datapipe::Delivery<MoveOnlyFrame>> batch;
  const std::size_t n =
      recevier->PollBatch(10, std::chrono::milliseconds(50), batch);
  assert(n == 5);
  for (int i = 0; i < 5; ++i) {
    assert(batch[i].message().payload.seq == i + 1);
    assert(*batch[i].message().payload.tensor == (i + 1) * 100);
    batch[i].Ack();
  }
  assert(sender->Metrics().sent_total == 5);
  assert(recevier->Metrics().acked_total == 5);
}

void TestBytesCodecModeAndNackRequeue() {
  using Codec = datapipe::TrivialCodec<FeatureEvent>;
  datapipe::SenderConfig scfg{
      .common = {.pipe_name = "bytes", .queue_capacity = 8},
      .transport = datapipe::InMemConfig{.channel_id = "ch_bytes",
                                         .bypass_codec = false},
  };

  datapipe::ReceiverConfig rcfg{
      .common = {.pipe_name = "bytes", .queue_capacity = 8},
      .transport = datapipe::InMemConfig{.channel_id = "ch_bytes",
                                         .bypass_codec = false},
  };

  auto sender = datapipe::PipeSender<FeatureEvent, Codec>::Create(scfg);
  auto receiver = datapipe::PipeReceiver<FeatureEvent, Codec>::Create(rcfg);

  datapipe::Envelope<FeatureEvent> env{
      .key = "track-9",
      .timestamp_us = 1234,
      .payload = {.track_id = 9, .score = 0.95f},
  };
  assert(sender->Send(std::move(env)) == datapipe::SendResult::kOk);
  {
    std::vector<datapipe::Delivery<FeatureEvent>> batch;
    assert(receiver->PollBatch(4, std::chrono::milliseconds(50), batch) == 1);
    assert(batch[0].message().payload.track_id == 9);
  }
  assert(receiver->Metrics().nacked_total == 1);

  {
    std::vector<datapipe::Delivery<FeatureEvent>> batch;
    assert(receiver->PollBatch(4, std::chrono::milliseconds(50), batch) == 1);
    assert(batch[0].message().payload.track_id == 9);
    batch[0].Ack();
  }
  assert(receiver->Metrics().acked_total == 1);
}

void TestBackPressurePolicies() {
  {
    datapipe::SenderConfig scfg{
        .common = {.queue_capacity = 2,
                   .overflow_policy = datapipe::OverflowPolicy::kDropNewest},
        .transport = datapipe::InMemConfig{.channel_id = "ch_drop",
                                           .bypass_codec = true},
    };
    auto sender = datapipe::PipeSender<int>::Create(scfg);
    assert(sender->Send({.payload = 1}) == datapipe::SendResult::kOk);
    assert(sender->Send({.payload = 2}) == datapipe::SendResult::kOk);
    assert(sender->Send({.payload = 3}) ==
           datapipe::SendResult::kDroppedNewest);
    assert(sender->Metrics().dropped_total == 1);
  }

  {
    datapipe::SenderConfig scfg{
        .common = {.queue_capacity = 2,
                   .overflow_policy = datapipe::OverflowPolicy::kBlock},
        .transport = datapipe::InMemConfig{.channel_id = "ch_block",
                                           .bypass_codec = true},
    };
    auto sender = datapipe::PipeSender<int>::Create(scfg);
    assert(sender->Send({.payload = 1}) == datapipe::SendResult::kOk);
    assert(sender->Send({.payload = 2}) == datapipe::SendResult::kOk);
    assert(sender->Send({.payload = 3}, std::chrono::milliseconds(15)) ==
           datapipe::SendResult::kTimeout);
    assert(sender->Metrics().timeout_total == 1);
  }
}

void TestStartConsumeAndGracefulClose() {
  datapipe::SenderConfig scfg{
      .common = {.queue_capacity = 64},
      .transport =
          datapipe::InMemConfig{.channel_id = "ch_async", .bypass_codec = true},
  };
  datapipe::ReceiverConfig rcfg{
      .common = {.queue_capacity = 64},
      .transport =
          datapipe::InMemConfig{.channel_id = "ch_async", .bypass_codec = true},
  };

  auto sender = datapipe::PipeSender<int>::Create(scfg);
  auto receiver = datapipe::PipeReceiver<int>::Create(rcfg);

  std::atomic<int> sum{0};
  std::atomic<int> received{0};
  receiver->StartConsume([&](datapipe::Delivery<int> d) {
    sum.fetch_add(d.message().payload, std::memory_order_relaxed);
    d.Ack();
    received.fetch_add(1, std::memory_order_release);
  });

  constexpr int kN = 100;
  for (int i = 1; i <= kN; ++i) {
    assert(sender->Send({.payload = i}) == datapipe::SendResult::kOk);
  }

  while (received.load(std::memory_order_acquire) < kN) {
    std::this_thread::yield();
  }

  assert(sum.load() == kN * (kN + 1) / 2);

  receiver->Close();
  sender->Close();

  bool caught_closed = false;

  try {
    static_cast<void>(sender->Send({.payload = 999}));
  } catch (const datapipe::DataPipeException &ex) {
    caught_closed = (ex.code() == datapipe::ErrorCode::kClosed);
  }
  assert(caught_closed);
}

} // namespace

int main() {
  TestDirectZeroCopyMode();
  TestBytesCodecModeAndNackRequeue();
  TestBackPressurePolicies();
  TestStartConsumeAndGracefulClose();
  std::cout << "[PASS] All In-Memory Pipe tests passed.\n";
  return 0;
}