#include "datapipe/config.hpp"
#include "datapipe/delivery.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include "datapipe/pipe_receiver.hpp"
#include "datapipe/pipe_sender.hpp"
#include "datapipe/topology/dispatch_sender.hpp"
#include "datapipe/topology/routing_policy.hpp"
#include <atomic>
#include <cassert>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace {

struct MoveOnlyTask {
  int id = 0;
  std::unique_ptr<int> weight;
};

datapipe::SenderConfig MakeInMemSenderCfg(
    const std::string &ch, std::size_t cap,
    datapipe::OverflowPolicy policy = datapipe::OverflowPolicy::kBlock) {
  return datapipe::SenderConfig{
      .common = {.pipe_name = ch,
                 .queue_capacity = cap,
                 .overflow_policy = policy},
      .transport =
          datapipe::InMemConfig{.channel_id = ch, .bypass_codec = true},
  };
}

datapipe::ReceiverConfig MakeInMemReceiverCfg(const std::string &ch,
                                              std::size_t cap) {
  return datapipe::ReceiverConfig{
      .common = {.pipe_name = ch, .queue_capacity = cap},
      .transport =
          datapipe::InMemConfig{.channel_id = ch, .bypass_codec = true},
  };
}

void TestRoundRobinEventSplit() {
  std::vector<std::unique_ptr<datapipe::PipeSender<MoveOnlyTask>>> outputs;
  outputs.push_back(datapipe::PipeSender<MoveOnlyTask>::Create(
      MakeInMemSenderCfg("disp_rr_w0", 8)));
  outputs.push_back(datapipe::PipeSender<MoveOnlyTask>::Create(
      MakeInMemSenderCfg("disp_rr_w1", 8)));

  auto r0 = datapipe::PipeReceiver<MoveOnlyTask>::Create(
      MakeInMemReceiverCfg("disp_rr_w0", 8));
  auto r1 = datapipe::PipeReceiver<MoveOnlyTask>::Create(
      MakeInMemReceiverCfg("disp_rr_w1", 8));

  datapipe::topology::DispatchSender<MoveOnlyTask> dispatch(
      std::move(outputs), datapipe::topology::RoutingPolicy::kRoundRobin);

  for (int i = 1; i <= 6; ++i) {
    datapipe::Envelope<MoveOnlyTask> env{
        .key = "task",
        .payload = {.id = i, .weight = std::make_unique<int>(i * 10)},
    };
    assert(dispatch.Send(std::move(env)) == datapipe::SendResult::kOk);
  }

  std::vector<datapipe::Delivery<MoveOnlyTask>> b0;
  std::vector<datapipe::Delivery<MoveOnlyTask>> b1;
  assert(r0->PollBatch(8, std::chrono::milliseconds(10), b0) == 3);
  assert(r1->PollBatch(8, std::chrono::milliseconds(10), b1) == 3);

  std::unordered_set<int> seen;
  for (std::size_t i = 0; i < b0.size(); ++i) {
    const int id = b0[i].message().payload.id;
    assert(id == static_cast<int>(i * 2 + 1));
    assert(*b0[i].message().payload.weight == id * 10);
    assert(seen.insert(id).second);
    b0[i].Ack();
  }

  for (std::size_t i = 0; i < b1.size(); ++i) {
    const int id = b1[i].message().payload.id;
    assert(id == static_cast<int>(i * 2 + 2));
    assert(*b1[i].message().payload.weight == id * 10);
    assert(seen.insert(id).second);
    b1[i].Ack();
  }
  assert(seen.size() == 6);
}

void TestKeyHashAffinityAndStability() {
  constexpr std::size_t kWorkers = 3;
  std::vector<std::unique_ptr<datapipe::PipeSender<int>>> outputs;
  std::vector<std::unique_ptr<datapipe::PipeReceiver<int>>> receivers;

  for (std::size_t w = 0; w < kWorkers; ++w) {
    const std::string ch = "disp_hash_w" + std::to_string(w);
    outputs.push_back(
        datapipe::PipeSender<int>::Create(MakeInMemSenderCfg(ch, 64)));
    receivers.push_back(
        datapipe::PipeReceiver<int>::Create(MakeInMemReceiverCfg(ch, 64)));
  }

  datapipe::topology::DispatchSender<int> dispatch(
      std::move(outputs), datapipe::topology::RoutingPolicy::kKeyHash);

  const std::vector<std::string> cameras = {"cam-a", "cam-b", "cam-c"};
  for (const auto &cam : cameras) {
    for (int seq = 1; seq <= 10; ++seq) {
      assert((dispatch.Send({.key = cam, .payload = seq}) ==
              datapipe::SendResult::kOk));
    }
  }

  std::unordered_map<std::string, std::size_t> key_to_worker;
  int total_received = 0;

  for (std::size_t w = 0; w < kWorkers; ++w) {
    std::vector<datapipe::Delivery<int>> batch;
    const std::size_t n =
        receivers[w]->PollBatch(64, std::chrono::milliseconds(10), batch);

    for (std::size_t i = 0; i < n; ++i) {
      const std::string &key = batch[i].message().key;
      const std::size_t expected_w = static_cast<std::size_t>(
          datapipe::topology::StableHash64(key) % kWorkers);

      assert(w == expected_w);
      auto [it, inserted] = key_to_worker.emplace(key, w);
      assert(it->second == w);
      batch[i].Ack();
      ++total_received;
    }
  }

  assert(total_received == 30);
  assert(key_to_worker.size() == cameras.size());
}

void TestBackpressurePassthroughAndClose() {
  std::vector<std::unique_ptr<datapipe::PipeSender<int>>> outputs;
  outputs.push_back(datapipe::PipeSender<int>::Create(MakeInMemSenderCfg(
      "disp_bp_w0", 1, datapipe::OverflowPolicy::kDropNewest)));
  outputs.push_back(datapipe::PipeSender<int>::Create(
      MakeInMemSenderCfg("disp_bp_w1", 4, datapipe::OverflowPolicy::kBlock)));

  auto r0 = datapipe::PipeReceiver<int>::Create(
      MakeInMemReceiverCfg("disp_bp_w0", 1));
  auto r1 = datapipe::PipeReceiver<int>::Create(
      MakeInMemReceiverCfg("disp_bp_w1", 4));

  datapipe::topology::DispatchSender<int> dispatch(
      std::move(outputs), datapipe::topology::RoutingPolicy::kRoundRobin);

  assert(dispatch.Send({.payload = 1}) == datapipe::SendResult::kOk);
  assert(dispatch.Send({.payload = 2}) == datapipe::SendResult::kOk);

  assert(dispatch.Send({.payload = 3}) == datapipe::SendResult::kDroppedNewest);
  assert(dispatch.Send({.payload = 4}) == datapipe::SendResult::kOk);

  std::vector<datapipe::Delivery<int>> b0;
  std::vector<datapipe::Delivery<int>> b1;
  assert(r0->PollBatch(4, std::chrono::milliseconds(0), b0) == 1);
  assert(b0[0].message().payload == 1);
  b0[0].Ack();
  assert(r1->PollBatch(4, std::chrono::milliseconds(0), b1) == 2);
  assert(b1[0].message().payload == 2);
  assert(b1[1].message().payload == 4);
  b1[0].Ack();
  b1[1].Ack();

  dispatch.Close();
  bool caught_closed = false;
  try {
    static_cast<void>(dispatch.Send({.payload = 99}));
  } catch (const datapipe::DataPipeException &ex) {
    caught_closed = (ex.code() == datapipe::ErrorCode::kClosed);
  }
  assert(caught_closed);
}

void TestConcurrentSpmc() {
  constexpr int kTotal = 1000;
  std::vector<std::unique_ptr<datapipe::PipeSender<int>>> outputs;
  outputs.push_back(datapipe::PipeSender<int>::Create(
      MakeInMemSenderCfg("disp_spmc_w0", 64)));
  outputs.push_back(datapipe::PipeSender<int>::Create(
      MakeInMemSenderCfg("disp_spmc_w1", 64)));

  auto r0 = datapipe::PipeReceiver<int>::Create(
      MakeInMemReceiverCfg("disp_spmc_w0", 64));
  auto r1 = datapipe::PipeReceiver<int>::Create(
      MakeInMemReceiverCfg("disp_spmc_w1", 64));

  datapipe::topology::DispatchSender<int> dispatch(
      std::move(outputs), datapipe::topology::RoutingPolicy::kRoundRobin);

  std::atomic<std::int64_t> total_count{0};
  std::atomic<std::int64_t> total_sum{0};

  auto worker_fn = [&](datapipe::PipeReceiver<int> *recv) {
    std::vector<datapipe::Delivery<int>> batch;
    batch.reserve(32);
    while (true) {
      batch.clear();
      const std::size_t n =
          recv->PollBatch(32, std::chrono::milliseconds(10), batch);
      if (n == 0) {
        if (total_count.load(std::memory_order_acquire) >= kTotal) {
          break;
        }
        continue;
      }

      for (std::size_t i = 0; i < n; ++i) {
        total_sum.fetch_add(batch[i].message().payload,
                            std::memory_order_relaxed);
        batch[i].Ack();
        total_count.fetch_add(1, std::memory_order_release);
      }
    }
  };

  std::thread w0(worker_fn, r0.get());
  std::thread w1(worker_fn, r1.get());

  for (int i = 1; i <= kTotal; ++i) {
    assert(dispatch.Send({.payload = i}) == datapipe::SendResult::kOk);
  }

  w0.join();
  w1.join();
  dispatch.Close();
  r0->Close();
  r1->Close();

  assert(total_count.load() == kTotal);
  assert(total_sum.load() ==
         static_cast<std::int64_t>(kTotal) * (kTotal + 1) / 2);
}
} // namespace

int main() {
  TestRoundRobinEventSplit();
  TestKeyHashAffinityAndStability();
  TestBackpressurePassthroughAndClose();
  TestConcurrentSpmc();
  std::cout << "[PASS] All DispatchSender tests passed.\n";
  return 0;
}