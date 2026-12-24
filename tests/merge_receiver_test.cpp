#include "datapipe/pipe_sender.hpp"
#include "datapipe/topology/merge_receiver.hpp"
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <ratio>
#include <string>
#include <thread>
#include <vector>

namespace {

datapipe::SenderConfig MakeInMemSenderCfg(const std::string &ch,
                                          std::size_t cap, bool bypass_codec) {
  return datapipe::SenderConfig{
      .common = {.pipe_name = ch, .queue_capacity = cap},
      .transport =
          datapipe::InMemConfig{.channel_id = ch, .bypass_codec = bypass_codec},
  };
}

datapipe::ReceiverConfig MakeInMemReceiverCfg(const std::string &ch,
                                              std::size_t cap,
                                              bool bypass_codec) {
  return datapipe::ReceiverConfig{
      .common = {.pipe_name = ch, .queue_capacity = cap},
      .transport =
          datapipe::InMemConfig{.channel_id = ch, .bypass_codec = bypass_codec},
  };
}

void TestRoundRobinFairnessAndQuota() {
  auto sa = datapipe::PipeSender<int>::Create(
      MakeInMemSenderCfg("merge_fair_a", 16, true));
  auto sb = datapipe::PipeSender<int>::Create(
      MakeInMemSenderCfg("merge_fair_b", 16, true));
  auto sc = datapipe::PipeSender<int>::Create(
      MakeInMemSenderCfg("merge_fair_c", 16, true));

  std::vector<std::unique_ptr<datapipe::PipeReceiver<int>>> inputs;
  inputs.push_back(datapipe::PipeReceiver<int>::Create(
      MakeInMemReceiverCfg("merge_fair_a", 16, true)));
  inputs.push_back(datapipe::PipeReceiver<int>::Create(
      MakeInMemReceiverCfg("merge_fair_b", 16, true)));
  inputs.push_back(datapipe::PipeReceiver<int>::Create(
      MakeInMemReceiverCfg("merge_fair_c", 16, true)));

  datapipe::topology::MergeReceiver<int> merge(
      std::move(inputs),
      {.per_input_quota = 2, .wait_slice = std::chrono::milliseconds(1)});

  for (int i = 1; i <= 4; ++i) {
    assert(sa->Send({.key = "A", .payload = 100 + i}) ==
           datapipe::SendResult::kOk);
    assert(sb->Send({.key = "B", .payload = 200 + i}) ==
           datapipe::SendResult::kOk);
    assert(sc->Send({.key = "C", .payload = 300 + i}) ==
           datapipe::SendResult::kOk);
  }

  const std::string expected_keys[3] = {"A", "B", "C"};
  for (int round = 0; round < 3; ++round) {
    std::vector<datapipe::Delivery<int>> batch;
    const std::size_t n =
        merge.PollBatch(2, std::chrono::milliseconds(0), batch);
    assert(n == 2);
    assert(batch[0].message().key == expected_keys[round]);
    assert(batch[1].message().key == expected_keys[round]);
    batch[0].Ack();
    batch[1].Ack();
  }

  {
    std::vector<datapipe::Delivery<int>> batch;
    const std::size_t n =
        merge.PollBatch(5, std::chrono::milliseconds(0), batch);
    assert(n == 5);
    assert(batch[0].message().payload == 103);
    assert(batch[1].message().payload == 104);
    assert(batch[2].message().payload == 203);
    assert(batch[3].message().payload == 204);
    assert(batch[4].message().payload == 303);
    for (auto &d : batch)
      d.Ack();
  }
}

void TestIdleInputDoesNotBlockOthers() {
  auto sa = datapipe::PipeSender<int>::Create(
      MakeInMemSenderCfg("merge_idle_a", 16, true));
  auto sb = datapipe::PipeSender<int>::Create(
      MakeInMemSenderCfg("merge_idle_b", 16, true));
  auto sc = datapipe::PipeSender<int>::Create(
      MakeInMemSenderCfg("merge_idle_c", 16, true));

  std::vector<std::unique_ptr<datapipe::PipeReceiver<int>>> inputs;
  inputs.push_back(datapipe::PipeReceiver<int>::Create(
      MakeInMemReceiverCfg("merge_idle_a", 16, true)));
  inputs.push_back(datapipe::PipeReceiver<int>::Create(
      MakeInMemReceiverCfg("merge_idle_b", 16, true)));
  inputs.push_back(datapipe::PipeReceiver<int>::Create(
      MakeInMemReceiverCfg("merge_idle_c", 16, true)));

  datapipe::topology::MergeReceiver<int> merge(
      std::move(inputs),
      {.per_input_quota = 4, .wait_slice = std::chrono::milliseconds(2)});

  {
    std::vector<datapipe::Delivery<int>> empty;
    assert(merge.PollBatch(4, std::chrono::milliseconds(10), empty) == 0);
  }

  std::thread pb([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    assert(sb->Send({.key = "B", .payload = 10}) == datapipe::SendResult::kOk);
  });

  std::thread pc([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(8));
    assert(sc->Send({.key = "C", .payload = 20}) == datapipe::SendResult::kOk);
  });

  int sum = 0;
  int got = 0;
  while (got < 2) {
    std::vector<datapipe::Delivery<int>> batch;
    const std::size_t n =
        merge.PollBatch(4, std::chrono::milliseconds(100), batch);
    for (std::size_t i = 0; i < n; ++i) {
      sum += batch[i].message().payload;
      batch[i].Ack();
      ++got;
    }
  }
  pb.join();
  pc.join();
  assert(sum == 30);
}

void TestMixedAckNackIsolation() {
  using Codec = datapipe::TrivialCodec<int>;
  auto sa = datapipe::PipeSender<int, Codec>::Create(
      MakeInMemSenderCfg("merge_ack_a", 8, false));
  auto sb = datapipe::PipeSender<int, Codec>::Create(
      MakeInMemSenderCfg("merge_ack_b", 8, false));

  auto ra = datapipe::PipeReceiver<int, Codec>::Create(
      MakeInMemReceiverCfg("merge_ack_a", 8, false));
  auto rb = datapipe::PipeReceiver<int, Codec>::Create(
      MakeInMemReceiverCfg("merge_ack_b", 8, false));
  const auto *ra_raw = ra.get();
  const auto *rb_raw = rb.get();

  std::vector<std::unique_ptr<datapipe::PipeReceiver<int, Codec>>> inputs;
  inputs.push_back(std::move(ra));
  inputs.push_back(std::move(rb));

  datapipe::topology::MergeReceiver<int, Codec> merge(
      std::move(inputs),
      {.per_input_quota = 2, .wait_slice = std::chrono::milliseconds(1)});

  assert(sa->Send({.key = "A", .payload = 111}) == datapipe::SendResult::kOk);
  assert(sb->Send({.key = "B", .payload = 222}) == datapipe::SendResult::kOk);

  {
    std::vector<datapipe::Delivery<int>> batch;
    assert(merge.PollBatch(4, std::chrono::milliseconds(20), batch) == 2);
    for (auto &d : batch) {
      if (d.message().key == "A") {
        d.Nack(true);
      } else {
        d.Ack();
      }
    }
  }

  assert(ra_raw->Metrics().nacked_total == 1);
  assert(rb_raw->Metrics().acked_total == 1);

  {
    std::vector<datapipe::Delivery<int>> batch;
    assert(merge.PollBatch(4, std::chrono::milliseconds(20), batch) == 1);
    assert(batch[0].message().key == "A");
    assert(batch[0].message().payload == 111);
    batch[0].Ack();
  }

  assert(ra_raw->Metrics().acked_total == 1);
  assert(rb_raw->Metrics().received_total == 1);
}

void TestConcurrentMpsc() {
  constexpr int kProducers = 3;
  constexpr int kPerProducer = 500;

  std::vector<std::unique_ptr<datapipe::PipeSender<int>>> senders;
  std::vector<std::unique_ptr<datapipe::PipeReceiver<int>>> receivers;
  for (int p = 0; p < kProducers; ++p) {
    const std::string ch = "merge_mpsc_" + std::to_string(p);
    senders.push_back(
        datapipe::PipeSender<int>::Create(MakeInMemSenderCfg(ch, 64, true)));
    receivers.push_back(datapipe::PipeReceiver<int>::Create(
        MakeInMemReceiverCfg(ch, 64, true)));
  }

  datapipe::topology::MergeReceiver<int> merge(
      std::move(receivers),
      {.per_input_quota = 8, .wait_slice = std::chrono::milliseconds(1)});

  std::vector<std::thread> producer_threads;
  for (int p = 0; p < kProducers; ++p) {
    producer_threads.emplace_back([&, p] {
      for (int i = 1; i <= kPerProducer; ++i) {
        assert(senders[p]->Send({.payload = i}) == datapipe::SendResult::kOk);
      }
    });
  }

  std::int64_t total_count = 0;
  std::int64_t total_sum = 0;
  const std::int64_t expected_count =
      static_cast<std::int64_t>(kProducers) * kPerProducer;
  const std::int64_t expected_sum = static_cast<std::int64_t>(kProducers) *
                                    kPerProducer * (kPerProducer + 1) / 2;

  std::vector<datapipe::Delivery<int>> batch;
  batch.reserve(32);
  while (total_count < expected_count) {
    batch.clear();
    const std::size_t n =
        merge.PollBatch(32, std::chrono::milliseconds(50), batch);
    for (std::size_t i = 0; i < n; ++i) {
      total_sum += batch[i].message().payload;
      batch[i].Ack();
      ++total_count;
    }
  }

  for (auto &t : producer_threads)
    t.join();
  merge.Close();
  for (auto &s : senders)
    s->Close();

  assert(total_count == expected_count);
  assert(total_sum == expected_sum);
}

} // namespace

int main() {
  TestRoundRobinFairnessAndQuota();
  TestIdleInputDoesNotBlockOthers();
  TestMixedAckNackIsolation();
  TestConcurrentMpsc();
  std::cout << "[PASS] All MergeReceiver tests passed.\n";
  return 0;
}