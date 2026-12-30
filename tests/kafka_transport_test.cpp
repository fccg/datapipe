#include "datapipe/config.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/pipe_receiver.hpp"
#include "datapipe/pipe_sender.hpp"
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>
#include <unordered_map>
#include <vector>

namespace {

using namespace datapipe;
struct FeatureEvent {
  std::uint64_t cam_id = 0;
  std::uint64_t seq = 0;
};

std::string KafkaBrokers() {
  if (const char *env = std::getenv("DATAPIPE_KAFKA_BROKERS");
      env && *env != '\0') {
    return std::string(env);
  }
  return "127.0.0.1:9092";
}

std::string UniqueSuffix() {
  const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
  return std::to_string(now);
}

std::filesystem::path MakeDlqDir(const std::string &name) {
  const auto dir =
      std::filesystem::absolute("build") / ("datapipe_kafka_dlq_" + name);
  std::filesystem::remove_all(dir);
  std::filesystem::create_directories(dir);
  return dir;
}

void TestRealKafkaPartitionOrdering() {
  const std::string suffix = UniqueSuffix();
  const KafkaConfig cfg{
      .brokers = KafkaBrokers(),
      .topic = "datapipe-ordering-" + suffix,
      .group_id = "cg-ordering-" + suffix,
      .dlq_dir = {},
  };

  auto sender = PipeSender<FeatureEvent, TrivialCodec<FeatureEvent>>::Create(
      SenderConfig{.transport = cfg});
  for (std::uint64_t seq = 1; seq <= 10; ++seq) {
    for (std::uint64_t cam = 0; cam < 4; ++cam) {
      assert(sender->Send(Envelope<FeatureEvent>{
                 .key = "cam-" + std::to_string(cam),
                 .timestamp_us = static_cast<std::int64_t>(seq * 1000),
                 .headers = {{"trace_id", "t-" + std::to_string(seq)}},
                 .payload = FeatureEvent{cam, seq},
             }) == SendResult::kOk);
    }
  }
  sender->Flush();
  sender->Close();

  auto receiver =
      PipeReceiver<FeatureEvent, TrivialCodec<FeatureEvent>>::Create(
          ReceiverConfig{.transport = cfg});
  std::unordered_map<std::uint64_t, std::uint64_t> last_seq;
  std::vector<Delivery<FeatureEvent>> batch;
  int total = 0;
  while (total < 40) {
    batch.clear();
    const std::size_t n =
        receiver->PollBatch(8, std::chrono::milliseconds(5000), batch);
    assert(n > 0);
    for (std::size_t i = 0; i < n; ++i) {
      const auto &ev = batch[i].Message().payload;
      assert(ev.seq == last_seq[ev.cam_id] + 1);
      last_seq[ev.cam_id] = ev.seq;
      batch[i].Ack();
      ++total;
    }
  }
  assert(total == 40);
  receiver->Close();
}

void TestRealKafkaManualOffsetResume() {
  const std::string suffix = UniqueSuffix();
  const KafkaConfig cfg{
      .brokers = KafkaBrokers(),
      .topic = "datapipe-resume-" + suffix,
      .group_id = "cg-resume-" + suffix,
      .dlq_dir = {},
  };

  auto sender = PipeSender<FeatureEvent, TrivialCodec<FeatureEvent>>::Create(
      SenderConfig{.transport = cfg});
  for (std::uint64_t i = 1; i <= 5; ++i) {
    assert(sender->Send(Envelope<FeatureEvent>{
               .key = "single-part-key",
               .payload = FeatureEvent{0, i},
           }) == SendResult::kOk);
  }
  sender->Flush();
  sender->Close();

  {
    auto receiver =
        PipeReceiver<FeatureEvent, TrivialCodec<FeatureEvent>>::Create(
            ReceiverConfig{.transport = cfg});
    std::vector<Delivery<FeatureEvent>> received;
    while (received.size() < 5) {
      const std::size_t n = receiver->PollBatch(
          5 - received.size(), std::chrono::milliseconds(5000), received);
      assert(n > 0);
    }
    received[0].Ack();
    received[1].Ack();
    received[2].Ack();
  }

  {
    auto receiver =
        PipeReceiver<FeatureEvent, TrivialCodec<FeatureEvent>>::Create(
            ReceiverConfig{.transport = cfg});
    std::vector<Delivery<FeatureEvent>> received;
    while (received.size() < 2) {
      const std::size_t n = receiver->PollBatch(
          2 - received.size(), std::chrono::milliseconds(5000), received);
      assert(n > 0);
    }
    assert(received[0].Message().payload.seq == 4);
    assert(received[1].Message().payload.seq == 5);
    received[0].Ack();
    received[1].Ack();
  }
}

void TestRealKafkaDlqFallbackAndReplay() {
  const std::string suffix = UniqueSuffix();
  const std::string topic = "datapipe-dlq-" + suffix;
  const std::string group = "cg-dlq-" + suffix;
  const auto dlq_dir = MakeDlqDir(suffix);

  {
    const KafkaConfig broken_cfg{
        .brokers = "127.0.0.1:19099",
        .topic = topic,
        .group_id = group,
        .produce_timeout = std::chrono::milliseconds(300),
        .enable_file_dlq = true,
        .dlq_dir = dlq_dir.string(),
    };
    auto sender = PipeSender<FeatureEvent, TrivialCodec<FeatureEvent>>::Create(
        SenderConfig{.transport = broken_cfg});
    for (std::uint64_t i = 1; i <= 5; ++i) {
      assert(sender->Send(Envelope<FeatureEvent>{
                 .key = "dlq-key",
                 .payload = FeatureEvent{1, i},
             }) == SendResult::kOk);
    }
    sender->Close();
  }

  {
    const KafkaConfig live_cfg{
        .brokers = KafkaBrokers(),
        .topic = topic,
        .group_id = group,
        .enable_file_dlq = true,
        .dlq_dir = dlq_dir.string(),
    };
    auto sender = PipeSender<FeatureEvent, TrivialCodec<FeatureEvent>>::Create(
        SenderConfig{.transport = live_cfg});
    auto dlq_receiver =
        PipeReceiver<FeatureEvent, TrivialCodec<FeatureEvent>>::Create(
            ReceiverConfig{.transport =
                               FileWalConfig{.data_dir = dlq_dir.string()}});

    std::vector<Delivery<FeatureEvent>> dlq_batch;
    assert(dlq_receiver->PollBatch(16, std::chrono::milliseconds(100),
                                   dlq_batch) == 5);
    for (auto &d : dlq_batch) {
      const auto &msg = d.Message();
      assert(sender->Send(Envelope<FeatureEvent>{
                 .key = msg.key,
                 .timestamp_us = msg.timestamp_us,
                 .headers = msg.headers,
                 .payload = msg.payload,
             }) == SendResult::kOk);
      d.Ack();
    }
    dlq_receiver->Close();
    sender->Flush();
    sender->Close();
  }

  {
    const KafkaConfig live_cfg{
        .brokers = KafkaBrokers(),
        .topic = topic,
        .group_id = group,
        .dlq_dir = {},
    };
    auto receiver =
        PipeReceiver<FeatureEvent, TrivialCodec<FeatureEvent>>::Create(
            ReceiverConfig{.transport = live_cfg});
    std::vector<Delivery<FeatureEvent>> received;
    while (received.size() < 5) {
      const std::size_t n = receiver->PollBatch(
          5 - received.size(), std::chrono::milliseconds(5000), received);
      assert(n > 0);
    }
    for (std::uint64_t i = 0; i < 5; ++i) {
      assert(received[i].Message().payload.seq == i + 1);
      received[i].Ack();
    }
  }

  std::filesystem::remove_all(dlq_dir);
}

} // namespace

int main() {
  TestRealKafkaPartitionOrdering();
  TestRealKafkaManualOffsetResume();
  TestRealKafkaDlqFallbackAndReplay();
  std::cout
      << "[PASS] All real Kafka (librdkafka) & File-WAL DLQ tests passed.\n";
  return 0;
}
