#include "datapipe/config.hpp"
#include "datapipe/delivery.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include "datapipe/frame_codec.hpp"
#include "datapipe/pipe_receiver.hpp"
#include "datapipe/pipe_sender.hpp"
#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace {

struct WalEvent {
  std::uint64_t id = 0;
  double score = 0.0;
};

std::size_t CountWalSegments(const std::filesystem::path &dir) {
  std::size_t count = 0;
  for (const auto &entry : std::filesystem::directory_iterator(dir)) {
    if (entry.is_regular_file() && entry.path().extension() == ".wal") {
      ++count;
    }
  }
  return count;
}

std::filesystem::path MakeCleanTempDir(const std::string &name) {
  const auto dir =
      std::filesystem::absolute("build") / ("datapipe_wal_test_" + name);
  std::filesystem::remove_all(dir);
  std::filesystem::create_directories(dir);
  return dir;
}

datapipe::SenderConfig MakeWalSenderCfg(const std::filesystem::path &dir,
                                        std::size_t max_seg_bytes,
                                        bool fsync_on_flush = true) {
  return datapipe::SenderConfig{
      .common = {.pipe_name = "wal_test"},
      .transport =
          datapipe::FileWalConfig{
              .data_dir = dir.string(),
              .max_segment_bytes = max_seg_bytes,
              .fsync_on_flush = fsync_on_flush,
          },
  };
}

datapipe::ReceiverConfig MakeWalReceiverCfg(const std::filesystem::path &dir) {
  return datapipe::ReceiverConfig{
      .common = {.pipe_name = "wal_test"},
      .transport = datapipe::FileWalConfig{.data_dir = dir.string()},
  };
}

void TestFrameCodecRoundTripAndCorruption() {
  auto payload = std::make_shared<datapipe::ByteBuffer>();
  const std::string text = "hello-wal-frame";
  payload->resize(text.size());
  std::memcpy(payload->data(), text.data(), text.size());

  datapipe::RawEnvelope src{
      .key = "cam-01",
      .timestamp_us = 123456789ULL,
      .headers = {{"trace", "acb"}, {"region", "sg"}},
      .payload = payload,
  };

  datapipe::ByteBuffer encoded;
  datapipe::EncodeFrame(src, encoded);

  datapipe::RawEnvelope decoded;
  std::size_t consumed = 0;
  assert(datapipe::DecodeFrame(encoded, decoded, consumed) ==
         datapipe::FrameDecodeStatus::kOk);
  assert(consumed == encoded.size());
  assert(decoded.key == "cam-01");
  assert(decoded.timestamp_us == 123456789ULL);
  assert(decoded.headers.size() == 2);
  assert(decoded.headers[1].first == "region" &&
         decoded.headers[1].second == "sg");
  assert(decoded.payload->size() == text.size());

  auto trancated =
      std::span<const std::byte>(encoded.data(), encoded.size() - 3);
  assert(datapipe::DecodeFrame(trancated, decoded, consumed) ==
         datapipe::FrameDecodeStatus::kIncomplete);

  encoded.back() ^= std::byte(0x01);
  assert(datapipe::DecodeFrame(encoded, decoded, consumed) ==
         datapipe::FrameDecodeStatus::kCorrupt);
}

void TestSegmentRotationAndReplay() {
  using Codec = datapipe::TrivialCodec<WalEvent>;
  const auto dir = MakeCleanTempDir("rotation");

  {
    auto sender = datapipe::PipeSender<WalEvent, Codec>::Create(
        MakeWalSenderCfg(dir, /*max_seg_bytes=*/256));
    for (std::uint64_t i = 1; i <= 20; ++i) {
      assert(sender->Send(
                 {.key = "k",
                  .payload = {.id = i, .score = static_cast<double>(i)}}) ==
             datapipe::SendResult::kOk);
    }
    sender->Flush();
  }

  assert(CountWalSegments(dir) >= 2);

  auto receiver =
      datapipe::PipeReceiver<WalEvent, Codec>::Create(MakeWalReceiverCfg(dir));
  std::uint64_t expected = 1;
  while (expected <= 20) {
    std::vector<datapipe::Delivery<WalEvent>> batch;
    const std::size_t n =
        receiver->PollBatch(4, std::chrono::milliseconds(20), batch);
    assert(n > 0);
    for (std::size_t i = 0; i < n; ++i) {
      assert(batch[i].Message().payload.id == expected);
      batch[i].Ack();
      ++expected;
    }
  }

  assert(expected == 21);
  receiver->Close();
  std::filesystem::remove_all(dir);
}

void TestCrashRecoveryAndAtomicCheckpoint() {
  using Codec = datapipe::TrivialCodec<WalEvent>;
  const auto dir = MakeCleanTempDir("checkpoint");

  {
    auto sender = datapipe::PipeSender<WalEvent, Codec>::Create(
        MakeWalSenderCfg(dir, 4096));
    for (std::uint64_t i = 1; i <= 10; ++i) {
      assert(sender->Send({.key = "c", .payload = {.id = i, .score = 1.0}}) ==
             datapipe::SendResult::kOk);
    }
    sender->Flush();
  }

  {
    auto r1 = datapipe::PipeReceiver<WalEvent, Codec>::Create(
        MakeWalReceiverCfg(dir));
    std::vector<datapipe::Delivery<WalEvent>> batch;
    assert(r1->PollBatch(6, std::chrono::milliseconds(20), batch) == 6);
    for (std::size_t i = 0; i < 5; ++i) {
      assert(batch[i].Message().payload.id == i + 1);
      batch[i].Ack();
    }
  }

  {
    auto r2 = datapipe::PipeReceiver<WalEvent, Codec>::Create(
        MakeWalReceiverCfg(dir));
    std::vector<datapipe::Delivery<WalEvent>> batch;
    assert(r2->PollBatch(10, std::chrono::milliseconds(20), batch) == 5);
    for (std::size_t i = 0; i < 5; ++i) {
      assert(batch[i].Message().payload.id == i + 6);
      batch[i].Ack();
    }

    batch.clear();
    assert(r2->PollBatch(4, std::chrono::milliseconds(0), batch) == 0);
  }

  std::filesystem::remove_all(dir);
}

void TestTornWriteTruncationRecovery() {
  using Codec = datapipe::TrivialCodec<WalEvent>;
  const auto dir = MakeCleanTempDir("torn_write");

  {
    auto sender = datapipe::PipeSender<WalEvent, Codec>::Create(
        MakeWalSenderCfg(dir, 4096));
    for (std::uint64_t i = 1; i <= 5; ++i) {
      assert(sender->Send({.key = "t", .payload = {.id = i, .score = 2.0}}) ==
             datapipe::SendResult::kOk);
    }
    sender->Flush();
  }

  {
    const auto seg1 = dir / "seg-000001.wal";
    std::FILE *fp = std::fopen(seg1.string().c_str(), "ab");
    assert(fp != nullptr);
    const char garbage[10] = {'D', 'P', 'F', '1', 0x20, 0, 0, 0, 0x11, 0x22};
    assert(std::fwrite(garbage, 1, sizeof(garbage), fp) == sizeof(garbage));
    std::fclose(fp);
  }

  {
    auto sender2 = datapipe::PipeSender<WalEvent, Codec>::Create(
        MakeWalSenderCfg(dir, 4096));
    assert(sender2->Send({.key = "t", .payload = {.id = 6, .score = 2.0}}) ==
           datapipe::SendResult::kOk);
    sender2->Flush();
  }

  {
    auto receiver = datapipe::PipeReceiver<WalEvent, Codec>::Create(
        MakeWalReceiverCfg(dir));
    std::vector<datapipe::Delivery<WalEvent>> batch;
    assert(receiver->PollBatch(10, std::chrono::milliseconds(20), batch) == 6);
    for (std::uint64_t i = 0; i < 6; ++i) {
      assert(batch[i].Message().payload.id == i + 1);
      batch[i].Ack();
    }
  }
  std::filesystem::remove_all(dir);
}

void TestOutOfOrderNackAdvancesCheckpoint() {
  const auto dir = MakeCleanTempDir("ooo_nack");
  datapipe::FileWalConfig wal_cfg{.data_dir = dir.string(),
                                  .max_segment_bytes = 4096};
  {
    auto sender =
        datapipe::PipeSender<WalEvent, datapipe::TrivialCodec<WalEvent>>::
            Create(datapipe::SenderConfig{.transport = wal_cfg});
    assert(sender->Send(datapipe::Envelope<WalEvent>{.payload = {1, 10}}) ==
           datapipe::SendResult::kOk);
    assert(sender->Send(datapipe::Envelope<WalEvent>{.payload = {2, 20}}) ==
           datapipe::SendResult::kOk);
    assert(sender->Send(datapipe::Envelope<WalEvent>{.payload = {3, 30}}) ==
           datapipe::SendResult::kOk);
    sender->Flush();
  }

  {
    auto receiver =
        datapipe::PipeReceiver<WalEvent, datapipe::TrivialCodec<WalEvent>>::
            Create(datapipe::ReceiverConfig{.transport = wal_cfg});
    std::vector<datapipe::Delivery<WalEvent>> batch;
    assert(receiver->PollBatch(2, std::chrono::milliseconds(100), batch) == 2);

    batch[1].Nack(false);
    batch[0].Ack();
  }

  {
    auto receiver =
        datapipe::PipeReceiver<WalEvent, datapipe::TrivialCodec<WalEvent>>::
            Create(datapipe::ReceiverConfig{.transport = wal_cfg});
    std::vector<datapipe::Delivery<WalEvent>> batch;
    assert(receiver->PollBatch(4, std::chrono::milliseconds(100), batch) == 1);
    assert(batch[0].Message().payload.id == 3);
    batch[0].Ack();
  }

  std::filesystem::remove_all(dir);
}

} // namespace

int main() {
  TestFrameCodecRoundTripAndCorruption();
  TestSegmentRotationAndReplay();
  TestCrashRecoveryAndAtomicCheckpoint();
  TestTornWriteTruncationRecovery();
  TestOutOfOrderNackAdvancesCheckpoint();
  std::cout << "[PASS] All File/WAL transport tests passed.\n";
  return 0;
}