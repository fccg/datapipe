#include "datapipe/config.hpp"
#include "datapipe/delivery.hpp"
#include "datapipe/pipe_receiver.hpp"
#include "datapipe/pipe_sender.hpp"
#include "datapipe/topology/dispatch_sender.hpp"
#include "datapipe/topology/merge_receiver.hpp"
#include "datapipe/topology/routing_policy.hpp"
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

struct InferenceFrame {
  std::size_t camera_idx = 0;
  std::uint32_t frame_seq = 0;
};

datapipe::SenderConfig MakeSenderCfg(const std::string &ch, std::size_t cap) {
  return datapipe::SenderConfig{
      .common = {.pipe_name = ch, .queue_capacity = cap},
      .transport =
          datapipe::InMemConfig{.channel_id = ch, .bypass_codec = true},
  };
}

datapipe::ReceiverConfig MakeReceiverCfg(const std::string &ch,
                                         std::size_t cap) {
  return datapipe::ReceiverConfig{
      .common = {.pipe_name = ch, .queue_capacity = cap},
      .transport =
          datapipe::InMemConfig{.channel_id = ch, .bypass_codec = true},
  };
}

} // namespace

int main() {
  constexpr std::size_t kCameras = 3;
  constexpr std::size_t kWorkers = 2;
  constexpr std::uint32_t kFramesPerCamera = 60;
  constexpr std::size_t kTotalFrames = kCameras * kFramesPerCamera;
  const std::array<std::string, kCameras> kCamNames = {"cam-a", "cam-b",
                                                       "cam-c"};

  std::vector<
      std::unique_ptr<datapipe::topology::DispatchSender<InferenceFrame>>>
      cameras;
  std::vector<
      std::unique_ptr<datapipe::topology::MergeReceiver<InferenceFrame>>>
      workers;

  for (std::size_t c = 0; c < kCameras; ++c) {
    std::vector<std::unique_ptr<datapipe::PipeSender<InferenceFrame>>> outputs;
    for (std::size_t w = 0; w < kWorkers; ++w) {
      const std::string ch = kCamNames[c] + "/w" + std::to_string(w);
      outputs.push_back(
          datapipe::PipeSender<InferenceFrame>::Create(MakeSenderCfg(ch, 128)));
    }
    cameras.push_back(
        std::make_unique<datapipe::topology::DispatchSender<InferenceFrame>>(
            std::move(outputs),
            datapipe::topology::RoutingPolicy::kRoundRobin));
  }

  for (std::size_t w = 0; w < kWorkers; ++w) {
    std::vector<std::unique_ptr<datapipe::PipeReceiver<InferenceFrame>>> inputs;
    for (std::size_t c = 0; c < kCameras; ++c) {
      const std::string ch = kCamNames[c] + "/w" + std::to_string(w);
      inputs.push_back(datapipe::PipeReceiver<InferenceFrame>::Create(
          MakeReceiverCfg(ch, 128)));
    }
    workers.push_back(
        std::make_unique<datapipe::topology::MergeReceiver<InferenceFrame>>(
            std::move(inputs), datapipe::topology::MergeOptions{
                                   .per_input_quota = 4,
                                   .wait_slice = std::chrono::milliseconds(1),
                               }));
  }

  std::atomic<std::size_t> done{0};
  std::array<std::array<std::size_t, kCameras>, kWorkers> per_worker_cam{};

  std::vector<std::thread> worker_threads;
  for (std::size_t w = 0; w < kWorkers; ++w) {
    worker_threads.emplace_back([&, w] {
      std::vector<datapipe::Delivery<InferenceFrame>> batch;
      batch.reserve(16);
      while (true) {
        batch.clear();
        const std::size_t n =
            workers[w]->PollBatch(16, std::chrono::milliseconds(10), batch);
        if (n == 0) {
          if (done.load(std::memory_order_acquire) >= kTotalFrames) {
            break;
          }
          continue;
        }
        for (std::size_t i = 0; i < n; ++i) {
          ++per_worker_cam[w][batch[i].Message().payload.camera_idx];
          batch[i].Ack();
        }
        done.fetch_add(n, std::memory_order_release);
      }
    });
  }

  std::vector<std::thread> camera_threads;
  for (std::size_t c = 0; c < kCameras; ++c) {
    camera_threads.emplace_back([&, c] {
      for (std::uint32_t seq = 1; seq <= kFramesPerCamera; ++seq) {
        static_cast<void>(cameras[c]->Send({
            .key = kCamNames[c],
            .payload = {.camera_idx = c, .frame_seq = seq},
        }));
      }
    });
  }

  for (auto &t : camera_threads)
    t.join();
  for (auto &t : worker_threads)
    t.join();
  for (auto &w : workers)
    w->Close();
  for (auto &c : cameras)
    c->Close();

  std::cout << "Multi-Camera Inference Demo (" << kCameras << " cameras x "
            << kWorkers << " workers, total=" << done.load() << " frames)\n";
  for (std::size_t w = 0; w < kWorkers; ++w) {
    const std::size_t sum =
        per_worker_cam[w][0] + per_worker_cam[w][1] + per_worker_cam[w][2];
    std::cout << "  Worker " << w << ": total=" << sum << " (" << kCamNames[0]
              << "=" << per_worker_cam[w][0] << ", " << kCamNames[1] << "="
              << per_worker_cam[w][1] << ", " << kCamNames[2] << "="
              << per_worker_cam[w][2] << ")\n";
  }
  return 0;
}