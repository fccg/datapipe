#include "datapipe/config.hpp"
#include "datapipe/delivery.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/pipe_receiver.hpp"
#include "datapipe/pipe_sender.hpp"
#include "datapipe/spsc_ring_buffer.hpp"
#include "datapipe/topology/dispatch_sender.hpp"
#include "datapipe/topology/merge_receiver.hpp"
#include "datapipe/topology/routing_policy.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <memory>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

namespace {

struct BenchFrame {
  std::uint64_t seq = 0;
  std::int64_t sent_ns = 0;
  std::uint64_t pad0 = 0;
  std::uint64_t pad1 = 0;
};

struct BenchResult {
  std::string name;
  std::size_t producers = 0;
  std::size_t consumers = 0;
  std::size_t total_slots = 0;
  double total_mops = 0.0;
  double per_producer_mops = 0.0;
  double p99_us = 0.0;
  double avg_batch_size = 0.0;
};

using Clock = std::chrono::steady_clock;

constexpr std::size_t kTotalMessages = 6000000;
constexpr std::size_t kEdgeCapacity = 4096;
constexpr std::size_t kBatchSize = 32;
constexpr std::uint64_t kSampleInterval = 67;

[[nodiscard]] std::int64_t NowNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

[[nodiscard]] double ComputeP99Us(std::vector<double> &samples) {
  if (samples.empty())
    return 0.0;
  std::sort(samples.begin(), samples.end());
  const std::size_t idx = std::min(
      samples.size() - 1,
      static_cast<std::size_t>(static_cast<double>(samples.size()) * 0.99));
  return samples[idx];
}

datapipe::SenderConfig MakeSenderCfg(const std::string &ch) {
  return datapipe::SenderConfig{
      .common = {.pipe_name = ch, .queue_capacity = kEdgeCapacity},
      .transport =
          datapipe::InMemConfig{.channel_id = ch, .bypass_codec = true},
  };
}

datapipe::ReceiverConfig MakeReceiverCfg(const std::string &ch) {
  return datapipe::ReceiverConfig{
      .common = {.pipe_name = ch, .queue_capacity = kEdgeCapacity},
      .transport =
          datapipe::InMemConfig{.channel_id = ch, .bypass_codec = true},
  };
}

BenchResult BenchRawSpsc() {
  datapipe::SpscRingBuffer<BenchFrame> ring(kEdgeCapacity);

  std::vector<double> latencies;
  latencies.reserve(kTotalMessages / kSampleInterval + 16);

  Clock::time_point t1{};
  const auto t0 = std::chrono::steady_clock::now();

  std::thread consumer([&] {
    std::size_t received = 0;
    BenchFrame frame{};
    while (received < kTotalMessages) {
      if (ring.TryPop(frame)) {
        if (frame.sent_ns != 0) {
          latencies.push_back(static_cast<double>(NowNs() - frame.sent_ns) /
                              1000.0);
        }
        ++received;
      }
    }
    t1 = Clock::now();
  });

  std::thread producer([&] {
    for (std::uint64_t seq = 1; seq <= kTotalMessages; ++seq) {
      BenchFrame f{.seq = seq,
                   .sent_ns = ((seq % kSampleInterval) == 0) ? NowNs() : 0};
      while (!ring.TryPush(f)) {
      }
    }
  });

  producer.join();
  consumer.join();

  const double sec = std::chrono::duration<double>(t1 - t0).count();
  const double mops = static_cast<double>(kTotalMessages) / sec / 1e6;

  return BenchResult{
      .name = "Raw SPSC (1x1)",
      .producers = 1,
      .consumers = 1,
      .total_slots = ring.Capacity(),
      .total_mops = mops,
      .per_producer_mops = mops,
      .p99_us = ComputeP99Us(latencies),
      .avg_batch_size = 1.0,
  };
}

BenchResult BenchTopology(const std::string &name, std::size_t num_producers,
                          std::size_t num_consumers,
                          const std::string &ch_prefix) {
  const std::size_t per_producer = kTotalMessages / num_producers;
  const std::size_t expected_total = per_producer * num_producers;

  std::vector<std::unique_ptr<datapipe::topology::DispatchSender<BenchFrame>>>
      senders;
  std::vector<std::unique_ptr<datapipe::topology::MergeReceiver<BenchFrame>>>
      receivers;

  for (std::size_t p = 0; p < num_producers; ++p) {
    std::vector<std::unique_ptr<datapipe::PipeSender<BenchFrame>>> outs;
    for (std::size_t c = 0; c < num_consumers; ++c) {
      const std::string ch =
          ch_prefix + "/p" + std::to_string(p) + "/c" + std::to_string(c);
      outs.push_back(
          datapipe::PipeSender<BenchFrame>::Create(MakeSenderCfg(ch)));
    }
    senders.push_back(
        std::make_unique<datapipe::topology::DispatchSender<BenchFrame>>(
            std::move(outs), datapipe::topology::RoutingPolicy::kRoundRobin));
  }

  for (std::size_t c = 0; c < num_consumers; ++c) {
    std::vector<std::unique_ptr<datapipe::PipeReceiver<BenchFrame>>> ins;
    for (std::size_t p = 0; p < num_producers; ++p) {
      const std::string ch =
          ch_prefix + "/p" + std::to_string(p) + "/c" + std::to_string(c);
      ins.push_back(
          datapipe::PipeReceiver<BenchFrame>::Create(MakeReceiverCfg(ch)));
    }
    receivers.push_back(
        std::make_unique<datapipe::topology::MergeReceiver<BenchFrame>>(
            std::move(ins), datapipe::topology::MergeOptions{
                                .per_input_quota = 8,
                                .wait_slice = std::chrono::milliseconds(1),
                            }));
  }

  std::atomic<std::size_t> total_received{0};
  std::vector<std::vector<double>> per_consumer_lat(num_consumers);
  std::vector<std::size_t> batch_counts(num_consumers, 0);

  Clock::time_point t1{};
  const auto t0 = std::chrono::steady_clock::now();

  std::vector<std::thread> consumer_threads;
  for (std::size_t c = 0; c < num_consumers; ++c) {
    per_consumer_lat[c].reserve(expected_total / kSampleInterval + 16);
    consumer_threads.emplace_back([&, c] {
      std::vector<datapipe::Delivery<BenchFrame>> batch;
      batch.reserve(kBatchSize);

      std::size_t local_batches = 0;
      while (true) {
        batch.clear();
        const std::size_t n = receivers[c]->PollBatch(
            kBatchSize, std::chrono::milliseconds(5), batch);
        if (n == 0) {
          if (total_received.load(std::memory_order_acquire) >=
              expected_total) {
            break;
          }
          continue;
        }

        ++local_batches;

        const std::int64_t now = NowNs();
        for (std::size_t i = 0; i < n; ++i) {
          const std::int64_t sent_ns = batch[i].Message().payload.sent_ns;
          if (sent_ns != 0) {
            per_consumer_lat[c].push_back(static_cast<double>(now - sent_ns) /
                                          1000.0);
          }
          batch[i].Ack();
        }
        const auto previous =
            total_received.fetch_add(n, std::memory_order_release);

        if (previous + n == expected_total) {
          t1 = Clock::now();
          break;
        }
      }
      batch_counts[c] = local_batches;
    });
  }

  std::vector<std::thread> producer_threads;
  for (std::size_t p = 0; p < num_producers; ++p) {
    producer_threads.emplace_back([&, p] {
      for (std::uint64_t seq = 1; seq <= per_producer; ++seq) {
        datapipe::Envelope<BenchFrame> env{
            .payload =
                {
                    .seq = seq,
                    .sent_ns = ((seq % kSampleInterval) == 0) ? NowNs() : 0,
                },
        };
        static_cast<void>(senders[p]->Send(std::move(env)));
      }
    });
  }

  for (auto &t : producer_threads)
    t.join();
  for (auto &t : consumer_threads)
    t.join();

  for (auto &r : receivers)
    r->Close();
  for (auto &s : senders)
    s->Close();

  std::vector<double> all_lat;
  for (const auto &v : per_consumer_lat) {
    all_lat.insert(all_lat.end(), v.begin(), v.end());
  }

  const double sec = std::chrono::duration<double>(t1 - t0).count();
  const double mops = static_cast<double>(expected_total) / sec / 1e6;

  const auto total_batchs =
      std::accumulate(batch_counts.begin(), batch_counts.end(), std::size_t{0});

  const double avg_batch_size =
      total_batchs > 0 ? static_cast<double>(expected_total) / total_batchs
                       : 0.0;

  return BenchResult{
      .name = name,
      .producers = num_producers,
      .consumers = num_consumers,
      .total_slots = num_producers * num_consumers * kEdgeCapacity,
      .total_mops = mops,
      .per_producer_mops = mops / static_cast<double>(num_producers),
      .p99_us = ComputeP99Us(all_lat),
      .avg_batch_size = avg_batch_size,
  };
}

void PrintTable(const std::vector<BenchResult> &results) {
  std::cout << "\n=== DataPipe Topology Benchmark (Payload=32B, EdgeCap="
            << kEdgeCapacity << ", Batch=" << kBatchSize
            << ", N=" << kTotalMessages << ") ===\n";

  std::cout << std::left << std::setw(20) << "Topology" << std::right
            << std::setw(14) << "Total(M/s)" << std::setw(16) << "PerProd(M/s)"
            << std::setw(14) << "P99(us)" << std::setw(12) << "AvgBatch"
            << std::setw(14) << "TotalSlots" << "\n";
  std::cout << std::string(90, '-') << "\n";
  std::cout << std::fixed << std::setprecision(2);

  for (const auto &r : results) {
    std::cout << std::left << std::setw(20) << r.name << std::right
              << std::setw(14) << r.total_mops << std::setw(16)
              << r.per_producer_mops << std::setw(14) << r.p99_us
              << std::setw(12) << r.avg_batch_size << std::setw(14)
              << r.total_slots << "\n";
  }
}

} // namespace

int main() {
  std::vector<BenchResult> results;
  results.push_back(BenchRawSpsc());
  results.push_back(BenchTopology("Pipe 1x1", 1, 1, "bench_1x1"));
  results.push_back(BenchTopology("Merge 3x1", 3, 1, "bench_3x1"));
  results.push_back(BenchTopology("Dispatch 1x2", 1, 2, "bench_1x2"));
  results.push_back(BenchTopology("MPMC 3x2", 3, 2, "bench_3x2"));
  PrintTable(results);
  return 0;
}
