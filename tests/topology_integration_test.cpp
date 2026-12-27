#include "datapipe/config.hpp"
#include "datapipe/delivery.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include "datapipe/pipe_receiver.hpp"
#include "datapipe/pipe_sender.hpp"
#include "datapipe/topology/dispatch_sender.hpp"
#include "datapipe/topology/merge_receiver.hpp"
#include "datapipe/topology/routing_policy.hpp"
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <memory>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>
#include <iostream>
#include <cstdint>

namespace {
    struct CameraFrame
    {
        std::uint32_t camera_id = 0;
        std::uint32_t seq = 0;
    };

    [[nodiscard]] std::uint64_t PackFrameId(const CameraFrame& f) noexcept{
        return (static_cast<std::uint64_t>(f.camera_id) << 32) | static_cast<std::uint64_t>(f.seq);
    }

    datapipe::SenderConfig MakeSenderCfg(const std::string& ch,std::size_t cap){
        return datapipe::SenderConfig{.common = {.pipe_name = ch,.queue_capacity = cap},.transport = datapipe::InMemConfig{.channel_id = ch,.bypass_codec = true},};
    }


    datapipe::ReceiverConfig MakeReceiverCfg(const std::string& ch,std::size_t cap){
        return datapipe::ReceiverConfig{
            .common = {.pipe_name = ch,.queue_capacity = cap},.transport = datapipe::InMemConfig{.channel_id = ch,.bypass_codec = true},
        };
    }


    void TestMpmcRoundRobinAccounting(){
        constexpr std::size_t kCameras = 3;
        constexpr std::size_t kWorkers = 2;
        constexpr std::uint32_t kFramesPerCamera = 400;
        constexpr std::size_t kExpectedTotal = kCameras * kFramesPerCamera;

        std::vector<std::unique_ptr<datapipe::topology::DispatchSender<CameraFrame>>> cameras;
        std::vector<std::unique_ptr<datapipe::topology::MergeReceiver<CameraFrame>>> workers;

        for(std::size_t c = 0;c < kCameras;++c){
            std::vector<std::unique_ptr<datapipe::PipeSender<CameraFrame>>> outputs;
            for(std::size_t w = 0;w < kWorkers;++w){
                const std::string ch = "mpmc_rr/c" +std::to_string(c) + "/w" + std::to_string(w);
                outputs.push_back(datapipe::PipeSender<CameraFrame>::Create(MakeSenderCfg(ch, 64)));
            }
            cameras.push_back(std::make_unique<datapipe::topology::DispatchSender<CameraFrame>>(std::move(outputs),datapipe::topology::RoutingPolicy::kRoundRobin));
        }

        for (std::size_t w = 0; w < kWorkers; ++w) {
            std::vector<std::unique_ptr<datapipe::PipeReceiver<CameraFrame>>> inputs;
            for(std::size_t c= 0;c < kCameras;++c){
                const std::string ch = "mpmc_rr/c" + std::to_string(c) + "/w" + std::to_string(w);
                inputs.push_back(datapipe::PipeReceiver<CameraFrame>::Create(MakeReceiverCfg(ch, 64)));
            }

            workers.push_back(std::make_unique<datapipe::topology::MergeReceiver<CameraFrame>>(std::move(inputs),datapipe::topology::MergeOptions{.per_input_quota = 8,.wait_slice = std::chrono::milliseconds(1),}));
        }

        std::atomic<std::size_t> total_received{0};
        std::vector<std::vector<std::uint64_t>> worker_ids(kWorkers);

        std::vector<std::thread> worker_threads;
        for(std::size_t w = 0;w < kWorkers;++w){
            worker_threads.emplace_back([&,w]{
                std::vector<datapipe::Delivery<CameraFrame>> batch;
                batch.reserve(32);
                while (true) {
                    batch.clear();
                    const std::size_t n = workers[w]->PollBatch(32,std::chrono::milliseconds(10),batch);
                    if(n == 0){
                        if (total_received.load(std::memory_order_acquire) >= kExpectedTotal){
                            break;
                        }
                        continue;
                    }
                    for(std::size_t i = 0;i < n;++i){
                        worker_ids[w].push_back(PackFrameId(batch[i].message().payload));
                        batch[i].Ack();
                    }                
                    total_received.fetch_add(n,std::memory_order_release);
                }
            });
        }

        std::vector<std::thread> camera_threads;
        for(std::size_t c= 0;c < kCameras;++c){
            camera_threads.emplace_back([&,c]{
                const std::string key = "cam-" + std::to_string(c);
                for(std::uint32_t seq = 1;seq <= kFramesPerCamera; ++seq){
                    datapipe::Envelope<CameraFrame> env{
                        .key = key,
                        .payload = {.camera_id = static_cast<std::uint32_t>(c),.seq = seq},
                    };
                    assert(cameras[c]->Send(std::move(env)) == datapipe::SendResult::kOk);
                }
            });
        }

        for(auto& t : camera_threads) t.join();
        for(auto& t:worker_threads) t.join();
        for(auto& w:workers) w->Close();
        for(auto& c:cameras)c->Close();

        assert(worker_ids[0].size() + worker_ids[1].size() == kExpectedTotal);
        assert(!worker_ids[0].empty() && !worker_ids[1].empty());

        std::unordered_set<std::uint64_t> set0(worker_ids[0].begin(),worker_ids[0].end());
        std::unordered_set<std::uint64_t> set1(worker_ids[1].begin(),worker_ids[1].end());
        assert(set0.size() == worker_ids[0].size());
        assert(set1.size() == worker_ids[1].size());
        
        for(const auto id:set0){
            assert(!set1.contains(id));
        }

        assert(set0.size() + set1.size() == kExpectedTotal);
    }

    void TestMpmcKeyHashCameraAffinity(){
        constexpr std::size_t kCameras = 3;
        constexpr std::size_t kWorkers = 2;
        constexpr std::uint32_t kFramesPerCamera = 200;
        constexpr std::size_t kExpectedTotal = kCameras*kFramesPerCamera;
        const std::string cam_names[kCameras] = {"cam-a","cam-b","cam-c"};

        std::vector<std::unique_ptr<datapipe::topology::DispatchSender<CameraFrame>>> cameras;
        std::vector<std::unique_ptr<datapipe::topology::MergeReceiver<CameraFrame>>> workers;

        for(std::size_t c = 0;c < kCameras;++c){
            std::vector<std::unique_ptr<datapipe::PipeSender<CameraFrame>>> outputs;
            for(std::size_t w = 0;w < kWorkers;++w){
                const std::string ch = "mpmc_hash/c" + std::to_string(c) + "/w" + std::to_string(w);
                outputs.push_back(datapipe::PipeSender<CameraFrame>::Create(MakeSenderCfg(ch, 64)));
            }
            cameras.push_back(std::make_unique<datapipe::topology::DispatchSender<CameraFrame>>(std::move(outputs),datapipe::topology::RoutingPolicy::kKeyHash));
        }

        for (std::size_t w = 0;w < kWorkers;++w) {
            std::vector<std::unique_ptr<datapipe::PipeReceiver<CameraFrame>>> inputs;
            for(std::size_t c = 0;c < kCameras;++c){
                const std::string ch = "mpmc_hash/c" + std::to_string(c) + "/w" + std::to_string(w);
                inputs.push_back(datapipe::PipeReceiver<CameraFrame>::Create(MakeReceiverCfg(ch, 64)));
            }
            workers.push_back(std::make_unique<datapipe::topology::MergeReceiver<CameraFrame>>(std::move(inputs),datapipe::topology::MergeOptions{.per_input_quota = 8,.wait_slice = std::chrono::milliseconds(1),}));
        }

        std::atomic<std::size_t> total_received{0};
        std::vector<std::vector<std::uint64_t>> worker_ids(kWorkers);

        std::vector<std::thread> worker_threads;
        for(std::size_t w = 0;w < kWorkers;++w){
            worker_threads.emplace_back([&,w]{
                std::vector<datapipe::Delivery<CameraFrame>> batch;
                batch.reserve(32);
                while (true) {
                    batch.clear();
                    const std::size_t n = workers[w]->PollBatch(32,std::chrono::milliseconds(10),batch);
                    if(n == 0){
                        if(total_received.load(std::memory_order_acquire) >= kExpectedTotal){
                            break;
                        }
                        continue;
                    }

                    for(std::size_t i = 0;i < n;++i){
                        const auto& env = batch[i].message();
                        const std::size_t expected_w = static_cast<std::size_t>(datapipe::topology::StableHash64(env.key)%kWorkers);
                        assert(w == expected_w);
                        worker_ids[w].push_back(PackFrameId(env.payload));
                        batch[i].Ack();
                    }
                    total_received.fetch_add(n,std::memory_order_release);
                }
            });
        }

        std::vector<std::thread> camera_threads;
        for(std::size_t c = 0;c< kCameras;++c){
            camera_threads.emplace_back([&,c]{
                for(std::uint32_t seq = 1;seq <= kFramesPerCamera;++seq){
                    datapipe::Envelope<CameraFrame> env{
                        .key = cam_names[c],
                        .payload = {.camera_id = static_cast<std::uint32_t>(c),.seq=seq},
                    };
                    assert(cameras[c]->Send(std::move(env)) == datapipe::SendResult::kOk);
                }
            });
        }

        for(auto& t:camera_threads) t.join();
        for(auto& t:worker_threads) t.join();
        for(auto& w:workers) w->Close();
        for(auto& c:cameras) c->Close();

        std::unordered_set<std::uint64_t> all_ids;
        for(std::size_t w = 0;w < kWorkers;++w){
            for(const auto id:worker_ids[w]){
                assert(all_ids.insert(id).second);
            }
        }
        assert(all_ids.size() == kExpectedTotal);
    }
}

int main(){
    TestMpmcRoundRobinAccounting();
    TestMpmcKeyHashCameraAffinity();
    std::cout << "[PASS] All MPMC topology integration tests passed.\n";
    return 0;
}