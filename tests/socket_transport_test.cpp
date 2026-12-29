#include "datapipe/config.hpp"
#include "datapipe/delivery.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include "datapipe/pipe_receiver.hpp"
#include "datapipe/pipe_sender.hpp"
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iterator>
#include <string>
#include <thread>
#include <vector>
#include <winnt.h>





namespace {
    using namespace datapipe;


    struct TelemetryPacket{
        std::uint64_t seq = 0;
        std::int64_t value = 0;
    };

    void TestTcpStickyPacketsAndRoundTrip(){
        constexpr int kTotal = 200;

        const NativeSocketConfig cfg{
            .protocol = SocketProtocol::kTcp,
            .endpoint = "127.0.0.1:19101",
            .require_app_ack = false,
        };


        auto receiver = PipeReceiver<TelemetryPacket,TrivialCodec<TelemetryPacket>>::Create(ReceiverConfig{.transport = cfg});

        std::jthread producer([&]{
            auto sender = PipeSender<TelemetryPacket,TrivialCodec<TelemetryPacket>>::Create(SenderConfig{.common = {},.transport=cfg});
            for(int i = 1;i <= kTotal;++i){
                const auto res = sender->Send(Envelope<TelemetryPacket>{
                    .key = "cam-" + std::to_string(i%4),
                    .timestamp_us = i*100,
                    .payload = TelemetryPacket{static_cast<std::uint64_t>(i),i*10},
                });
                assert(res == SendResult::kOk);
            }
            sender->Close();
        });

        std::vector<Delivery<TelemetryPacket>> batch;
        int received = 0;
        while (received < kTotal) {
            batch.clear();
            const std::size_t n = receiver->PollBatch(7,std::chrono::milliseconds(500),batch);
            assert(n > 0);
            for(std::size_t i = 0;i < n;++i){
                ++received;
                assert(batch[i].Message().payload.seq == static_cast<std::uint64_t>(received));
                assert(batch[i].Message().payload.value == received*10);
                batch[i].Ack();
            }
        }
        assert(received == kTotal);
        receiver->Close();
    }

    void TestTcpAppAck(){
        constexpr int kTotal = 20;

        const NativeSocketConfig cfg{
            .protocol = SocketProtocol::kTcp,
            .endpoint = "127.0.0.1:18012",
            .require_app_ack = true,
        };

        auto receiver = PipeReceiver<TelemetryPacket,TrivialCodec<TelemetryPacket>>::Create(ReceiverConfig{.transport = cfg});

        std::atomic_int acked_on_sender{0};
        std::jthread producer([&]{
            auto sender = PipeSender<TelemetryPacket,TrivialCodec<TelemetryPacket>>::Create(SenderConfig{.common = {},.transport = cfg});
            for(int i = 1;i <= kTotal;++i){
                const auto res = sender->Send(Envelope<TelemetryPacket>{.key = "alert",.payload = TelemetryPacket{static_cast<std::uint64_t>(i),i*5},},std::chrono::milliseconds(1000));
                assert(res == SendResult::kOk);
                acked_on_sender.fetch_add(1,std::memory_order_relaxed);
            }
            sender->Close();
        });

        std::vector<Delivery<TelemetryPacket>> batch;
        for(int i= 1;i <= kTotal;++i){
            batch.clear();
            const std::size_t n = receiver->PollBatch(1,std::chrono::milliseconds(1000),batch);
            assert(n == 1);
            assert(batch[0].Message().payload.seq == static_cast<std::uint64_t>(i));
            batch[0].Ack();
        }

        producer.join();
        assert(acked_on_sender.load(std::memory_order_relaxed) == kTotal);
        receiver->Close();
    }

    void TestUdpRoundTrip(){
        constexpr int kTotal = 30;
        const NativeSocketConfig cfg{
            .protocol = SocketProtocol::kUdp,
            .endpoint = "127.0.0.1:19103",
            .require_app_ack =false,
        };

        auto receiver = PipeReceiver<TelemetryPacket,TrivialCodec<TelemetryPacket>>::Create(ReceiverConfig{.transport = cfg});
        auto sender = PipeSender<TelemetryPacket,TrivialCodec<TelemetryPacket>>::Create(SenderConfig{.common = {},.transport = cfg});

        for(int i = 1;i <= kTotal;++i){
            assert(sender->Send(Envelope<TelemetryPacket>{
                .key = "mcu",
                .payload = TelemetryPacket{static_cast<std::uint64_t>(i),i*3},
            }) == SendResult::kOk);
        }

        std::vector<Delivery<TelemetryPacket>> batch;
        int received = 0;
        while (received < kTotal) {
            batch.clear();
            const std::size_t n = receiver->PollBatch(16,std::chrono::milliseconds(500),batch);
            assert(n > 0);
            for(std::size_t i = 0;i < n;++i){
                ++received;
                assert(batch[i].Message().payload.seq == static_cast<std::uint64_t>(received));
                batch[i].Ack();
            }
        }

        assert(received == kTotal);
        sender->Close();
        receiver->Close();
    }

    #ifndef _WIN32
    void TestUdsRoundTrip(){
        const auto sock_path = std::filesystem::absolute("build") / "datapipe_uds.sock";
        std::filesystem::create_directories(sock_path.parent_path());

        const NativeSocketConfig cfg{
            .protocol = SocketProtocol::kUds,
            .endpoint = sock_path.string(),
            .require_app_ack = true,
        };

        auto receiver = PipeReceiver<TelemetryPacket,TrivialCodec<TelemetryPacket>>::Create(ReceiverConfig{.transport = cfg});
        
        std::jthread producer([&]{
            auto sender = PipeSender<TelemetryPacket,TrivialCodec<TelemetryPacket>>::Create(SenderConfig{.common = {},.transport = cfg});
            for(int i =1;i <= 15;++i){
                assert(sender->Send(Envelope<TelemetryPacket>{
                    .key = "uds",
                    .payload = TelemetryPacket{static_cast<std::uint64_t>(i),i*7},
                }) == SendResult::kOk);
            }
            sender->Close();
        });

        std::vector<Delivery<TelemetryPacket>> batch;
        for(int i =1;i <= 15;++i){
            batch.clear();
            const std::size_t n = receiver->PollBatch(1,std::chrono::milliseconds(1000),batch);
            assert(n == 1);
            assert(batch[0].Message().payload.seq == static_cast<std::uint64_t>(i));
            batch[0].Ack();
        }
        producer.join();
        receiver->Close();
    }
    #endif
} // namespace


int main(){
    TestTcpStickyPacketsAndRoundTrip();
    TestTcpAppAck();
    TestUdpRoundTrip();
    #ifndef  _WIN32
    TestUdsRoundTrip();
    #endif
    std::cout << "[PASS] All Native Socket transport tests passed.\n";
    return 0;
}
