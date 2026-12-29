
#include "datapipe/delivery.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include <iostream>

#include <cassert>
#include <cstdint>
#include <stdexcept>
#include <utility>
namespace {

struct FeatureFrame {
  std::uint64_t trace_id;
  float score;
  std::int32_t dim;
};

static_assert(
    datapipe::Codec<datapipe::TrivialCodec<FeatureFrame>, FeatureFrame>);

void TestTrivialCodecAndCorruptFrame() {
  FeatureFrame in{.trace_id = 42, .score = 0.985f, .dim = 256};
  datapipe::ByteBuffer buf;
  datapipe::TrivialCodec<FeatureFrame>::Encode(in, buf);
  assert(buf.size() == sizeof(FeatureFrame));

  FeatureFrame out{};
  datapipe::TrivialCodec<FeatureFrame>::Decode(buf, out);
  assert(out.trace_id == 42 && out.dim == 256 && out.score == 0.985f);

  bool caught = false;
  try {
    datapipe::TrivialCodec<FeatureFrame>::Decode(
        std::span<const std::byte>(buf.data(), buf.size() - 1), out);
  } catch (const datapipe::DataPipeException &ex) {
    caught = (ex.Code() == datapipe::ErrorCode::kCodecError);
  }
  assert(caught);
}

void TestDeliveryAckIdempotencyAndMove() {
  int ack_calls = 0;
  int nack_calls = 0;

  datapipe::Envelope<FeatureFrame> env{
      .key = "cam-01",
      .timestamp_us = 1000,
      .headers = {{"trace_id", "abc_123"}},
      .payload = {.trace_id = 7, .score = 0.9f, .dim = 256},
  };

  {
    datapipe::Delivery<FeatureFrame> d1(std::move(env),
                                        [&](bool ack, bool /*requeue*/) {
                                          if (ack) {
                                            ++ack_calls;
                                          } else {
                                            ++nack_calls;
                                          }
                                        });
    datapipe::Delivery<FeatureFrame> d2 = std::move(d1);
    assert(d1.IsSettled());
    assert(!d2.IsSettled());
    assert(d2.Message().key == "cam-01");

    d2.Ack();
    d2.Ack();
    d2.Nack(true);
    assert(d2.IsSettled());
  }
  assert(ack_calls == 1);
  assert(nack_calls == 0);
}

void TestDeliveryRaiiFallbackAndNoexceptGuard() {
  int nack_calls = 0;
  bool last_request = false;

  {
    datapipe::Envelope<int> env{.key = "k1", .timestamp_us = 1, .payload = 99};
    datapipe::Delivery<int> d(std::move(env), [&](bool ack, bool requeue) {
      assert(!ack);
      ++nack_calls;
      last_request = requeue;
    });
    assert(d.Message().payload == 99);
  }

  assert(nack_calls == 1 && last_request);

  {
    datapipe::Envelope<int> env{.key = "k2", .timestamp_us = 2, .payload = 100};
    datapipe::Delivery<int> d(std::move(env), [](bool, bool) {
      throw std::runtime_error("simulated transport failure on nack");
    });
  }
}

} // namespace

int main() {
  TestTrivialCodecAndCorruptFrame();
  TestDeliveryAckIdempotencyAndMove();
  TestDeliveryRaiiFallbackAndNoexceptGuard();
  std::cout << "[PASS] All core types & Delivery tests passed.\n";
  return 0;
}