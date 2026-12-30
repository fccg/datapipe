#include "datapipe/config.hpp"
#include "datapipe/detail/deadline.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include "datapipe/transport.hpp"
#include "transport_internal.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#ifdef DATAPIPE_WITH_RDKAFKA
#include <librdkafka/rdkafka.h>
#endif

namespace datapipe {
namespace {

#ifdef DATAPIPE_WITH_RDKAFKA

namespace kafka_detail {
constexpr std::size_t kErrBufBytes = 512;
constexpr int kPollSliceMs = 50;
constexpr std::size_t kReplayBatchSize = 32;
constexpr std::chrono::milliseconds kReplayPollTimeout{0};
constexpr std::int64_t kMicrosPerMilli = 1000;
constexpr int kSyncCommit = 0;

struct ConfDeleter {
  void operator()(rd_kafka_conf_t *p) const noexcept {
    if (p) {
      rd_kafka_conf_destroy(p);
    }
  }
};

struct HandleDeleter {
  void operator()(rd_kafka_t *p) const noexcept {
    if (p) {
      rd_kafka_destroy(p);
    }
  }
};

struct TopicPartListDeleter {
  void operator()(rd_kafka_topic_partition_list_t *p) const noexcept {
    if (p) {
      rd_kafka_topic_partition_list_destroy(p);
    }
  }
};

struct MessageDeleter {
  void operator()(rd_kafka_message_t *p) const noexcept {
    if (p) {
      rd_kafka_message_destroy(p);
    }
  }
};

struct HeadersDeleter {
  void operator()(rd_kafka_headers_t *p) const noexcept {
    if (p) {
      rd_kafka_headers_destroy(p);
    }
  }
};

using UniqueConf = std::unique_ptr<rd_kafka_conf_t, ConfDeleter>;
using UniqueHandle = std::unique_ptr<rd_kafka_t, HandleDeleter>;
using UniqueTopicPartList =
    std::unique_ptr<rd_kafka_topic_partition_list_t, TopicPartListDeleter>;
using UniqueMessage = std::unique_ptr<rd_kafka_message_t, MessageDeleter>;
using UniqueHeaders = std::unique_ptr<rd_kafka_headers_t, HeadersDeleter>;

void SetConfOrThrow(rd_kafka_conf_t *conf, const char *key, const char *val) {
  std::array<char, kErrBufBytes> errstr{};
  if (rd_kafka_conf_set(conf, key, val, errstr.data(), errstr.size()) !=
      RD_KAFKA_CONF_OK) {
    throw DataPipeException(ErrorCode::kInvalidConfig,
                            std::string("librdkafka conf error [") + key +
                                "]: " + errstr.data());
  }
}

struct DeliveryState {
  std::atomic_bool done{false};
  std::atomic<rd_kafka_resp_err_t> err{RD_KAFKA_RESP_ERR_NO_ERROR};
  std::atomic_int refs{2};
};

using PendingDeliveries = std::unordered_set<DeliveryState *>;

void ReleaseDeliveryState(DeliveryState *state) noexcept {
  if (state && state->refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    delete state;
  }
}

void OnDeliveryReport(rd_kafka_t * /*rk*/, const rd_kafka_message_t *msg,
                      void *opaque) noexcept {

  auto *state = static_cast<DeliveryState *>(msg->_private);

  auto &pending = *static_cast<PendingDeliveries *>(opaque);

  if (!state || pending.erase(state) == 0) {
    return;
  }

  state->err.store(msg->err, std::memory_order_release);

  state->done.store(true, std::memory_order_release);

  ReleaseDeliveryState(state);
}

UniqueHeaders BuildRdHeaders(const HeaderList &headers) {
  if (headers.empty()) {
    return nullptr;
  }
  UniqueHeaders hdrs(rd_kafka_headers_new(headers.size()));
  for (const auto &[k, v] : headers) {
    rd_kafka_header_add(hdrs.get(), k.data(),
                        static_cast<std::ptrdiff_t>(k.size()), v.data(),
                        static_cast<std::ptrdiff_t>(v.size()));
  }
  return hdrs;
}

HeaderList ExtractRdHeaders(const rd_kafka_message_t *msg) {
  HeaderList out;
  rd_kafka_headers_t *hdrs = nullptr;
  if (rd_kafka_message_headers(msg, &hdrs) != RD_KAFKA_RESP_ERR_NO_ERROR ||
      !hdrs) {
    return out;
  }
  const std::size_t cnt = rd_kafka_header_cnt(hdrs);
  out.reserve(cnt);
  for (std::size_t i = 0; i < cnt; ++i) {
    const char *name = nullptr;
    const void *val = nullptr;
    std::size_t val_size = 0;
    if (rd_kafka_header_get_all(hdrs, i, &name, &val, &val_size) ==
            RD_KAFKA_RESP_ERR_NO_ERROR &&
        name) {
      std::string v_str;
      if (val && val_size > 0) {
        v_str.assign(static_cast<const char *>(val), val_size);
      }
      out.emplace_back(name, std::move(v_str));
    }
  }
  return out;
}

} // namespace kafka_detail

class KafkaTransportSender final : public ITransportSender {
public:
  explicit KafkaTransportSender(KafkaConfig cfg) : cfg_(std::move(cfg)) {}
  ~KafkaTransportSender() noexcept override { Close(); }

  void Open() override {
    if (cfg_.brokers.empty() || cfg_.topic.empty()) {
      throw DataPipeException(
          ErrorCode::kInvalidConfig,
          "KafkaConfig requires non-empty brokers and topic");
    }
    if (cfg_.enable_file_dlq && cfg_.dlq_dir.empty()) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "KafkaConfig::dlq_dir must not be empty when "
                              "enable_file_dlq is true");
    }

    kafka_detail::UniqueConf conf(rd_kafka_conf_new());
    kafka_detail::SetConfOrThrow(conf.get(), "bootstrap.servers",
                                 cfg_.brokers.c_str());
    kafka_detail::SetConfOrThrow(conf.get(), "enable.idempotence",
                                 cfg_.enable_idempotence ? "true" : "false");
    const std::string timeout_str =
        std::to_string(std::max<std::int64_t>(1, cfg_.produce_timeout.count()));
    kafka_detail::SetConfOrThrow(conf.get(), "message.timeout.ms",
                                 timeout_str.c_str());
    rd_kafka_conf_set_opaque(conf.get(), &pending_);
    rd_kafka_conf_set_dr_msg_cb(conf.get(), &kafka_detail::OnDeliveryReport);

    std::array<char, kafka_detail::kErrBufBytes> errstr{};
    kafka_detail::UniqueHandle handle(rd_kafka_new(
        RD_KAFKA_PRODUCER, conf.get(), errstr.data(), errstr.size()));
    if (!handle) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              std::string("rd_kafka_new(PRODUCER) failed: ") +
                                  errstr.data());
    }
    conf.release(); // rd_kafka_new 成功时接管 conf 所有权
    rk_ = std::move(handle);

    if (cfg_.enable_file_dlq) {
      dlq_writer_ = detail::CreateFileWalSender(FileWalConfig{
          .data_dir = cfg_.dlq_dir,
          .max_segment_bytes = cfg_.dlq_max_segment_bytes,
          .fsync_on_flush = false,
      });
      dlq_writer_->Open();
    }
  }

  SendResult Send(RawEnvelope env, std::chrono::milliseconds timeout) override {
    if (closed_.load(std::memory_order_acquire)) {
      throw DataPipeException(ErrorCode::kClosed,
                              "KafkaTransportSender is closed");
    }

    std::lock_guard<std::mutex> lock(mu_);
    if (!rk_) {
      throw DataPipeException(ErrorCode::kClosed,
                              "KafkaTransportSender is not open");
    }

    const auto effective_timeout = (timeout == std::chrono::milliseconds::max())
                                       ? cfg_.produce_timeout
                                       : timeout;
    rd_kafka_resp_err_t err = RD_KAFKA_RESP_ERR_NO_ERROR;
    if (ProduceSyncLocked(env, effective_timeout, err)) {
      return SendResult::kOk;
    }

    // 真实 Broker 写入失败或超时：若开启 File WAL DLQ 则自动落盘兜底
    if (cfg_.enable_file_dlq && dlq_writer_) {
      dlq_writer_->Send(std::move(env), effective_timeout);
      dlq_writer_->Flush(effective_timeout);
      has_pending_dlq_ = true;
      return SendResult::kOk;
    }

    throw DataPipeException(ErrorCode::kTransportIoError,
                            std::string("Kafka produce failed: ") +
                                rd_kafka_err2str(err));
  }

  void Flush(std::chrono::milliseconds timeout) override {
    std::lock_guard<std::mutex> lock(mu_);
    if (rk_) {
      const int ms =
          static_cast<int>(std::max<std::int64_t>(0, timeout.count()));
      rd_kafka_flush(rk_.get(), ms);
    }
    if (cfg_.enable_file_dlq && dlq_writer_) {
      dlq_writer_->Flush(timeout);
      if (has_pending_dlq_) {
        ReplayDlqLocked(timeout);
      }
    }
  }

  void Close() noexcept override {
    closed_.store(true, std::memory_order_release);

    std::lock_guard<std::mutex> lock(mu_);

    if (rk_) {
      auto *rk = rk_.get();

      constexpr int kFlushMs = 2000;
      constexpr int kDrainMs = 1000;

      // 第一阶段：等待正常投递完成
      if (rd_kafka_flush(rk, kFlushMs) != RD_KAFKA_RESP_ERR_NO_ERROR) {

        // 第二阶段：放弃尚未完成的投递
        const auto purge = rd_kafka_purge(rk, RD_KAFKA_PURGE_F_QUEUE |
                                                  RD_KAFKA_PURGE_F_INFLIGHT);

        // 第三阶段：处理 purge 产生的失败回调
        const auto drain = rd_kafka_flush(rk, kDrainMs);

        if (purge != RD_KAFKA_RESP_ERR_NO_ERROR ||
            drain != RD_KAFKA_RESP_ERR_NO_ERROR) {
          std::fprintf(stderr, "Kafka close purge=%s drain=%s pending=%zu\n",
                       rd_kafka_err2name(purge), rd_kafka_err2name(drain),
                       pending_.size());
        }
      }

      // 第四阶段：销毁 Handle，等待内部线程退出
      rk_.reset();

      // 第五阶段：兜底释放未执行回调持有的引用
      for (auto *state : pending_) {
        kafka_detail::ReleaseDeliveryState(state);
      }

      pending_.clear();
    }

    if (dlq_writer_) {
      dlq_writer_->Close();
      dlq_writer_.reset();
    }
  }

private:
  bool ProduceSyncLocked(const RawEnvelope &env,
                         std::chrono::milliseconds timeout,
                         rd_kafka_resp_err_t &out_err) {
    auto hdrs = kafka_detail::BuildRdHeaders(env.headers);

    auto guard = std::make_unique<kafka_detail::DeliveryState>();

    pending_.insert(guard.get());

    auto *state = guard.release();

    const void *payload_ptr =
        (env.payload && !env.payload->empty()) ? env.payload->data() : nullptr;
    const std::size_t payload_len = env.payload ? env.payload->size() : 0;
    const void *key_ptr = env.key.empty() ? nullptr : env.key.data();
    const std::size_t key_len = env.key.size();

    rd_kafka_resp_err_t enq_err = RD_KAFKA_RESP_ERR_NO_ERROR;
    if (hdrs) {
      enq_err = rd_kafka_producev(
          rk_.get(), RD_KAFKA_V_TOPIC(cfg_.topic.c_str()),
          RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
          RD_KAFKA_V_VALUE(const_cast<void *>(payload_ptr), payload_len),
          RD_KAFKA_V_KEY(key_ptr, key_len),
          RD_KAFKA_V_TIMESTAMP(env.timestamp_us /
                               kafka_detail::kMicrosPerMilli),
          RD_KAFKA_V_HEADERS(hdrs.get()), RD_KAFKA_V_OPAQUE(state),
          RD_KAFKA_V_END);
    } else {
      enq_err = rd_kafka_producev(
          rk_.get(), RD_KAFKA_V_TOPIC(cfg_.topic.c_str()),
          RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
          RD_KAFKA_V_VALUE(const_cast<void *>(payload_ptr), payload_len),
          RD_KAFKA_V_KEY(key_ptr, key_len),
          RD_KAFKA_V_TIMESTAMP(env.timestamp_us /
                               kafka_detail::kMicrosPerMilli),
          RD_KAFKA_V_OPAQUE(state), RD_KAFKA_V_END);
    }

    if (enq_err != RD_KAFKA_RESP_ERR_NO_ERROR) {
      pending_.erase(state);
      // producev 失败：回调不会触发，两份引用计数都要释放
      kafka_detail::ReleaseDeliveryState(state);
      kafka_detail::ReleaseDeliveryState(state);
      out_err = enq_err;
      return false;
    }
    hdrs.release(); // producev 成功时 librdkafka 接管 hdrs 所有权

    const auto deadline = detail::Deadline::FromTimeout(timeout);
    while (!state->done.load(std::memory_order_acquire)) {
      if (closed_.load(std::memory_order_acquire) || deadline.IsExpired()) {
        kafka_detail::ReleaseDeliveryState(state);
        out_err = RD_KAFKA_RESP_ERR__TIMED_OUT;
        return false;
      }
      const int slice = static_cast<int>(std::min<std::int64_t>(
          kafka_detail::kPollSliceMs,
          std::max<std::int64_t>(1, deadline.Remaining().count())));
      rd_kafka_poll(rk_.get(), slice);
    }

    out_err = state->err.load(std::memory_order_acquire);
    kafka_detail::ReleaseDeliveryState(state);
    return out_err == RD_KAFKA_RESP_ERR_NO_ERROR;
  }

  void ReplayDlqLocked(std::chrono::milliseconds timeout) {
    auto dlq_reader = detail::CreateFileWalReceiver(FileWalConfig{
        .data_dir = cfg_.dlq_dir,
        .max_segment_bytes = cfg_.dlq_max_segment_bytes,
    });
    dlq_reader->Open();

    std::vector<RawEnvelope> batch;
    batch.reserve(kafka_detail::kReplayBatchSize);

    while (true) {
      batch.clear();
      const std::size_t n =
          dlq_reader->PollBatch(kafka_detail::kReplayBatchSize,
                                kafka_detail::kReplayPollTimeout, batch);
      if (n == 0) {
        has_pending_dlq_ = false;
        break;
      }

      for (std::size_t i = 0; i < n; ++i) {
        const std::uint64_t wal_token = batch[i].ack_token;
        rd_kafka_resp_err_t err = RD_KAFKA_RESP_ERR_NO_ERROR;
        if (ProduceSyncLocked(batch[i], timeout, err)) {
          dlq_reader->Ack(wal_token);
        } else {
          dlq_reader->Nack(wal_token, true);
          dlq_reader->Close();
          return;
        }
      }
    }
    dlq_reader->Close();
  }
  KafkaConfig cfg_;
  std::mutex mu_;
  kafka_detail::PendingDeliveries pending_;
  kafka_detail::UniqueHandle rk_;
  std::unique_ptr<ITransportSender> dlq_writer_;
  bool has_pending_dlq_ = false;
  std::atomic_bool closed_{false};
};

class KafkaTransportReceiver final : public ITransportReceiver {
public:
  explicit KafkaTransportReceiver(KafkaConfig cfg) : cfg_(std::move(cfg)) {}
  ~KafkaTransportReceiver() noexcept override { Close(); }

  void Open() override {
    if (cfg_.brokers.empty() || cfg_.topic.empty() || cfg_.group_id.empty()) {
      throw DataPipeException(
          ErrorCode::kInvalidConfig,
          "KafkaConfig requires non-empty brokers, topic, and group_id");
    }

    kafka_detail::UniqueConf conf(rd_kafka_conf_new());
    kafka_detail::SetConfOrThrow(conf.get(), "bootstrap.servers",
                                 cfg_.brokers.c_str());
    kafka_detail::SetConfOrThrow(conf.get(), "group.id", cfg_.group_id.c_str());
    kafka_detail::SetConfOrThrow(conf.get(), "enable.auto.commit", "false");
    kafka_detail::SetConfOrThrow(conf.get(), "auto.offset.reset", "earliest");

    std::array<char, kafka_detail::kErrBufBytes> errstr{};
    kafka_detail::UniqueHandle handle(rd_kafka_new(
        RD_KAFKA_CONSUMER, conf.get(), errstr.data(), errstr.size()));
    if (!handle) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              std::string("rd_kafka_new(CONSUMER) failed: ") +
                                  errstr.data());
    }
    conf.release();

    rd_kafka_poll_set_consumer(handle.get());

    kafka_detail::UniqueTopicPartList topics(
        rd_kafka_topic_partition_list_new(1));
    rd_kafka_topic_partition_list_add(topics.get(), cfg_.topic.c_str(),
                                      RD_KAFKA_PARTITION_UA);
    const rd_kafka_resp_err_t sub_err =
        rd_kafka_subscribe(handle.get(), topics.get());
    if (sub_err != RD_KAFKA_RESP_ERR_NO_ERROR) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              std::string("rd_kafka_subscribe failed: ") +
                                  rd_kafka_err2str(sub_err));
    }

    rk_ = std::move(handle);
  }

  std::size_t PollBatch(std::size_t max_count,
                        std::chrono::milliseconds timeout,
                        std::vector<RawEnvelope> &out) override {
    if (closed_.load(std::memory_order_acquire) || max_count == 0) {
      return 0;
    }

    std::size_t total = 0;
    {
      std::lock_guard<std::mutex> lock(mu_);
      while (total < max_count && !requeue_buf_.empty()) {
        out.push_back(std::move(requeue_buf_.front()));
        requeue_buf_.pop_front();
        ++total;
      }
      if (total >= max_count || !rk_) {
        return total;
      }
    }

    const auto deadline = detail::Deadline::FromTimeout(timeout);
    while (total < max_count && !closed_.load(std::memory_order_acquire)) {
      int poll_ms = 0;
      if (total == 0 && timeout.count() > 0) {
        if (deadline.IsInfinite()) {
          poll_ms = kafka_detail::kPollSliceMs;
        } else {
          const auto rem = deadline.Remaining().count();
          if (rem <= 0) {
            break;
          }
          poll_ms = static_cast<int>(
              std::min<std::int64_t>(kafka_detail::kPollSliceMs, rem));
        }
      }

      kafka_detail::UniqueMessage msg(
          rd_kafka_consumer_poll(rk_.get(), poll_ms));
      if (!msg) {
        if (total > 0 || timeout.count() <= 0 || deadline.IsExpired()) {
          break;
        }
        continue;
      }

      if (msg->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        if (msg->err == RD_KAFKA_RESP_ERR__PARTITION_EOF ||
            msg->err == RD_KAFKA_RESP_ERR__TIMED_OUT) {
          if (total > 0 || timeout.count() <= 0 || deadline.IsExpired()) {
            break;
          }
          continue;
        }
        throw DataPipeException(ErrorCode::kTransportIoError,
                                std::string("Kafka consumer error: ") +
                                    rd_kafka_message_errstr(msg.get()));
      }

      RawEnvelope env;
      if (msg->key && msg->key_len > 0) {
        env.key.assign(static_cast<const char *>(msg->key), msg->key_len);
      }
      rd_kafka_timestamp_type_t ts_type = RD_KAFKA_TIMESTAMP_NOT_AVAILABLE;
      const std::int64_t ts_ms =
          rd_kafka_message_timestamp(msg.get(), &ts_type);
      if (ts_type != RD_KAFKA_TIMESTAMP_NOT_AVAILABLE && ts_ms >= 0) {
        env.timestamp_us = ts_ms * kafka_detail::kMicrosPerMilli;
      }
      env.headers = kafka_detail::ExtractRdHeaders(msg.get());

      auto payload = std::make_shared<ByteBuffer>(msg->len);
      if (msg->len > 0 && msg->payload) {
        std::memcpy(payload->data(), msg->payload, msg->len);
      }
      env.payload = std::move(payload);

      {
        std::lock_guard<std::mutex> lock(mu_);
        const std::uint64_t token = next_token_++;
        env.ack_token = token;
        const std::int32_t part = msg->partition;
        inflight_by_part_[part].push_back(InflightEntry{
            .token = token,
            .offset = msg->offset,
            .env = env,
            .settled = false,
        });
        token_to_part_[token] = part;
      }

      out.push_back(std::move(env));
      ++total;
    }

    return total;
  }

  void Ack(std::uint64_t ack_token) override {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = token_to_part_.find(ack_token);
    if (it == token_to_part_.end()) {
      return;
    }
    const std::int32_t part = it->second;
    token_to_part_.erase(it);

    for (auto &entry : inflight_by_part_[part]) {
      if (entry.token == ack_token) {
        entry.settled = true;
        break;
      }
    }
    CommitContiguousPartitionOffsetLocked(part);
  }

  void Nack(std::uint64_t ack_token, bool requeue) override {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = token_to_part_.find(ack_token);
    if (it == token_to_part_.end()) {
      return;
    }
    const std::int32_t part = it->second;

    for (auto &entry : inflight_by_part_[part]) {
      if (entry.token == ack_token) {
        if (requeue) {
          requeue_buf_.push_front(entry.env);
        } else {
          token_to_part_.erase(it);
          entry.settled = true;
          CommitContiguousPartitionOffsetLocked(part);
        }
        break;
      }
    }
  }

  void Close() noexcept override {
    if (closed_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    std::lock_guard<std::mutex> lock(mu_);
    if (rk_) {
      rd_kafka_consumer_close(rk_.get());
      rk_.reset();
    }
  }

private:
  struct InflightEntry {
    std::uint64_t token = 0;
    std::int64_t offset = 0;
    RawEnvelope env;
    bool settled = false;
  };

  void CommitContiguousPartitionOffsetLocked(std::int32_t part) {
    auto &q = inflight_by_part_[part];
    bool advanced = false;
    std::int64_t next_offset = 0;
    while (!q.empty() && q.front().settled) {
      next_offset = q.front().offset + 1;
      q.pop_front();
      advanced = true;
    }
    if (!advanced || !rk_) {
      return;
    }

    kafka_detail::UniqueTopicPartList tpl(rd_kafka_topic_partition_list_new(1));
    auto *tp =
        rd_kafka_topic_partition_list_add(tpl.get(), cfg_.topic.c_str(), part);
    tp->offset = next_offset;
    static_cast<void>(
        rd_kafka_commit(rk_.get(), tpl.get(), kafka_detail::kSyncCommit));
  }

  KafkaConfig cfg_;
  std::mutex mu_;
  kafka_detail::UniqueHandle rk_;
  std::uint64_t next_token_ = 1;
  std::unordered_map<std::int32_t, std::deque<InflightEntry>> inflight_by_part_;
  std::unordered_map<std::uint64_t, std::int32_t> token_to_part_;
  std::deque<RawEnvelope> requeue_buf_;
  std::atomic_bool closed_{false};
};
#else

class KafkaTransportSender final : public ITransportSender {
public:
  explicit KafkaTransportSender(KafkaConfig /*cfg*/) {}
  void Open() override {
    throw DataPipeException(
        ErrorCode::kInvalidConfig,
        "KafkaTransport requires compiling with -DDATAPIPE_WITH_RDKAFKA");
  }
  SendResult Send(RawEnvelope /*env*/,
                  std::chrono::milliseconds /*timeout*/) override {
    throw DataPipeException(ErrorCode::kInvalidConfig,
                            "KafkaTransport not enabled in this build");
  }
  void Flush(std::chrono::milliseconds /*timeout*/) override {}
  void Close() noexcept override {}
};

class KafkaTransportReceiver final : public ITransportReceiver {
public:
  explicit KafkaTransportReceiver(KafkaConfig /*cfg*/) {}
  void Open() override {
    throw DataPipeException(
        ErrorCode::kInvalidConfig,
        "KafkaTransport requires compiling with -DDATAPIPE_WITH_RDKAFKA");
  }
  std::size_t PollBatch(std::size_t /*max_count*/,
                        std::chrono::milliseconds /*timeout*/,
                        std::vector<RawEnvelope> & /*out*/) override {
    return 0;
  }
  void Ack(std::uint64_t /*ack_token*/) override {}
  void Nack(std::uint64_t /*ack_token*/, bool /*requeue*/) override {}
  void Close() noexcept override {}
};
#endif
} // namespace

namespace detail {
std::unique_ptr<ITransportSender> CreateKafkaSender(const KafkaConfig &cfg) {
  return std::make_unique<KafkaTransportSender>(cfg);
}

std::unique_ptr<ITransportReceiver>
CreateKafkaReceiver(const KafkaConfig &cfg) {
  return std::make_unique<KafkaTransportReceiver>(cfg);
}

} // namespace detail
} // namespace datapipe