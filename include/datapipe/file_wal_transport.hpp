#pragma once

#include "datapipe/config.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include "datapipe/frame_codec.hpp"
#include "datapipe/transport.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <mdspan>
#include <mutex>
#include <ratio>
#include <sstream>
#include <stdatomic.h>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#ifdef _WIN32
#include <io.h>
#else
#include <unistd.h>
#endif

namespace datapipe {

namespace wal_detail {

inline void SyncFile(std::FILE *fp) noexcept {
  if (!fp)
    return;
  std::fflush(fp);
#ifdef _WIN32
  static_cast<void>(_commit(_fileno(fp)));
#else
  static_cast<void>(::fsync(::fileno(fp)));
#endif
}

inline std::filesystem::path SegmentPath(const std::filesystem::path &dir,
                                         std::uint64_t seg_id) {
  std::ostringstream oss;
  oss << "seg-" << std::setw(6) << std::setfill('0') << seg_id << ".wal";
  return dir / oss.str();
}

inline std::filesystem::path CheckpointPath(const std::filesystem::path &dir) {
  return dir / "checkpoint.meta";
}

inline bool ParseSegmentId(const std::string &filename,
                           std::uint64_t &seg_id) noexcept {
  if (filename.size() < 9 || !filename.starts_with("seg-") ||
      !filename.ends_with(".wal")) {
    return false;
  }
  const std::string num_str = filename.substr(4, filename.size() - 8);
  if (num_str.empty())
    return false;
  std::uint64_t val = 0;
  for (const char ch : num_str) {
    if (ch < '0' || ch > '9')
      return false;
    val = val * 10 + static_cast<std::uint64_t>(ch - '0');
  }
  seg_id = val;
  return val;
}

inline std::vector<std::uint64_t>
ListSegments(const std::filesystem::path &dir) {
  std::vector<std::uint64_t> ids;
  if (!std::filesystem::exists(dir))
    return ids;
  for (const auto &entry : std::filesystem::directory_iterator(dir)) {
    if (!entry.is_regular_file())
      continue;
    std::uint64_t id = 0;
    if (ParseSegmentId(entry.path().filename().string(), id)) {
      ids.push_back(id);
    }
  }
  std::sort(ids.begin(), ids.end());
  return ids;
}

inline std::uint64_t ScanValidPrefixBytes(const std::filesystem::path &path) {
  std::FILE *fp = std::fopen(path.string().c_str(), "rb");
  if (!fp)
    return 0;

  std::uint64_t valid_offset = 0;
  ByteBuffer header(kFrameHeaderSize);
  ByteBuffer frame_buf;
  while (true) {
    if (std::fread(header.data(), 1, kFrameHeaderSize, fp) !=
        kFrameHeaderSize) {
      break;
    }
    std::size_t pos = 0;
    std::uint32_t magic = 0;
    std::uint32_t body_len = 0;
    detail::ReadU32LE(header, pos, magic);
    detail::ReadU32LE(header, pos, body_len);
    if (magic != kFrameMagic || body_len > kMaxFrameBodyBytes) {
      break;
    }

    frame_buf.resize(kFrameHeaderSize + body_len);
    std::memcpy(frame_buf.data(), header.data(), kFrameHeaderSize);
    if (body_len > 0 && std::fread(frame_buf.data() + kFrameHeaderSize, 1,
                                   body_len, fp) != body_len) {
      break;
    }

    RawEnvelope dummy;
    std::size_t consumed = 0;
    if (DecodeFrame(frame_buf, dummy, consumed) != FrameDecodeStatus::kOk) {
      break;
    }
    valid_offset += consumed;
  }

  std::fclose(fp);
  return valid_offset;
}

inline void WriteCheckpointAtomic(const std::filesystem::path &dir,
                                  std::uint64_t seg_id, std::uint64_t offset) {
  const auto tmp_path = dir / "checkpoint.meta.tmp";
  const auto dst_path = CheckpointPath(dir);

  std::FILE *fp = std::fopen(tmp_path.string().c_str(), "wb");
  if (!fp) {
    throw DataPipeException(ErrorCode::kIoError,
                            "Failed to open checkpoint tmp file");
  }

  const std::string content =
      std::to_string(seg_id) + " " + std::to_string(offset) + "\n";
  if (std::fwrite(content.data(), 1, content.size(), fp) != content.size()) {
    std::fclose(fp);
    throw DataPipeException(ErrorCode::kIoError,
                            "Failed to write checkpoint tmp file");
  }
  SyncFile(fp);
  std::fclose(fp);

  std::error_code ec;
  std::filesystem::rename(tmp_path, dst_path, ec);
  if (ec) {
    throw DataPipeException(ErrorCode::kIoError,
                            "Failed to atomically rename checkpoint: " +
                                ec.message());
  }
}

inline bool ReadCheckpoint(const std::filesystem::path &dir,
                           std::uint64_t &seg_id, std::uint64_t &offset) {
  const auto path = CheckpointPath(dir);
  std::FILE *fp = std::fopen(path.string().c_str(), "rb");
  if (!fp)
    return false;

  char buf[128]{};
  const std::size_t n = std::fread(buf, 1, sizeof(buf) - 1, fp);
  std::fclose(fp);
  if (n == 0)
    return false;

  std::istringstream iss(std::string(buf, n));
  std::uint64_t s = 0;
  std::uint64_t o = 0;
  if (!(iss >> s >> o) || s == 0)
    return false;
  seg_id = s;
  offset = o;
  return true;
}

} // namespace wal_detail

class FileWalTransportSender final : public ITransportSender {
public:
  explicit FileWalTransportSender(FileWalConfig cfg) : cfg_(std::move(cfg)) {}
  ~FileWalTransportSender() noexcept override { Close(); }

  void Open() override {
    if (cfg_.data_dir.empty() || cfg_.max_segment_bytes == 0) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "FileWalConfig requires non-empty data_dir and "
                              "max_segment_bytes > 0");
    }

    dir_ = cfg_.data_dir;
    std::filesystem::create_directories(dir_);

    const auto segs = wal_detail::ListSegments(dir_);
    current_seg_id_ = segs.empty() ? 1 : segs.back();
    const auto seg_path = wal_detail::SegmentPath(dir_, current_seg_id_);

    if (std::filesystem::exists(seg_path)) {
      const std::uint64_t valid_bytes =
          wal_detail::ScanValidPrefixBytes(seg_path);
      const std::uint64_t file_bytes = std::filesystem::file_size(seg_path);
      if (valid_bytes < file_bytes) {
        std::filesystem::resize_file(seg_path, valid_bytes);
      }
      current_size_ = valid_bytes;
    } else {
      current_size_ = 0;
    }
    OpenCurrentSegment();
  }

  SendResult Send(RawEnvelope msg,
                  std::chrono::milliseconds /*timeout*/) override {
    if (closed_.load(std::memory_order_acquire)) {
      throw DataPipeException(ErrorCode::kClosed,
                              "FileWalTransportSender is closed");
    }

    ByteBuffer frame;
    EncodeFrame(msg, frame);

    std::lock_guard<std::mutex> lock(mu_);
    if (!fp_) {
      throw DataPipeException(ErrorCode::kClosed,
                              "FileWalTransportSender is not open");
    }

    if (current_size_ > 0 &&
        current_size_ + frame.size() > cfg_.max_segment_bytes) {
      if (cfg_.fsync_on_flush) {
        wal_detail::SyncFile(fp_);
      } else {
        std::fflush(fp_);
      }
      std::fclose(fp_);
      fp_ = nullptr;
      ++current_seg_id_;
      current_size_ = 0;
      OpenCurrentSegment();
    }

    if (std::fwrite(frame.data(), 1, frame.size(), fp_) != frame.size()) {
      throw DataPipeException(ErrorCode::kIoError, "Failed to write WAL frame");
    }
    std::fflush(fp_);
    current_size_ += frame.size();
    return SendResult::kOk;
  }

  void Flush(std::chrono::milliseconds /*timeout*/) override {
    std::lock_guard<std::mutex> lock(mu_);
    if (!fp_)
      return;
    if (cfg_.fsync_on_flush) {
      wal_detail::SyncFile(fp_);
    } else {
      std::fflush(fp_);
    }
  }

  void Close() noexcept override {
    if (closed_.exchange(true, std::memory_order_acq_rel))
      return;
    std::lock_guard<std::mutex> lock(mu_);
    if (fp_) {
      if (cfg_.fsync_on_flush) {
        wal_detail::SyncFile(fp_);
      } else {
        std::fflush(fp_);
      }
      std::fclose(fp_);
      fp_ = nullptr;
    }
  }

private:
  void OpenCurrentSegment() {
    const auto path = wal_detail::SegmentPath(dir_, current_seg_id_);
    fp_ = std::fopen(path.string().c_str(), "ab");
    if (!fp_) {
      throw DataPipeException(ErrorCode::kIoError,
                              "Failed to open WAL segment: " + path.string());
    }
  }

  FileWalConfig cfg_;
  std::filesystem::path dir_;
  std::mutex mu_;
  std::FILE *fp_ = nullptr;
  std::uint64_t current_seg_id_ = 1;
  std::uint64_t current_size_ = 0;
  std::atomic_bool closed_{false};
};

class FileWalTransportReceiver final : public ITransportReceiver {

public:
  explicit FileWalTransportReceiver(FileWalConfig cfg) : cfg_(std::move(cfg)) {}
  ~FileWalTransportReceiver() noexcept override { Close(); }

  void Open() override {
    if (cfg_.data_dir.empty()) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "FileWalConfig requires non-empty data_dir");
    }

    dir_ = cfg_.data_dir;
    std::filesystem::create_directories(dir_);

    std::uint64_t ckpt_seg = 1;
    std::uint64_t ckpt_off = 0;
    if (wal_detail::ReadCheckpoint(dir_, ckpt_seg, ckpt_off)) {
      read_seg_id_ = ckpt_seg;
      read_offset_ = ckpt_off;
    } else {
      const auto segs = wal_detail::ListSegments(dir_);
      read_seg_id_ = segs.empty() ? 1 : segs.front();
      read_offset_ = 0;
    }
    committed_seg_id_ = read_seg_id_;
    committed_offset_ = read_offset_;
  }

  std::size_t PollBatch(std::size_t max_count,
                        std::chrono::milliseconds timeout,
                        std::vector<RawEnvelope> &out) override {
    if (closed_.load(std::memory_order_acquire) || max_count == 0)
      return 0;

    const bool infinite = (timeout == std::chrono::milliseconds::max());
    const auto deadline = infinite
                              ? std::chrono::steady_clock::time_point::max()
                              : std::chrono::steady_clock::now() + timeout;

    while (!closed_.load(std::memory_order_acquire)) {
      const std::size_t n = PollOnce(max_count, out);
      if (n > 0 || timeout.count() <= 0) {
        return n;
      }
      if (!infinite && std::chrono::steady_clock::now() >= deadline) {
        return 0;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return 0;
  }

  void Ack(std::uint64_t ack_token) override {
    std::lock_guard<std::mutex> lock(mu_);
    for (auto &entry : inflight_) {
      if (entry.token == ack_token) {
        entry.settled = true;
        break;
      }
    }
    AdvanceCheckpointLocked();
  }

  void Nack(std::uint64_t ack_token, bool requeue) override {
    std::lock_guard<std::mutex> lock(mu_);
    for (auto &entry : inflight_) {
      if (entry.token == ack_token) {
        if (requeue) {
          requeue_buf_.push_front(entry.env);
        } else {
          entry.settled = true;
          AdvanceCheckpointLocked();
        }
      }
      break;
    }
  }

  void Close() noexcept override {
    closed_.store(true, std::memory_order_release);
  }

private:
  struct InflightEntry {
    std::uint64_t token = 0;
    std::uint64_t end_seg_id = 0;
    std::uint64_t end_offset = 0;
    RawEnvelope env;
    bool settled = false;
  };

  std::size_t PollOnce(std::size_t max_count, std::vector<RawEnvelope> &out) {
    std::lock_guard<std::mutex> lock(mu_);
    std::size_t count = 0;

    while (count < max_count && !requeue_buf_.empty()) {
      out.push_back(std::move(requeue_buf_.front()));
      requeue_buf_.pop_front();
      ++count;
    }

    ByteBuffer header(kFrameHeaderSize);
    ByteBuffer frame_buf;
    while (count < max_count) {
      const auto path = wal_detail::SegmentPath(dir_, read_seg_id_);
      if (!std::filesystem::exists(path)) {
        break;
      }

      std::FILE *fp = std::fopen(path.string().c_str(), "rb");
      if (!fp) {
        break;
      }
      if (std::fseek(fp, static_cast<long>(read_offset_), SEEK_SET) != 0) {
        std::fclose(fp);
        break;
      }

      bool rolled = false;
      while (count < max_count) {
        if (std::fread(header.data(), 1, kFrameHeaderSize, fp) !=
            kFrameHeaderSize) {
          break;
        }

        std::size_t pos = 0;
        std::uint32_t magic = 0;
        std::uint32_t body_len = 0;
        detail::ReadU32LE(header, pos, magic);
        detail::ReadU32LE(header, pos, body_len);
        if (magic != kFrameMagic || body_len > kMaxFrameBodyBytes) {
          break;
        }

        frame_buf.resize(kFrameHeaderSize + body_len);
        std::memcpy(frame_buf.data(), header.data(), kFrameHeaderSize);
        if (body_len > 0 && std::fread(frame_buf.data() + kFrameHeaderSize, 1,
                                       body_len, fp) != body_len) {
          break;
        }

        RawEnvelope env;
        std::size_t consumed = 0;
        if (DecodeFrame(frame_buf, env, consumed) != FrameDecodeStatus::kOk) {
          break;
        }

        read_offset_ += consumed;
        const std::uint64_t token = next_token_++;
        env.ack_token = token;

        inflight_.push_back(InflightEntry{
            .token = token,
            .end_seg_id = read_seg_id_,
            .end_offset = read_offset_,
            .env = env,
            .settled = false,
        });
        out.push_back(std::move(env));
        ++count;
      }
      std::fclose(fp);

      if (count < max_count && std::filesystem::exists(wal_detail::SegmentPath(
                                   dir_, read_seg_id_ + 1))) {

        ++read_seg_id_;
        read_offset_ = 0;
        rolled = true;
      }
      if (!rolled) {
        break;
      }
    }
    return count;
  }

  void AdvanceCheckpointLocked() {
    bool advanced = false;
    while (!inflight_.empty() && inflight_.front().settled) {
      committed_seg_id_ = inflight_.front().end_seg_id;
      committed_offset_ = inflight_.front().end_offset;
      inflight_.pop_front();
      advanced = true;
    }
    if (advanced) {
      wal_detail::WriteCheckpointAtomic(dir_, committed_seg_id_,
                                        committed_offset_);
    }
  }

  FileWalConfig cfg_;
  std::filesystem::path dir_;
  std::mutex mu_;
  std::uint64_t read_seg_id_ = 1;
  std::uint64_t read_offset_ = 0;
  std::uint64_t committed_seg_id_ = 1;
  std::uint64_t committed_offset_ = 0;
  std::uint64_t next_token_ = 1;
  std::deque<InflightEntry> inflight_;
  std::deque<RawEnvelope> requeue_buf_;
  std::atomic_bool closed_{false};
};

} // namespace datapipe
