#include "datapipe/config.hpp"
#include "datapipe/detail/deadline.hpp"
#include "datapipe/envelope.hpp"
#include "datapipe/error.hpp"
#include "datapipe/frame_codec.hpp"
#include "datapipe/transport.hpp"
#include "transport_internal.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <cerrno>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#endif

namespace datapipe {

namespace {

namespace socket_detail {
#ifdef _WIN32
using SocketHandle = SOCKET;
inline constexpr SocketHandle kInvalidSocket = INVALID_SOCKET;
#else
using SocketHandle = int;
inline constexpr SocketHandle kInvalidSocket = -1;
#endif

inline constexpr int kListenBacklog = 16;
inline constexpr std::chrono::milliseconds kPollSlice{20};
inline constexpr std::chrono::milliseconds kConnectRetrySleep{10};
inline constexpr std::size_t kMaxUdpDatagramBytes = 65507;
inline constexpr std::size_t kReadChunkBytes = 64 * 1024;
inline constexpr std::size_t kCompactMinOffset = 64 * 1024;
inline constexpr std::uint32_t kAckFrameMagic = 0x44504131U;
inline constexpr std::size_t kAckFrameBytes =
    sizeof(std::uint32_t) + sizeof(std::uint64_t);
inline constexpr std::uint32_t kMaxPortNumber = 65535;
inline constexpr char kPortSeparator = ':';

inline void EnsureNetworkInitialized() {
#ifdef _WIN32
  struct WsaGuard {
    WsaGuard() {
      WSADATA wsa{};
      if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        throw DataPipeException(ErrorCode::kTransportIoError,
                                "WSAStartup failed");
      }
    }
    ~WsaGuard() { WSACleanup(); }
  };
  static WsaGuard guard;
#endif
}

inline void CloseSocketRaw(SocketHandle s) noexcept {
  if (s == kInvalidSocket) {
    return;
  }
#ifdef _WIN32
  ::closesocket(s);
#else
  ::close(s);
#endif
}

class UniqueSocket {
public:
  UniqueSocket() noexcept = default;
  explicit UniqueSocket(SocketHandle fd) noexcept : fd_(fd) {}
  ~UniqueSocket() noexcept { Reset(); }

  UniqueSocket(const UniqueSocket &) = delete;
  UniqueSocket &operator=(const UniqueSocket &) = delete;

  UniqueSocket(UniqueSocket &&other) noexcept
      : fd_(std::exchange(other.fd_, kInvalidSocket)) {}

  UniqueSocket &operator=(UniqueSocket &&other) noexcept {
    if (this != &other) {
      Reset();
      fd_ = std::exchange(other.fd_, kInvalidSocket);
    }
    return *this;
  }

  [[nodiscard]] bool Valid() const noexcept { return fd_ != kInvalidSocket; }
  [[nodiscard]] SocketHandle Get() const noexcept { return fd_; }

  void Reset(SocketHandle next = kInvalidSocket) noexcept {
    if (fd_ != kInvalidSocket) {
      CloseSocketRaw(fd_);
    }
    fd_ = next;
  }

private:
  SocketHandle fd_ = kInvalidSocket;
};

inline bool ParseHostPort(std::string_view endpoint, std::string &host,
                          std::uint16_t &port) noexcept {
  const std::size_t colon = endpoint.rfind(kPortSeparator);
  if (colon == std::string_view::npos || colon == 0 ||
      colon + 1 >= endpoint.size()) {
    return false;
  }

  const std::string_view host_sv = endpoint.substr(0, colon);
  const std::string_view port_sv = endpoint.substr(colon + 1);

  std::uint32_t val = 0;
  for (const char ch : port_sv) {
    if (ch < '0' || ch > '9') {
      return false;
    }
    val = val * 10 + static_cast<std::uint32_t>(ch - '0');
    if (val > kMaxPortNumber) {
      return false;
    }
  }
  if (val == 0) {
    return false;
  }

  host.assign(host_sv);
  port = static_cast<std::uint16_t>(val);
  return true;
}

inline sockaddr_in MakeIpv4Addr(std::string_view endpoint) {
  std::string host;
  std::uint16_t port = 0;
  if (!ParseHostPort(endpoint, host, port)) {
    throw DataPipeException(ErrorCode::kInvalidConfig,
                            "Invalid host:port endpoint: " +
                                std::string(endpoint));
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
    throw DataPipeException(ErrorCode::kInvalidConfig,
                            "Invalid IPv4 address: " + host);
  }
  return addr;
}

inline void ConfigureStreamSocket(SocketHandle fd,
                                  SocketProtocol protocol) noexcept {
  const int one = 1;
  if (protocol == SocketProtocol::kTcp) {
    static_cast<void>(::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY,
                                   reinterpret_cast<const char *>(&one),
                                   sizeof(one)));
#ifdef SO_NOSIGPIPE
    static_cast<void>(::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE,
                                   reinterpret_cast<const char *>(&one),
                                   sizeof(one)));
#endif
  }
}

inline void ConfigureReuseAddr(SocketHandle fd) noexcept {
  const int one = 1;
  static_cast<void>(::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR,
                                 reinterpret_cast<const char *>(&one),
                                 sizeof(one)));
}

inline void ConfigureRecvBuf(SocketHandle fd, std::size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }

  const int sz = static_cast<int>(bytes);
  static_cast<void>(::setsockopt(fd, SOL_SOCKET, SO_RCVBUF,
                                 reinterpret_cast<const char *>(&sz),
                                 sizeof(sz)));
}

inline int WaitReadable(SocketHandle fd,
                        std::chrono::milliseconds timeout) noexcept {
  const int ms = static_cast<int>(std::max<std::int64_t>(0, timeout.count()));
#ifdef _WIN32
  WSAPOLLFD pfd{};
  pfd.fd = fd;
  pfd.events = POLLRDNORM;
  return ::WSAPoll(&pfd, 1, ms);
#else
  pollfd pfd{};
  pfd.fd = fd;
  pfd.events = POLLIN;
  while (true) {
    const int rc = ::poll(&pfd, 1, ms);
    if (rc < 0 && errno == EINTR) {
      continue;
    }
    return rc;
  }
#endif
}

inline std::ptrdiff_t SendOnce(SocketHandle fd, const std::byte *data,
                               std::size_t len) noexcept {
#ifdef _WIN32
  return ::send(fd, reinterpret_cast<const char *>(data), static_cast<int>(len),
                0);
#else
  int flags = 0;
#ifdef MSG_NOSIGNAL
  flags |= MSG_NOSIGNAL;
#endif
  while (true) {
    const ssize_t n = ::send(fd, data, len, flags);
    if (n < 0 && errno == EINTR) {
      continue;
    }
    return n;
  }
#endif
}

inline std::ptrdiff_t RecvOnce(SocketHandle fd, std::byte *data,
                               std::size_t len) noexcept {
#ifdef _WIN32
  return ::recv(fd, reinterpret_cast<char *>(data), static_cast<int>(len), 0);
#else
  while (true) {
    const ssize_t n = ::recv(fd, data, len, 0);
    if (n < 0 && errno == EINTR) {
      continue;
    }
    return n;
  }
#endif
}

inline bool SendAll(SocketHandle fd, std::span<const std::byte> data) noexcept {
  std::size_t sent = 0;
  while (sent < data.size()) {
    const std::ptrdiff_t n =
        SendOnce(fd, data.data() + sent, data.size() - sent);
    if (n <= 0) {
      return false;
    }
    sent += static_cast<std::size_t>(n);
  }
  return true;
}

inline bool RecvExact(SocketHandle fd, std::span<std::byte> out,
                      const detail::Deadline &deadline,
                      const std::atomic_bool &closed) noexcept {
  std::size_t got = 0;
  while (got < out.size() && !closed.load(std::memory_order_acquire)) {
    std::chrono::milliseconds slice = kPollSlice;
    if (!deadline.IsInfinite()) {
      const auto rem = deadline.Remaining();
      if (rem.count() <= 0) {
        return false;
      }
      slice = std::min(slice, rem);
    }

    const int rc = WaitReadable(fd, slice);
    if (rc < 0) {
      return false;
    }
    if (rc == 0) {
      continue;
    }

    const std::ptrdiff_t n = RecvOnce(fd, out.data() + got, out.size() - got);
    if (n <= 0) {
      return false;
    }
    got += static_cast<std::size_t>(n);
  }
  return got == out.size();
}

inline ByteBuffer EncodeAckFrame(std::uint64_t ack_token) {
  ByteBuffer buf;
  buf.reserve(kAckFrameBytes);
  detail::AppendU32LE(buf, kAckFrameMagic);
  detail::AppendU64LE(buf, ack_token);
  return buf;
}

inline bool DecodeAckFrame(std::span<const std::byte> buf,
                           std::uint64_t &ack_token) noexcept {
  if (buf.size() != kAckFrameBytes) {
    return false;
  }

  std::size_t pos = 0;
  std::uint32_t magic = 0;
  if (!detail::ReadU32LE(buf, pos, magic) || magic != kAckFrameMagic) {
    return false;
  }
  return detail::ReadU64LE(buf, pos, ack_token);
}
} // namespace socket_detail

class NativeSocketTransportSender final : public ITransportSender {
public:
  explicit NativeSocketTransportSender(NativeSocketConfig cfg)
      : cfg_(std::move(cfg)) {}
  ~NativeSocketTransportSender() noexcept override { Close(); }

  void Open() override {
    if (cfg_.endpoint.empty()) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "NativeSocketConfig::endpoint must not be empty");
    }
    socket_detail::EnsureNetworkInitialized();
    if (cfg_.protocol == SocketProtocol::kUdp) {
      OpenUdp();
    } else if (cfg_.protocol == SocketProtocol::kTcp) {
      OpenTcp();
    } else {
      OpenUds();
    }
  }

  SendResult Send(RawEnvelope env, std::chrono::milliseconds timeout) override {
    if (closed_.load(std::memory_order_acquire)) {
      throw DataPipeException(ErrorCode::kClosed,
                              "NativeSocketTransportSender is closed");
    }
    ByteBuffer frame;
    EncodeFrame(env, frame);

    std::lock_guard<std::mutex> lock(mu_);
    if (!sock_.Valid()) {
      throw DataPipeException(ErrorCode::kClosed,
                              "NativeSocketTransportSender is not open");
    }

    if (cfg_.protocol == SocketProtocol::kUdp) {
      if (frame.size() > socket_detail::kMaxUdpDatagramBytes) {
        throw DataPipeException(ErrorCode::kInvalidConfig,
                                "UDP frame exceeds max datagram size");
      }
      const std::ptrdiff_t n =
          socket_detail::SendOnce(sock_.Get(), frame.data(), frame.size());
      if (n != static_cast<std::ptrdiff_t>(frame.size())) {
        throw DataPipeException(ErrorCode::kTransportIoError,
                                "Failed to send UDP datagram");
      }
      return SendResult::kOk;
    }

    if (!socket_detail::SendAll(sock_.Get(), frame)) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              "Failed to send stream frame");
    }

    if (cfg_.require_app_ack) {
      std::array<std::byte, socket_detail::kAckFrameBytes> ack_buff{};
      const auto deadline = detail::Deadline::FromTimeout(timeout);
      if (!socket_detail::RecvExact(sock_.Get(), ack_buff, deadline, closed_)) {
        if (closed_.load(std::memory_order_acquire)) {
          throw DataPipeException(ErrorCode::kClosed,
                                  "Sender closed while waiting for AckFrame");
        }
        return SendResult::kTimeout;
      }
      std::uint64_t ack_token = 0;
      if (!socket_detail::DecodeAckFrame(ack_buff, ack_token)) {
        throw DataPipeException(ErrorCode::kCorruptedFrame,
                                "Invalid AckFrame received from peer");
      }
    }
    return SendResult::kOk;
  }

  void Flush(std::chrono::milliseconds /*timeout*/) override {}

  void Close() noexcept override {
    if (closed_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    std::lock_guard<std::mutex> lock(mu_);
    sock_.Reset();
  }

private:
  void OpenUdp() {
    const sockaddr_in peer = socket_detail::MakeIpv4Addr(cfg_.endpoint);
    socket_detail::UniqueSocket s(::socket(AF_INET, SOCK_DGRAM, 0));
    if (!s.Valid()) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              "Failed to create UDP socket");
    }
    if (::connect(s.Get(), reinterpret_cast<const sockaddr *>(&peer),
                  sizeof(peer)) != 0) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              "Failed to connect UDP socket to " +
                                  cfg_.endpoint);
    }
    sock_ = std::move(s);
  }

  void OpenTcp() {
    const sockaddr_in peer = socket_detail::MakeIpv4Addr(cfg_.endpoint);
    const auto deadline = detail::Deadline::FromTimeout(cfg_.connect_timeout);

    while (!closed_.load(std::memory_order_acquire)) {
      socket_detail::UniqueSocket s(::socket(AF_INET, SOCK_STREAM, 0));
      if (!s.Valid()) {
        throw DataPipeException(ErrorCode::kTransportIoError,
                                "Failed to create TCP socket");
      }
      if (::connect(s.Get(), reinterpret_cast<const sockaddr *>(&peer),
                    sizeof(peer)) == 0) {

        socket_detail::ConfigureStreamSocket(s.Get(), SocketProtocol::kTcp);
        sock_ = std::move(s);
        return;
      }
      if (deadline.IsExpired()) {
        break;
      }
      std::this_thread::sleep_for(socket_detail::kConnectRetrySleep);
    }
    throw DataPipeException(ErrorCode::kTransportIoError,
                            "Failed to connect TCP socket to " + cfg_.endpoint);
  }

  void OpenUds() {
#ifdef _WIN32
    throw DataPipeException(ErrorCode::kInvalidConfig,
                            "UDS is only supported on POSIX platforms");
#else
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    if (cfg_.endpoint.size() >= sizeof(addr.sun_path)) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "UDS path exceeds sun_path capacity");
    }
    std::strncpy(addr.sun_path, cfg_.endpoint.c_str(),
                 sizeof(addr.sun_path) - 1);

    const auto deadline = detail::Deadline::FromTimeout(cfg_.connect_timeout);
    while (!closed_.load(std::memory_order_acquire)) {
      socket_detail::UniqueSocket s(::socket(AF_UNIX, SOCK_STREAM, 0));
      if (!s.Valid()) {
        throw DataPipeException(ErrorCode::kTransportIoError,
                                "Failed to create UDS socket");
      }
      if (::connect(s.Get(), reinterpret_cast<const sockaddr *>(&addr),
                    sizeof(addr)) == 0) {
        socket_detail::ConfigureStreamSocket(s.Get(), SocketProtocol::kUds);
        sock_ = std::move(s);
        return;
      }
      if (deadline.IsExpired()) {
        break;
      }
      std::this_thread::sleep_for(socket_detail::kConnectRetrySleep);
    }
    throw DataPipeException(ErrorCode::kTransportIoError,
                            "Timed out connecting UDS socket to " +
                                cfg_.endpoint);
#endif
  }

  NativeSocketConfig cfg_;
  std::mutex mu_;
  socket_detail::UniqueSocket sock_;
  std::atomic_bool closed_{false};
};

class NativeSocketTransportReceiver final : public ITransportReceiver {
public:
  explicit NativeSocketTransportReceiver(NativeSocketConfig cfg)
      : cfg_(std::move(cfg)) {}

  ~NativeSocketTransportReceiver() noexcept override { Close(); }

  void Open() override {
    if (cfg_.endpoint.empty()) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "NativeSocketConfig::endpoint must not be empty");
    }

    socket_detail::EnsureNetworkInitialized();

    if (cfg_.protocol == SocketProtocol::kUdp) {
      OpenUdp();
    } else if (cfg_.protocol == SocketProtocol::kTcp) {
      OpenTcp();
    } else {
      OpenUds();
    }
  }

  std::size_t PollBatch(std::size_t max_count,
                        std::chrono::milliseconds timeout,
                        std::vector<RawEnvelope> &out) override {
    if (closed_.load(std::memory_order_acquire) || max_count == 0) {
      return 0;
    }

    const auto deadline = detail::Deadline::FromTimeout(timeout);
    if (cfg_.protocol == SocketProtocol::kUdp) {
      return PollUdp(max_count, timeout, deadline, out);
    }
    return PollStream(max_count, timeout, deadline, out);
  }

  void Ack(std::uint64_t ack_token) override {
    std::lock_guard<std::mutex> lock(mu_);
    inflight_.erase(ack_token);
    if (cfg_.require_app_ack && cfg_.protocol != SocketProtocol::kUdp &&
        client_sock_.Valid()) {
      const ByteBuffer ack_frame = socket_detail::EncodeAckFrame(ack_token);
      static_cast<void>(socket_detail::SendAll(client_sock_.Get(), ack_frame));
    }
  }

  void Nack(std::uint64_t ack_token, bool requeue) override {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = inflight_.find(ack_token);
    if (it == inflight_.end()) {
      return;
    }
    if (requeue) {
      requeue_buf_.push_front(std::move(it->second));
    }
    inflight_.erase(it);
  }

  void Close() noexcept override {
    if (closed_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    std::lock_guard<std::mutex> lock(mu_);
    client_sock_.Reset();
    listen_sock_.Reset();
#ifndef _WIN32
    if (cfg_.protocol == SocketProtocol::kUds && !uds_path_.empty()) {
      std::error_code ec;
      std::filesystem::remove(uds_path_, ec);
    }
#endif
  }

private:
  void OpenUdp() {
    const sockaddr_in local = socket_detail::MakeIpv4Addr(cfg_.endpoint);
    socket_detail::UniqueSocket s(::socket(AF_INET, SOCK_DGRAM, 0));
    if (!s.Valid()) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              "Failed to create UDP receiver socket");
    }
    socket_detail::ConfigureReuseAddr(s.Get());
    socket_detail::ConfigureRecvBuf(s.Get(), cfg_.recv_buffer_bytes);
    if (::bind(s.Get(), reinterpret_cast<const sockaddr *>(&local),
               sizeof(local)) != 0) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              "Failed to bind UDP socket on " + cfg_.endpoint);
    }
    listen_sock_ = std::move(s);
  }

  void OpenTcp() {
    const sockaddr_in local = socket_detail::MakeIpv4Addr(cfg_.endpoint);
    socket_detail::UniqueSocket s(::socket(AF_INET, SOCK_STREAM, 0));
    if (!s.Valid()) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              "Failed to create TCP listen socket");
    }

    socket_detail::ConfigureReuseAddr(s.Get());
    socket_detail::ConfigureRecvBuf(s.Get(), cfg_.recv_buffer_bytes);
    if (::bind(s.Get(), reinterpret_cast<const sockaddr *>(&local),
               sizeof(local)) != 0 ||
        ::listen(s.Get(), socket_detail::kListenBacklog) != 0) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              "Failed to bind/listen TCP socket on " +
                                  cfg_.endpoint);
    }
    listen_sock_ = std::move(s);
  }

  void OpenUds() {
#ifdef _WIN32
    throw DataPipeException(ErrorCode::kInvalidConfig,
                            "UDS is only supported on POSIX platforms");
#else
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    if (cfg_.endpoint.size() >= sizeof(addr.sun_path)) {
      throw DataPipeException(ErrorCode::kInvalidConfig,
                              "UDS path exceeds sun_path capacity");
    }
    std::error_code ec;
    std::filesystem::remove(cfg_.endpoint, ec);
    std::strncpy(addr.sun_path, cfg_.endpoint.c_str(),
                 sizeof(addr.sun_path) - 1);

    socket_detail::UniqueSocket s(::socket(AF_UNIX, SOCK_STREAM, 0));
    if (!s.Valid()) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              "Failed to create UDS listen socket");
    }

    if (::bind(s.Get(), reinterpret_cast<const sockaddr *>(&addr),
               sizeof(addr)) != 0 ||
        ::listen(s.Get(), socket_detail::kListenBacklog) != 0) {
      throw DataPipeException(ErrorCode::kTransportIoError,
                              "Failed to bind/listen UDS socket on " +
                                  cfg_.endpoint);
    }
    uds_path_ = cfg_.endpoint;
    listen_sock_ = std::move(s);
#endif
  }

  std::size_t DrainRequeueLocked(std::size_t max_count,
                                 std::vector<RawEnvelope> &out) {
    std::size_t count = 0;
    while (count < max_count && !requeue_buf_.empty()) {
      out.push_back(std::move(requeue_buf_.front()));
      requeue_buf_.pop_front();
      ++count;
    }
    return count;
  }

  std::size_t DecodeBufferedFramesLocked(std::size_t max_count,
                                         std::vector<RawEnvelope> &out) {
    std::size_t count = 0;
    while (count < max_count && recv_offset_ < recv_buf_.size()) {
      const std::span<const std::byte> avail(recv_buf_.data() + recv_offset_,
                                             recv_buf_.size() - recv_offset_);
      RawEnvelope env;
      std::size_t consumed = 0;
      const auto status = DecodeFrame(avail, env, consumed);
      if (status == FrameDecodeStatus::kIncomplete) {
        break;
      }
      if (status == FrameDecodeStatus::kCorrupt) {
        client_sock_.Reset();
        recv_buf_.clear();
        recv_offset_ = 0;
        throw DataPipeException(ErrorCode::kCorruptedFrame,
                                "Corrupted frame received on stream socket");
      }

      recv_offset_ += consumed;
      const std::uint64_t token = next_token_++;
      env.ack_token = token;
      inflight_[token] = env;
      out.push_back(std::move(env));
      ++count;
    }

    if (recv_offset_ == recv_buf_.size()) {
      recv_buf_.clear();
      recv_offset_ = 0;
    } else if (recv_offset_ >= socket_detail::kCompactMinOffset) {
      const std::size_t rem = recv_buf_.size() - recv_offset_;
      std::memmove(recv_buf_.data(), recv_buf_.data() + recv_offset_, rem);
      recv_buf_.resize(rem);
      recv_offset_ = 0;
    }
    return count;
  }

  std::chrono::milliseconds
  ComputeWaitSlice(std::chrono::milliseconds timeout,
                   const detail::Deadline &deadline) const noexcept {
    if (timeout.count() <= 0) {
      return std::chrono::milliseconds(0);
    }
    if (deadline.IsInfinite()) {
      return socket_detail::kPollSlice;
    }
    return std::min(socket_detail::kPollSlice, deadline.Remaining());
  }

  std::size_t PollUdp(std::size_t max_count, std::chrono::milliseconds timeout,
                      const detail::Deadline &deadline,
                      std::vector<RawEnvelope> &out) {
    ByteBuffer dgram(socket_detail::kMaxUdpDatagramBytes);
    std::size_t total = 0;

    {
      std::lock_guard<std::mutex> lock(mu_);
      total += DrainRequeueLocked(max_count, out);
      if (total >= max_count) {
        return total;
      }
    }

    while (total < max_count && !closed_.load(std::memory_order_acquire)) {
      const auto wait_ms = (total > 0) ? std::chrono::milliseconds(0)
                                       : ComputeWaitSlice(timeout, deadline);
      const int rc = socket_detail::WaitReadable(listen_sock_.Get(), wait_ms);
      if (rc < 0) {
        break;
      }
      if (rc == 0) {
        if (total > 0 || timeout.count() <= 0 || deadline.IsExpired()) {
          break;
        }
        continue;
      }

      const std::ptrdiff_t n = socket_detail::RecvOnce(
          listen_sock_.Get(), dgram.data(), dgram.size());
      if (n <= 0) {
        break;
      }

      RawEnvelope env;
      std::size_t consumed = 0;
      const auto status = DecodeFrame(
          std::span<const std::byte>(dgram.data(), static_cast<std::size_t>(n)),
          env, consumed);
      if (status != FrameDecodeStatus::kOk) {
        continue;
      }

      std::lock_guard<std::mutex> lock(mu_);
      const std::uint64_t token = next_token_++;
      env.ack_token = token;
      inflight_[token] = env;
      out.push_back(std::move(env));
      ++total;
    }
    return total;
  }

  std::size_t PollStream(std::size_t max_count,
                         std::chrono::milliseconds timeout,
                         const detail::Deadline &deadline,
                         std::vector<RawEnvelope> &out) {
    ByteBuffer chunk(socket_detail::kReadChunkBytes);
    std::size_t total = 0;

    while (total < max_count && !closed_.load(std::memory_order_acquire)) {
      socket_detail::SocketHandle client_fd = socket_detail::kInvalidSocket;
      socket_detail::SocketHandle listen_fd = socket_detail::kInvalidSocket;

      {
        std::lock_guard<std::mutex> lock(mu_);
        total += DrainRequeueLocked(max_count - total, out);
        if (total < max_count) {
          total += DecodeBufferedFramesLocked(max_count - total, out);
        }
        if (total >= max_count) {
          return total;
        }
        client_fd = client_sock_.Get();
        listen_fd = listen_sock_.Get();
      }

      const auto wait_ms = (total > 0) ? std::chrono::milliseconds(0)
                                       : ComputeWaitSlice(timeout, deadline);

      if (client_fd == socket_detail::kInvalidSocket) {
        if (listen_fd == socket_detail::kInvalidSocket) {
          break;
        }
        const int rc = socket_detail::WaitReadable(listen_fd, wait_ms);
        if (rc < 0) {
          break;
        }
        if (rc == 0) {
          if (total > 0 || timeout.count() <= 0 || deadline.IsExpired()) {
            break;
          }
          continue;
        }

        socket_detail::UniqueSocket accepted(
            ::accept(listen_fd, nullptr, nullptr));
        if (accepted.Valid()) {
          socket_detail::ConfigureStreamSocket(accepted.Get(), cfg_.protocol);
          std::lock_guard<std::mutex> lock(mu_);
          client_sock_ = std::move(accepted);
        }
        continue;
      }

      const int rc = socket_detail::WaitReadable(client_fd, wait_ms);
      if (rc < 0) {
        break;
      }
      if (rc == 0) {
        if (total > 0 || timeout.count() <= 0 || deadline.IsExpired()) {
          break;
        }
        continue;
      }

      const std::ptrdiff_t n =
          socket_detail::RecvOnce(client_fd, chunk.data(), chunk.size());

      if (n <= 0) {
        std::lock_guard<std::mutex> lock(mu_);
        client_sock_.Reset();
        recv_buf_.clear();
        recv_offset_ = 0;
        if (total > 0 || timeout.count() <= 0 || deadline.IsExpired()) {
          break;
        }
        continue;
      }

      std::lock_guard<std::mutex> lock(mu_);
      recv_buf_.insert(recv_buf_.end(), chunk.begin(),
                       chunk.begin() + static_cast<std::ptrdiff_t>(n));
    }
    return total;
  }

  NativeSocketConfig cfg_;
  std::string uds_path_;
  std::mutex mu_;
  socket_detail::UniqueSocket listen_sock_;
  socket_detail::UniqueSocket client_sock_;
  ByteBuffer recv_buf_;
  std::size_t recv_offset_ = 0;
  std::uint64_t next_token_ = 1;
  std::unordered_map<std::uint64_t, RawEnvelope> inflight_;
  std::deque<RawEnvelope> requeue_buf_;
  std::atomic_bool closed_{false};
};
} // namespace

namespace detail {

std::unique_ptr<ITransportSender>
CreateNativeSocketSender(const NativeSocketConfig &cfg) {
  return std::make_unique<NativeSocketTransportSender>(cfg);
}

std::unique_ptr<ITransportReceiver>
CreateNativeSocketReceiver(const NativeSocketConfig &cfg) {
  return std::make_unique<NativeSocketTransportReceiver>(cfg);
}
} // namespace detail

} // namespace datapipe
