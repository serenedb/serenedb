////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/mutex.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/time_point.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/network/stream.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/log.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <yaclib/algo/wait_group.hpp>
#include <yaclib/coro/future.hpp>
#include <yaclib/coro/task.hpp>

#include "network/cancel_registry.h"
#include "network/cpu_resumer.h"
#include "network/pg/ident_client.h"
#include "network/pg/login.h"
#include "network/pg/tls_peer.h"
#include "network/proxy_protocol.h"
#include "network/send_gate.h"
#include "pg/progress_registry.h"
#include "server/utils/message_buffer.h"

namespace sdb::network {

// Socket read size: bytes each recv asks the kernel for (the Reserve
// granularity). Distinct from the buffer chunk knobs below -- it bounds the
// syscall count for bulk recv, not buffering memory.
inline constexpr size_t kReadBlock = 16 * 1024;

inline constexpr size_t kReadAheadBytes = 256 << 10;

inline constexpr size_t kExpectMin = 256 << 10;
inline constexpr size_t kExpectMax = 1 << 20;
inline constexpr size_t kExpectSlack = 80 << 10;
inline constexpr size_t kExpectChunk = 256 << 10;

// Send-side write-behind: committed bytes auto-start a socket write once this
// many accumulate since the last write, so encoding the next rows overlaps the
// write of the earlier ones. 64K measured best across narrow / wide / nested
// results (drift-cancelled interleaved sweep): near-peak everywhere, while
// 256K only gains wide results ~2% and costs narrow scans ~9% plus the most
// memory.
inline constexpr size_t kSendFlushSize = 64 * 1024;

// Wire-buffer chunk growth. Max (== the flush size, shared by recv and send) is
// the doubling ceiling: the send buffer seals at the flush, so a chunk never
// needs to carry more. Min seeds the first chunk -- send-side encode buffers
// start small (a tiny result needn't allocate a full chunk); recv buffers seed
// at kReadBlock instead, since their first read is already that size.
inline const size_t kWireChunkMin = 1024;
inline const size_t kWireChunkMax = kSendFlushSize;

// Largest single pg-wire message accepted -- a distinct concept from the
// buffer's chunk-growth ceiling above (they previously shared one constant).
// Bounds per-connection peak memory; bulk data goes through COPY, which streams
// per CopyData frame and is not subject to this. Default for PgServerContext;
// overridable via --network_pg_max_message_bytes.
inline constexpr uint32_t kDefaultMaxMessageBytes = 64u * 1024 * 1024;

// HTTP inactivity timeouts: bound how long a client may stall a request so a
// slow/idle client cannot pin a session (slow-loris). The keep-alive value
// applies while waiting for the first byte of the next request.
// Mutable so --http_*_timeout / --idle_session_timeout can override them once
// at startup (Server::start), before any acceptor runs.
inline std::chrono::steady_clock::duration gHttpHeaderTimeout =
  std::chrono::seconds{10};
inline std::chrono::steady_clock::duration gHttpKeepAliveTimeout =
  std::chrono::seconds{75};
inline std::chrono::steady_clock::duration gHttpBodyTimeout =
  std::chrono::seconds{30};

template<typename Session>
class StreamTransport : public TransportBase {
  struct IoUnpin {
    void operator()(StreamTransport* transport) const noexcept {
      transport->Unpin();
    }
  };

 public:
  using Clock = std::chrono::steady_clock;
  using Status = irs::network::Stream::Status;
  enum class Sender : uint8_t {
    Caller,
    Io,
    Task,
  };

  StreamTransport(irs::network::IoExecutor& exec, CancelRegistry* cancel,
                  yaclib::WaitGroup<>* sessions)
    : _stream{exec},
      _task{MakeResumer()},
      _cancel{cancel},
      _sessions{sessions},
      _timer{exec.Context()},
      _query_timer{exec.Context()} {
    _recv.UsePool(&_recv_chunks);
  }

  // Run is the session's sole owner: Start hands it the acceptor's reference.
  static void Start(std::shared_ptr<Session> session) {
    auto& self = *session;
    self._cancel_token = std::make_shared<CancelToken>();
    self._cancel_token->session = session;
    if (self._cancel) {
      self._cancel_key = self._cancel->Register(self._cancel_token);
    }
    self._sessions->template Consume<false>(self.Run(std::move(session)));
    self._task->Start();
  }

  auto& Lowest() noexcept { return _stream.Lowest(); }

  yaclib::Task<std::string> PeerName() {
    if (!IsLocal()) {
      co_return {};
    }
    const auto uid = pg::PeerUid(_stream.Lowest().native_handle());
    if (!uid) {
      SDB_INFO(GENERAL, "could not get peer credentials: ", strerror(errno));
      co_return {};
    }
    duckdb::TaskScheduler::BlockingScope blocking;
    co_return pg::LocalUserName(*uid);
  }

  yaclib::Task<std::string> QueryClientIdent(
    std::chrono::milliseconds timeout) {
    if (IsLocal()) {
      co_return {};
    }
    asio_ns::ip::tcp::endpoint local;
    asio_ns::ip::tcp::endpoint remote;
    if (Proxied() || !TcpEndpoints(local, remote)) {
      SDB_INFO(GENERAL, "ident authentication needs a direct TCP connection");
      co_return {};
    }
    co_return pg::QueryIdent(_stream.Executor(), local, remote, timeout);
  }

  template<typename Func>
  yaclib::Task<std::invoke_result_t<Func>> Offload(Func func) {
    duckdb::TaskScheduler::BlockingScope blocking;
    co_return func();
  }

  void Stop() final {
    if (_stopping.load(std::memory_order_acquire)) {
      return;
    }
    auto pin = Pin();
    if (_stopping.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    asio_ns::post(_stream.Lowest().get_executor(),
                  [this, pin = std::move(pin)] {
                    _stream.Cancel();
                    _timer.cancel();
                    _query_timer.cancel();
                  });
    _task->RequestRun();
    if (auto* reader = _reader.load(std::memory_order_acquire)) {
      reader->RequestRun();
    }
    if (_cancel_token) {
      _cancel_token->Cancel();
    }
  }

 protected:
  using IoPin = std::unique_ptr<StreamTransport, IoUnpin>;

  IoPin Pin() noexcept {
    _io_pins.fetch_add(1, std::memory_order_relaxed);
    return IoPin{this};
  }

  // Detach-then-Unregister on every exit path, while the connection is still
  // alive, so a racing Cancel/Terminate can never touch a torn-down context or
  // session.
  auto CancelGuard() {
    return absl::Cleanup{[this] {
      _cancel_token->Detach();
      if (_cancel && _cancel_key) {
        _cancel->Unregister(_cancel_key);
      }
    }};
  }

  bool SendBroken() const noexcept {
    return _stopping.load(std::memory_order_acquire);
  }

  bool HasUnsentBytes() const noexcept {
    return _send.TotalCommitted() !=
           _send_written.load(std::memory_order_acquire);
  }

  bool OverSendHighWater() const noexcept {
    return _send.TotalCommitted() -
             _send_written.load(std::memory_order_acquire) >
           kSendHighWater;
  }

  void Poll() {
    if (_resume.exchange(false, std::memory_order_acq_rel)) {
      if (message::SequenceView next; WriteView() && _send.FlushDone(next)) {
        WriteViews(next);
      }
    }
  }

  void KickSend() {
    Poll();
    if (HasUnsentBytes()) {
      _send.Flush();
    }
  }

  void DriveWrites(bool on, bool parallel) noexcept {
    const auto sender = !on               ? Sender::Caller
                        : _stream.IsTls() ? Sender::Task
                        : parallel        ? Sender::Io
                                          : Sender::Caller;
    _sender.store(sender, std::memory_order_relaxed);
  }

  void ReleaseWriters() {
    if (_send_gate.Blocked()) {
      _send_gate.Release(SendBroken());
    }
  }

  class [[nodiscard]] ResumeAwaiter {
   public:
    ResumeAwaiter(StreamTransport& transport,
                  CpuResumer::Awaiter suspend) noexcept
      : _transport{transport}, _suspend{suspend} {}
    bool await_ready() const noexcept { return false; }
    template<typename Promise>
    void await_suspend(std::coroutine_handle<Promise> handle) noexcept {
      _suspend.await_suspend(handle);
    }
    void await_resume() { _transport.Poll(); }

   private:
    StreamTransport& _transport;
    CpuResumer::Awaiter _suspend;
  };

  ResumeAwaiter Park() noexcept { return {*this, _task->Park()}; }
  ResumeAwaiter Yield() noexcept { return {*this, _task->Yield()}; }

  yaclib::Task<> Flush() {
    KickSend();
    while (HasUnsentBytes() && !SendBroken()) {
      co_await Park();
    }
    co_return {};
  }

  yaclib::Task<> DrainSendOnTask() { return Flush(); }

  yaclib::Task<> AwaitSendBelowHighWater() {
    Poll();
    while (OverSendHighWater() && !SendBroken()) {
      co_await Park();
    }
    co_return {};
  }

  yaclib::Task<bool> AwaitMoreBytes(message::BufferOffset seen) {
    for (;;) {
      Poll();
      if (_recv.ReadableEnd() != seen) {
        co_return true;
      }
      if (_read_failed.load(std::memory_order_acquire) || SendBroken()) {
        co_return false;
      }
      if (CanReadNow()) {
        if (!TryReadNow()) {
          co_return false;
        }
        if (_recv.ReadableEnd() != seen) {
          co_return true;
        }
      }
      KickSend();
      co_await Park();
    }
  }

  bool CanReadNow() const noexcept {
    return !_stream.ReadArmed() || !_stream.ReadsInto();
  }

  void WatchInput() {
    if (!_stream.ReadArmed() && !_read_failed.load(std::memory_order_acquire) &&
        !SendBroken()) {
      ArmRead();
    }
  }

  bool PullInput() {
    if (!CanReadNow() || _read_failed.load(std::memory_order_acquire) ||
        SendBroken()) {
      return false;
    }
    const auto before = _recv.ReadableEnd();
    if (!TryReadNow()) {
      Stop();
      return false;
    }
    if (_recv.ReadableEnd() == before) {
      return false;
    }
    if (!_stream.ReadArmed()) {
      _stream.HoldReads();
    }
    return true;
  }

  void SetReadSize(size_t block, size_t chunk) noexcept {
    _read_block.store(block, std::memory_order_relaxed);
    _read_chunk.store(chunk, std::memory_order_relaxed);
  }

  void ReadAhead() noexcept {
    _read_ahead.store(true, std::memory_order_release);
  }

  void SetReader(Resumable* reader) noexcept {
    _reader.store(reader, std::memory_order_release);
  }

  void ExpectMessageEnd(size_t end) noexcept {
    _message_end.store(end, std::memory_order_release);
  }

  bool Proxied() const noexcept { return _proxy_client.has_value(); }

  yaclib::Task<bool> Handshake(SSL_CTX* context) {
    for (;;) {
      if (SendBroken()) {
        co_return false;
      }
      if (_stream.ReadArmed() || _stream.WriteArmed()) {
        co_await Park();
        continue;
      }
      if (!_stream.IsTls()) {
        if (_recv.Readable()) {
          std::string received;
          for (const auto bytes : _recv.ReadableView()) {
            received.append(message::AsChars(bytes));
          }
          _recv.Consume(received.size());
          _stream.Inject(received);
        }
        if (!_stream.AcceptTls(context)) {
          co_return false;
        }
      }
      const auto status = _stream.TryHandshake();
      if (!FlushCipher()) {
        co_return false;
      }
      if (status == Status::Done) {
        while (_stream.WriteArmed() && !SendBroken()) {
          co_await Park();
        }
        _stream.DecryptOnIo(_tls_lock);
        co_return !SendBroken();
      }
      if (status != Status::Again) {
        co_return false;
      }
      ArmRead();
      co_await Park();
    }
  }

  yaclib::Task<> Quiesce() {
    Stop();
    if (auto* writer = _writer_task.load(std::memory_order_acquire)) {
      _writer_stop.store(true, std::memory_order_release);
      writer->RequestRun();
      while (!_writer_done.load(std::memory_order_acquire)) {
        co_await Park();
      }
    }
    while (_stream.ReadArmed() || _stream.WriteArmed()) {
      co_await Park();
    }
    asio_ns::post(_stream.Lowest().get_executor(),
                  [this, pin = Pin()] { _stream.Close(); });
    if (_io_pins.fetch_sub(1, std::memory_order_acq_rel) != 1) {
      do {
        co_await Park();
      } while (_io_pins.load(std::memory_order_acquire) != 0);
    }
    co_return {};
  }

  void SetDeadline(Clock::time_point at) {
    _deadline.store(at.time_since_epoch().count(), std::memory_order_release);
    if (!_timer_running.exchange(true, std::memory_order_acq_rel)) {
      asio_ns::post(_stream.Lowest().get_executor(),
                    [this, pin = Pin()] { WaitTimer(); });
    }
  }

  void ClearDeadline() { _deadline.store(0, std::memory_order_release); }

  Clock::time_point Deadline() const noexcept {
    return Clock::time_point{
      Clock::duration{_deadline.load(std::memory_order_acquire)}};
  }

  ResumeAwaiter ParkQuery(const duckdb::ClientContext& context) {
    if (context.query_deadline.IsValid()) [[unlikely]] {
      SetQueryDeadline(static_cast<int64_t>(context.query_deadline.GetIndex()));
    }
    return Park();
  }

  void ClearQueryDeadline() {
    if (_query_deadline.load(std::memory_order_relaxed) != 0) [[unlikely]] {
      _query_deadline.store(0, std::memory_order_release);
    }
  }

  yaclib::Task<bool> ReadProxyPreface(
    ProxyMode mode, std::span<const pg::hba::Subnet> proxies) {
    if (mode == ProxyMode::Off) {
      co_return true;
    }
    if (!IsLocal()) {
      const auto peer = ClientAddress();
      if (!peer || !pg::hba::Contains(proxies, *peer)) {
        co_return mode == ProxyMode::Optional;
      }
    }
    std::array<uint8_t, 256> head;
    for (;;) {
      const auto view = _recv.ReadableView();
      const auto seen = view.end().Position();
      size_t copied = 0;
      for (const auto bytes : view) {
        const auto take = std::min(bytes.size(), head.size() - copied);
        std::memcpy(head.data() + copied, bytes.data(), take);
        copied += take;
        if (copied == head.size()) {
          break;
        }
      }
      const auto parsed =
        ParseProxyHeader(std::span<const uint8_t>{head.data(), copied});
      switch (parsed.status) {
        case ProxyParse::NeedMore:
          if (copied == head.size() || !co_await AwaitMoreBytes(seen)) {
            co_return false;
          }
          continue;
        case ProxyParse::Invalid:
          co_return false;
        case ProxyParse::NotProxy:
          co_return mode != ProxyMode::Require;
        case ProxyParse::Done:
          _recv.Consume(parsed.length);
          _proxy_client = parsed.source_addr;
          _proxy_port = parsed.source_port;
          co_return true;
      }
    }
  }

  bool IsLocal() { return LocalFamily() == AF_UNIX; }

  std::optional<asio_ns::ip::address> ClientAddress() {
    if (_proxy_client) {
      asio_ns::error_code ec;
      const auto address = asio_ns::ip::make_address(*_proxy_client, ec);
      return ec ? std::nullopt
                : std::optional<asio_ns::ip::address>{
                    pg::hba::Canonical(address)};
    }
    return RemoteAddress();
  }

  bool TcpEndpoints(asio_ns::ip::tcp::endpoint& local,
                    asio_ns::ip::tcp::endpoint& remote) {
    LocalFamily();
    const auto far = RemoteAddress();
    if (!_local || !far) {
      return false;
    }
    local = {*_local, _local_port};
    remote = {*far, _remote_port};
    return true;
  }

  void CaptureNetwork() {
    _client = ClientAddress();
    _client_port = _proxy_client ? _proxy_port : _remote_port;
    LocalFamily();
    if (_stream.IsTls()) {
      _tls = pg::CaptureSslFacts(_stream.Tls());
    }
  }

  std::shared_ptr<const sdb::pg::ClientNetwork> Network(
    std::string_view hostname) const {
    auto network = std::make_shared<sdb::pg::ClientNetwork>();
    if (_client) {
      network->address = _client->to_string();
      network->hostname = hostname;
      network->port = _client_port;
    }
    if (_local) {
      network->server_address = _local->to_string();
      network->server_port = _local_port;
    }
    if (_tls.cipher) {
      auto status = pg::ReadSslStatus(_tls);
      network->ssl = true;
      network->ssl_version = status.version;
      network->ssl_cipher = status.cipher;
      network->ssl_bits = status.bits;
      network->ssl_client_dn = std::move(status.client_dn);
      network->ssl_client_serial = std::move(status.client_serial);
      network->ssl_issuer_dn = std::move(status.issuer_dn);
    }
    return network;
  }

  pg::LoginPeer Peer() {
    const auto address = ClientAddress();
    return {.address = address ? *address : asio_ns::ip::address{},
            .is_local = IsLocal() && !_proxy_client,
            .is_ssl = _stream.IsTls(),
            .ssl = _stream.Tls()};
  }

  irs::network::Stream _stream;
  message::ChunkPool _recv_chunks{0};
  message::Buffer _recv{kReadBlock, kWireChunkMax};
  message::Buffer _send{
    kWireChunkMin, kWireChunkMax, kSendFlushSize,
    [this](message::SequenceView view) { OnSendViewReady(view); }};
  std::atomic<size_t> _send_written{0};
  std::atomic<bool> _stopping{false};
  const std::shared_ptr<CpuResumer> _task;
  SendGate _send_gate{_send_written, *_task};
  CancelRegistry* _cancel = nullptr;
  yaclib::WaitGroup<>* _sessions = nullptr;
  std::shared_ptr<CancelToken> _cancel_token;
  uint64_t _cancel_key = 0;

 private:
  Session& Self() noexcept { return *static_cast<Session*>(this); }

  static std::shared_ptr<CpuResumer> MakeResumer() {
    return std::make_shared<CpuResumer>(
      duckdb::TaskScheduler::GetScheduler(irs::Runtime::Get().Db()));
  }

  void Unpin() noexcept {
    std::shared_ptr<CpuResumer> task;
    auto pins = _io_pins.load(std::memory_order_relaxed);
    do {
      if (pins == 1 && !task) {
        task = _task;
      }
    } while (!_io_pins.compare_exchange_weak(
      pins, pins - 1, std::memory_order_acq_rel, std::memory_order_relaxed));
    if (pins == 1) {
      task->RequestRun();
    }
  }

  int LocalFamily() {
    if (_local_family == AF_UNSPEC) {
      asio_ns::error_code ec;
      const auto endpoint = _stream.Lowest().local_endpoint(ec);
      if (ec) {
        return AF_UNSPEC;
      }
      _local_family = endpoint.data()->sa_family;
      _local = Address(endpoint, _local_port);
    }
    return _local_family;
  }

  const std::optional<asio_ns::ip::address>& RemoteAddress() {
    if (!_remote_read) {
      _remote_read = true;
      asio_ns::error_code ec;
      const auto remote = _stream.Lowest().remote_endpoint(ec);
      if (!ec) {
        _remote = Address(remote, _remote_port);
      }
    }
    return _remote;
  }

  static std::optional<asio_ns::ip::address> Address(
    const irs::network::Stream::Socket::endpoint_type& endpoint,
    uint16_t& port) {
    const auto* address = endpoint.data();
    if (address->sa_family == AF_INET) {
      const auto* v4 = reinterpret_cast<const sockaddr_in*>(address);
      port = ntohs(v4->sin_port);
      return pg::hba::Canonical(
        asio_ns::ip::address_v4{ntohl(v4->sin_addr.s_addr)});
    }
    if (address->sa_family == AF_INET6) {
      const auto* v6 = reinterpret_cast<const sockaddr_in6*>(address);
      asio_ns::ip::address_v6::bytes_type bytes;
      std::memcpy(bytes.data(), v6->sin6_addr.s6_addr, bytes.size());
      port = ntohs(v6->sin6_port);
      return pg::hba::Canonical(
        asio_ns::ip::address_v6{bytes, v6->sin6_scope_id});
    }
    return std::nullopt;
  }

  std::span<uint8_t> ReserveRead() {
    return _recv.Reserve(_read_block.load(std::memory_order_relaxed),
                         _read_chunk.load(std::memory_order_relaxed));
  }

  bool TryReadNow() {
    auto into = ReserveRead();
    size_t read = 0;
    const auto status = [&] {
      absl::MutexLockMaybe lock{_stream.IsTls() ? &_tls_lock : nullptr};
      return _stream.TryRead(
        {reinterpret_cast<char*>(into.data()), into.size()}, read);
    }();
    switch (status) {
      case Status::Done:
        _recv.CommitWrite(read);
        return true;
      case Status::Again:
        if (!_stream.ReadArmed()) {
          ArmRead();
        }
        return true;
      default:
        _read_failed.store(true, std::memory_order_release);
        return false;
    }
  }

  void ArmRead() {
    ExpectMessage();
    auto into = ReserveRead();
    _stream.ArmRead(
      {reinterpret_cast<char*>(into.data()), into.size()},
      [this, direct = _stream.ReadsInto()](const asio_ns::error_code& ec,
                                           size_t read) -> std::span<char> {
        SDB_PARK_ONCE_ON_FAILURE("pause_recv_completed");
        if (direct && !ec && read != 0) {
          _recv.CommitWrite(read);
        }
        SDB_IF_FAILURE("pause_recv_committed") {
          _task->RequestRun();
          SDB_PARK_ONCE_ON_FAILURE("pause_recv_committed");
        }
        const bool failed =
          direct ? (ec || read == 0) : (ec && ec != asio_ns::error::eof);
        if (failed || ec == asio_ns::error::eof) {
          _read_failed.store(true, std::memory_order_release);
          Stop();
          return {};
        }
        if (direct) {
          ExpectMessage();
        }
        SDB_IF_FAILURE("recv_read_ahead_off") { return {}; }
        if (!direct || !_read_ahead.load(std::memory_order_acquire) ||
            SendBroken() || _recv.Backlog() >= kReadAheadBytes) {
          return {};
        }
        auto next = ReserveRead();
        return {reinterpret_cast<char*>(next.data()), next.size()};
      },
      [this, pin = Pin()](const asio_ns::error_code&, size_t) {
        if (auto* reader = _reader.load(std::memory_order_acquire)) {
          reader->RequestRun();
        } else {
          _task->RequestRun();
        }
      });
  }

  void ExpectMessage() {
    const auto end = _message_end.load(std::memory_order_acquire);
    const auto committed = _recv.TotalCommitted();
    const size_t slack = _stream.IsTls() ? kExpectSlack : 0;
    if (end > committed + slack + kExpectMin) {
      _stream.KeepUnread(std::min(end - committed - slack, kExpectMax),
                         kExpectChunk);
    } else {
      _stream.ReadAll();
    }
  }

  void OnSendViewReady(message::SequenceView view) {
    switch (_sender.load(std::memory_order_relaxed)) {
      case Sender::Io:
        asio_ns::post(_stream.Lowest().get_executor(),
                      [this, pin = Pin(), view] {
                        WriteViews(view);
                        _task->RequestRun();
                      });
        return;
      case Sender::Task:
        if (!_writer) {
          _writer = MakeResumer();
          _writer_loop = WriterLoop();
          _writer->Start();
          _writer_task.store(_writer.get(), std::memory_order_release);
        }
        PrepareView(view);
        _resume.store(true, std::memory_order_release);
        _writer->RequestRun();
        return;
      case Sender::Caller:
        WriteViews(view);
        return;
    }
  }

  void PrepareView(message::SequenceView view) {
    auto& pieces = _stream.Outgoing();
    pieces.clear();
    _view_bytes = 0;
    for (auto bytes : view) {
      pieces.emplace_back(bytes.data(), bytes.size());
      _view_bytes += bytes.size();
    }
  }

  void WriteViews(message::SequenceView view) {
    do {
      PrepareView(view);
    } while (WriteView() && _send.FlushDone(view));
  }

  bool WriteView() {
    if (SendBroken()) {
      return false;
    }
    SDB_IF_FAILURE("send_write_error") {
      duckdb::FaultPoints::Disarm("send_write_error");
      Stop();
      return false;
    }
    switch (TryWriteLocked([this] {
      return [this, pin = Pin()](const asio_ns::error_code& ec, size_t) {
        OnViewWritten(ec);
      };
    })) {
      case Status::Done:
        _send_written.fetch_add(_view_bytes, std::memory_order_release);
        return true;
      case Status::Again:
        return false;
      default:
        Stop();
        return false;
    }
  }

  void OnViewWritten(const asio_ns::error_code& ec) {
    if (ec) {
      Stop();
      _task->RequestRun();
      return;
    }
    if (_stream.IsTls()) {
      _resume.store(true, std::memory_order_release);
      auto* writer = _writer_task.load(std::memory_order_acquire);
      if (writer != nullptr &&
          _sender.load(std::memory_order_relaxed) == Sender::Task) {
        writer->RequestRun();
        return;
      }
    } else {
      _send_written.fetch_add(_view_bytes, std::memory_order_release);
      if (message::SequenceView next; _send.FlushDone(next)) {
        WriteViews(next);
      }
    }
    _task->RequestRun();
  }

  template<typename MakeOnWritten>
  Status TryWriteLocked(MakeOnWritten make_on_written) {
    absl::MutexLockMaybe lock{_stream.IsTls() ? &_tls_lock : nullptr};
    const auto status = _stream.TryWrite();
    if (status == Status::Again) {
      _stream.ArmWrite(make_on_written());
    }
    return status;
  }

  yaclib::Future<> WriterLoop() {
    const auto pin = Pin();
    co_await _writer->Park();
    while (!_writer_stop.load(std::memory_order_acquire)) {
      const auto written = _send_written.load(std::memory_order_relaxed);
      Poll();
      if (_send_written.load(std::memory_order_relaxed) != written) {
        _task->RequestRun();
      }
      co_await _writer->Park();
    }
    _writer_done.store(true, std::memory_order_release);
    _task->RequestRun();
    _writer->Finish();
    co_return {};
  }

  bool FlushCipher() {
    if (_stream.WriteArmed() || _stream.PendingOutput() == 0) {
      return true;
    }
    switch (TryWriteLocked([this] {
      return [this, pin = Pin()](const asio_ns::error_code& ec, size_t) {
        if (ec) {
          Stop();
        }
        _task->RequestRun();
      };
    })) {
      case Status::Done:
      case Status::Again:
        return true;
      default:
        Stop();
        return false;
    }
  }

  void SetQueryDeadline(int64_t ticks) {
    if (_query_deadline.load(std::memory_order_relaxed) != 0) {
      return;
    }
    const auto left =
      duckdb::TimePoint::ToNanos(ticks - duckdb::TimePoint::Now());
    const auto at = (Clock::now() + std::chrono::nanoseconds{left})
                      .time_since_epoch()
                      .count();
    _query_deadline.store(at, std::memory_order_seq_cst);
    if (!_query_timer_running.exchange(true, std::memory_order_seq_cst)) {
      asio_ns::post(_stream.Lowest().get_executor(),
                    [this, pin = Pin()] { WaitQueryTimer(); });
    } else if (at < _query_timer_at.load(std::memory_order_seq_cst)) {
      asio_ns::post(_stream.Lowest().get_executor(),
                    [this, pin = Pin()] { _query_timer.cancel(); });
    }
  }

  void WaitQueryTimer() {
    const auto at = _query_deadline.load(std::memory_order_seq_cst);
    if (at == 0 || SendBroken()) {
      _query_timer_running.store(false, std::memory_order_seq_cst);
      if (_query_deadline.load(std::memory_order_seq_cst) != 0 &&
          !SendBroken() &&
          !_query_timer_running.exchange(true, std::memory_order_seq_cst)) {
        WaitQueryTimer();
      }
      return;
    }
    _query_timer_at.store(at, std::memory_order_seq_cst);
    if (_query_deadline.load(std::memory_order_seq_cst) != at) {
      WaitQueryTimer();
      return;
    }
    _query_timer.expires_at(Clock::time_point{Clock::duration{at}});
    _query_timer.async_wait([this, pin = Pin()](const asio_ns::error_code& ec) {
      auto at = _query_deadline.load(std::memory_order_acquire);
      if (!ec && at != 0 && Clock::now().time_since_epoch().count() >= at &&
          _query_deadline.compare_exchange_strong(at, 0,
                                                  std::memory_order_acq_rel)) {
        _task->RequestRun();
      }
      WaitQueryTimer();
    });
  }

  void WaitTimer() {
    const auto at = _deadline.load(std::memory_order_acquire);
    if (at == 0 || SendBroken()) {
      _timer_running.store(false, std::memory_order_release);
      if (_deadline.load(std::memory_order_acquire) != 0 && !SendBroken() &&
          !_timer_running.exchange(true, std::memory_order_acq_rel)) {
        WaitTimer();
      }
      return;
    }
    _timer.expires_at(Clock::time_point{Clock::duration{at}});
    _timer.async_wait([this, pin = Pin()](const asio_ns::error_code& ec) {
      if (ec) {
        _timer_running.store(false, std::memory_order_release);
        return;
      }
      const auto at = _deadline.load(std::memory_order_acquire);
      if (at != 0 && Clock::now().time_since_epoch().count() >= at) {
        _deadline.store(0, std::memory_order_release);
        Self().OnDeadline();
      }
      WaitTimer();
    });
  }

  asio_ns::steady_timer _timer;
  std::atomic<int64_t> _deadline{0};
  std::atomic<bool> _timer_running{false};
  asio_ns::steady_timer _query_timer;
  std::atomic<int64_t> _query_deadline{0};
  std::atomic<int64_t> _query_timer_at{0};
  std::atomic<bool> _query_timer_running{false};
  std::atomic<bool> _read_failed{false};
  std::atomic<uint32_t> _io_pins{1};
  std::atomic<Resumable*> _reader{nullptr};
  std::atomic<size_t> _read_block{kReadBlock};
  std::atomic<size_t> _read_chunk{0};
  std::atomic<bool> _read_ahead{false};
  std::atomic<size_t> _message_end{0};
  std::atomic<bool> _resume{false};
  size_t _view_bytes = 0;
  std::atomic<Sender> _sender{Sender::Caller};
  absl::Mutex _tls_lock;
  std::shared_ptr<CpuResumer> _writer;
  std::atomic<CpuResumer*> _writer_task{nullptr};
  yaclib::Future<> _writer_loop;
  std::atomic<bool> _writer_stop{false};
  std::atomic<bool> _writer_done{false};
  std::optional<std::string> _proxy_client;
  uint16_t _proxy_port = 0;
  bool _remote_read = false;
  std::optional<asio_ns::ip::address> _remote;
  uint16_t _remote_port = 0;
  std::optional<asio_ns::ip::address> _client;
  uint16_t _client_port = 0;
  int _local_family = AF_UNSPEC;
  std::optional<asio_ns::ip::address> _local;
  uint16_t _local_port = 0;
  pg::SslFacts _tls;
};

}  // namespace sdb::network
