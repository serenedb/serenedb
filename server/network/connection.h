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

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <yaclib/async/future.hpp>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/await_on.hpp>
#include <yaclib/coro/future.hpp>
#include <yaclib/coro/task.hpp>

#include "network/cancel_registry.h"
#include "network/cpu_resumer.h"
#include "network/gate.h"
#include "network/io_context.h"
#include "network/pg/ident_client.h"
#include "network/pg/login.h"
#include "network/pg/tls_peer.h"
#include "network/proxy_protocol.h"
#include "network/send_gate.h"
#include "network/socket.h"
#include "pg/progress_registry.h"
#include "runtime/runtime.h"
#include "server/utils/asio_ns.h"
#include "server/utils/message_buffer.h"

namespace sdb::network {

// Socket read size: bytes each recv asks the kernel for (the Reserve
// granularity). Distinct from the buffer chunk knobs below -- it bounds the
// syscall count for bulk recv, not buffering memory.
inline constexpr size_t kReadBlock = 16 * 1024;

// Send-side write-behind: committed bytes auto-start an async socket write once
// this many accumulate since the last write, so encoding the next rows overlaps
// the write of the earlier ones. 64K measured best across narrow / wide /
// nested results (drift-cancelled interleaved sweep): near-peak everywhere,
// while 256K only gains wide results ~2% and costs narrow scans ~9% plus the
// most memory.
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

// Per-read HTTP inactivity timeouts: bound how long one async socket read may
// stall so a slow/idle client cannot pin an io thread (slow-loris). Re-armed
// around each read; the keep-alive value applies while waiting for the first
// byte of the next request.
// Mutable so --http_*_timeout / --idle_session_timeout can override them once
// at startup (Server::start), before any acceptor runs.
inline std::chrono::steady_clock::duration gHttpHeaderTimeout =
  std::chrono::seconds{10};
inline std::chrono::steady_clock::duration gHttpKeepAliveTimeout =
  std::chrono::seconds{75};
inline std::chrono::steady_clock::duration gHttpBodyTimeout =
  std::chrono::seconds{30};

// The full-duplex byte transport shared by every protocol session (pg-wire,
// HTTP). It owns the socket, the io->duck recv channel, the write-behind send
// pipe, the single SessionTask host, and the send backpressure -- everything
// below the protocol's framing. A session derives via CRTP, supplies its own
// framing + SessionMain body on top, and provides one hook (OnSendPoison) for
// any extra wake it owes when the writer dies.
//
// The two perf seams live here, once: (1) write-behind -- _send auto-flushes at
// kSendFlushSize into a single-slot view the io-pinned SendWriter drains, so
// encoding overlaps the socket write; (2) the lazy writer-progress wake -- a
// recv-parked session pays no per-flush worker wake, and SendWriter only
// RequestRun()s the task when it armed interest (the _send_waiter Dekker pair,
// seq_cst-fenced against ArmSendWaiter). Touch these only with both invariants
// in mind.
template<SocketKind Kind, typename Session>
class Transport : public TransportBase {
 public:
  explicit Transport(IoExecutor& exec)
    requires(Kind == SocketKind::Tcp || Kind == SocketKind::Unix)
    : _socket{exec.Context()}, _ioexec{&exec}, _task{MakeResumer()} {
    _recv.UsePool(&_recv_chunks);
  }

  Transport(IoExecutor& exec, asio_ns::ssl::context& ssl)
    requires(Kind == SocketKind::Ssl || Kind == SocketKind::MaybeTls ||
             Kind == SocketKind::Client)
    : _socket{exec.Context(), ssl}, _ioexec{&exec}, _task{MakeResumer()} {
    _recv.UsePool(&_recv_chunks);
  }

  void Close() noexcept { _socket.Close(); }
  auto& Lowest() noexcept { return _socket.Lowest(); }

  yaclib::Task<std::string> PeerName() {
    if constexpr (Kind == SocketKind::Unix) {
      const auto uid = pg::PeerUid(_socket.Lowest().native_handle());
      if (!uid) {
        SDB_INFO(GENERAL, "could not get peer credentials: ", strerror(errno));
        co_return {};
      }
      co_return co_await OffIo([uid = *uid] { return pg::LocalUserName(uid); });
    }
    co_return {};
  }

  // Begin teardown. Any of the three coroutines calls this on its terminal
  // condition (recv EOF/error, send error, cpu side finished), and
  // CancelToken::Terminate at pg_terminate_backend / server shutdown;
  // idempotent and cross-thread safe. Marks stopping once and wakes all three
  // so they unwind. The socket is closed by SendWriter on the io worker when
  // it sees the stop -- never cross-thread, never via a side-channel post.
  void Stop() final {
    if (_stopping.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    _write_gate.Kick();
    _producer_gate.Kick();
    _task->RequestRun();
    static_cast<Session*>(this)->OnStop();
  }

 protected:
  template<typename Func>
  yaclib::Task<std::invoke_result_t<Func>> OffIo(Func func) {
    auto future = Runtime::Get().Run(std::move(func));
    co_await yaclib::AwaitOn(*_ioexec, future);
    co_return co_await std::move(future);
  }

  template<typename V>
  yaclib::Task<V> RunOnIo(yaclib::Task<V> task) {
    return ParkUntil(std::move(task).ToFuture(*_ioexec).On(nullptr));
  }

  template<typename Func>
  yaclib::Task<std::invoke_result_t<Func>> OffTask(Func func) {
    return ParkUntil(Runtime::Get().Run(std::move(func)).On(nullptr));
  }

  yaclib::Task<std::string> QueryClientIdent(
    std::chrono::milliseconds timeout) {
    if constexpr (Kind != SocketKind::Unix && Kind != SocketKind::Client) {
      auto& socket = _socket.Lowest();
      asio_ns::error_code remote_ec;
      asio_ns::error_code local_ec;
      const auto remote = socket.remote_endpoint(remote_ec);
      const auto local = socket.local_endpoint(local_ec);
      if (!_proxy_client && !remote_ec && !local_ec) {
        co_return co_await pg::QueryIdent(_ioexec->Context(), local, remote,
                                          timeout);
      }
      SDB_INFO(GENERAL, "ident authentication needs a direct TCP connection");
    }
    co_return {};
  }

  void ReleaseWriters() {
    if (!_send_gate.Blocked()) {
      return;
    }
    ArmSendWaiter();
    if (_send_gate.Release(SendBroken())) {
      DisarmSendWaiter();
    }
  }

  // Kicks the send writer without waiting -- the hot path. Response bytes drain
  // to the socket concurrently with whatever the session does next.
  void KickSend() {
    if (HasUnsentBytes()) {
      _send.Flush();
    }
  }
  bool HasUnsentBytes() const {
    return _send.TotalCommitted() !=
           _send_written.load(std::memory_order_acquire);
  }
  bool SendBroken() const { return _stopping.load(std::memory_order_acquire); }

  // Session-side producer fullness check; only valid while the session owns the
  // _send producer role (a direct-mode wire drive publishes its own counter).
  bool OverSendHighWater() const {
    return _send.TotalCommitted() -
             _send_written.load(std::memory_order_acquire) >
           kSendHighWater;
  }

  // The committed bytes auto-flushed by _send arm the single writer slot and
  // wake the io-pinned SendWriter.
  void OnSendViewReady(message::SequenceView view) {
    _write_view = view;
    _write_armed.store(true, std::memory_order_release);
    _write_gate.Kick();
  }

  // The fence orders the waiter-store before the caller's condition re-check
  // loads (SendWriter fences between its progress-store and the waiter-load);
  // one side always sees the other, so parking after a final re-check is safe.
  void ArmSendWaiter() {
    _send_waiter.store(_send_written.load(std::memory_order_relaxed),
                       std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_seq_cst);
  }
  void DisarmSendWaiter() {
    _send_waiter.store(kSendWaiterIdle, std::memory_order_relaxed);
  }

  // Duck-side parks of the SessionTask: pause while the client is slower than
  // the serializer / until everything committed reached the socket.
  yaclib::Task<> AwaitSendBelowHighWater() {
    ArmSendWaiter();
    while (_send.TotalCommitted() -
               _send_written.load(std::memory_order_acquire) >
             kSendHighWater &&
           !SendBroken()) {
      co_await _task->Park();
    }
    DisarmSendWaiter();
    co_return {};
  }
  yaclib::Task<> DrainSendOnTask() {
    KickSend();
    ArmSendWaiter();
    while (HasUnsentBytes() && !SendBroken()) {
      co_await _task->Park();
    }
    DisarmSendWaiter();
    co_return {};
  }
  // io-side drain (the pre-handoff phase, before the SessionTask exists):
  // forces a flush and awaits until the socket accepted everything committed.
  yaclib::Task<> Flush() {
    KickSend();
    while (HasUnsentBytes() && !SendBroken()) {
      co_await _producer_gate.Wait(*_ioexec);
    }
    co_return {};
  }

  // Parks the SessionTask until the recv producer commits bytes beyond `seen`,
  // the readable end taken before the caller inspected the bytes (false =
  // connection broken). The refresh pairs with the pump's CommitWrite +
  // RequestRun.
  yaclib::Task<bool> AwaitMoreBytes(message::BufferOffset seen) {
    while (_recv.ReadableEnd() == seen) {
      if (SendBroken()) {
        co_return false;
      }
      co_await _task->Park();
    }
    co_return true;
  }

  // HAProxy PROXY-protocol preface (v1/v2), consumed raw before any
  // TLS/framing; bytes read past the header are injected back into _recv for
  // the normal read path, or for the TLS handshake. Off is a no-op.
  yaclib::Task<bool> ReadProxyPreface(
    ProxyMode mode, std::span<const pg::hba::Subnet> proxies) {
    if (mode == ProxyMode::Off) {
      co_return true;
    }
    if constexpr (Kind != SocketKind::Unix) {
      const auto peer = ClientAddress();
      if (!peer || !pg::hba::Contains(proxies, *peer)) {
        co_return mode == ProxyMode::Optional;
      }
    }
    std::array<uint8_t, 256> tmp;
    size_t have = 0;
    for (;;) {
      auto [ec, n] =
        co_await _socket
          .ReadSomeRaw(std::span{tmp.data() + have, tmp.size() - have})
          .NoThrow();
      if (ec || n == 0) {
        co_return false;
      }
      have += n;
      const auto r =
        ParseProxyHeader(std::span<const uint8_t>{tmp.data(), have});
      if (r.status == ProxyParse::NeedMore) {
        if (have == tmp.size()) {
          co_return false;  // header longer than any valid PROXY header
        }
        continue;
      }
      if (r.status == ProxyParse::Invalid) {
        co_return false;
      }
      if (r.status == ProxyParse::NotProxy) {
        if (mode == ProxyMode::Require) {
          co_return false;
        }
        InjectRecv(tmp.data(), have);  // no header: all bytes are protocol
        co_return true;
      }
      _proxy_client = r.source_addr;
      _proxy_port = r.source_port;
      if (have > r.length) {
        InjectRecv(tmp.data() + r.length, have - r.length);
      }
      co_return true;
    }
  }

  std::optional<asio_ns::ip::address> ClientAddress() {
    if (_proxy_client) {
      asio_ns::error_code ec;
      const auto address = asio_ns::ip::make_address(*_proxy_client, ec);
      return ec ? std::nullopt
                : std::optional<asio_ns::ip::address>{
                    pg::hba::Canonical(address)};
    }
    if constexpr (Kind == SocketKind::Unix || Kind == SocketKind::Client) {
      return std::nullopt;
    } else {
      if (!_remote_read) {
        SDB_ASSERT(!_handed_off);
        _remote_read = true;
        asio_ns::error_code ec;
        const auto remote = _socket.Lowest().remote_endpoint(ec);
        if (!ec) {
          _remote = pg::hba::Canonical(remote.address());
          _remote_port = remote.port();
        }
      }
      return _remote;
    }
  }

  void CaptureNetwork() {
    SDB_ASSERT(!_handed_off);
    _client = ClientAddress();
    _client_port = _proxy_client ? _proxy_port : _remote_port;
    if constexpr (Kind != SocketKind::Unix && Kind != SocketKind::Client) {
      asio_ns::error_code ec;
      if (const auto local = _socket.Lowest().local_endpoint(ec); !ec) {
        _local = pg::hba::Canonical(local.address());
        _local_port = local.port();
      }
    }
    if constexpr (Socket<Kind>::kSslBacked) {
      if (_socket.IsTls()) {
        _tls = pg::CaptureSslFacts(_socket.TlsStream().native_handle());
      }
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
    pg::LoginPeer peer{.address = address ? *address : asio_ns::ip::address{},
                       .is_local = Kind == SocketKind::Unix && !_proxy_client,
                       .is_ssl = _socket.IsTls()};
    if constexpr (Socket<Kind>::kSslBacked) {
      if (peer.is_ssl) {
        peer.ssl = _socket.TlsStream().native_handle();
      }
    }
    return peer;
  }

  void InjectRecv(const uint8_t* data, size_t len) {
    if (len == 0) {
      return;
    }
    auto dst = _recv.Reserve(len);
    std::memcpy(dst.data(), data, len);
    _recv.CommitWrite(len);
  }

  // io-pinned writer: parked until a committed flush arms a view, then drives
  // async_write + FlushDone, overlapping the cpu coroutine's encoding. All
  // socket writes happen here (TLS-safe). Started eagerly by Run, which holds
  // the returned future and joins it at teardown -- so it runs on a raw `this`
  // kept alive by Run's owning self.
  yaclib::Future<> SendWriter() {
    // io-side close: cancels RecvLoop's pending read so it unwinds.
    absl::Cleanup close_guard = [this] {
      Stop();
      _socket.Close();
    };
    for (;;) {
      if (_stopping.load(std::memory_order_acquire) &&
          !_write_armed.load(std::memory_order_acquire)) {
        break;
      }
      co_await _write_gate.Wait(*_ioexec);
      if (_write_armed.exchange(false, std::memory_order_acq_rel)) {
        SDB_IF_FAILURE("send_writer_throw") {
          duckdb::FaultPoints::Disarm("send_writer_throw");
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("intentional debug error"));
        }
        auto [ec, bytes] = co_await _socket.Write(_write_view).NoThrow();
        if (ec) [[unlikely]] {
          Stop();  // client gone
          break;
        }
        _send_written.fetch_add(bytes, std::memory_order_release);
        // May immediately re-arm via the send callback -- the pending kick is
        // consumed by the next Wait.
        _send.FlushDone();
        if (!_handed_off) {
          _producer_gate.Kick();
        }
        // Wake the cpu task only when it declared interest (ArmSendWaiter): the
        // common request/response flow parks on recv and an unconditional wake
        // here would cost a full no-op worker frame per flush. Dekker pair with
        // ArmSendWaiter, seq_cst-fenced, so a wake is never lost.
        std::atomic_thread_fence(std::memory_order_seq_cst);
        const auto seen = _send_waiter.load(std::memory_order_relaxed);
        if (seen != kSendWaiterIdle &&
            _send_written.load(std::memory_order_relaxed) > seen) {
          _task->RequestRun();
        }
      }
    }
    co_return {};
  }

  Socket<Kind> _socket;
  // Non-owning: this session's io worker, which IS the IoExecutor.
  IoExecutor* _ioexec;

  message::ChunkPool _recv_chunks{0};
  message::Buffer _recv{kReadBlock, kWireChunkMax};
  message::Buffer _send{
    kWireChunkMin, kWireChunkMax, kSendFlushSize,
    [this](message::SequenceView view) { OnSendViewReady(view); }};

  message::SequenceView _write_view;
  std::atomic<bool> _write_armed{false};
  Gate _write_gate;
  std::atomic<size_t> _send_written{0};
  // Writer-progress wake handshake: the _send_written value the SessionTask had
  // seen when it armed interest; kSendWaiterIdle = not interested (the default,
  // so recv-parked sessions never pay a wake per flush).
  static constexpr size_t kSendWaiterIdle = std::numeric_limits<size_t>::max();
  std::atomic<size_t> _send_waiter{kSendWaiterIdle};
  // Set once by Stop() from any coroutine; every park-loop checks it to unwind.
  std::atomic<bool> _stopping{false};
  // io-side drain waker for the pre-handoff phase (Flush); also kicked by
  // SendWriter so a waiting Flush wakes.
  Gate _producer_gate;

  const duckdb::shared_ptr<CpuResumer> _task;
  SendGate _send_gate{_send_written, *_task};
  bool _handed_off = false;
  std::optional<std::string> _proxy_client;
  uint16_t _proxy_port = 0;
  bool _remote_read = false;
  std::optional<asio_ns::ip::address> _remote;
  uint16_t _remote_port = 0;
  std::optional<asio_ns::ip::address> _client;
  uint16_t _client_port = 0;
  std::optional<asio_ns::ip::address> _local;
  uint16_t _local_port = 0;
  pg::SslFacts _tls;

 private:
  template<typename V>
  yaclib::Task<V> ParkUntil(yaclib::Future<V> future) {
    yaclib::Result<V> result;
    std::atomic_bool ready = false;
    std::move(future).DetachInline([&, task = _task](yaclib::Result<V> value) {
      result = std::move(value);
      ready.store(true, std::memory_order_release);
      task->RequestRun();
    });
    while (!ready.load(std::memory_order_acquire)) {
      co_await _task->Park();
    }
    co_return std::move(result).Ok();
  }

  static duckdb::shared_ptr<CpuResumer> MakeResumer() {
    return duckdb::make_shared_ptr<CpuResumer>(
      duckdb::TaskScheduler::GetScheduler(
        irs::DuckDBEngine::Instance().instance()));
  }
};

}  // namespace sdb::network
