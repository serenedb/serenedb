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

#include <absl/base/thread_annotations.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>
#include <openssl/ssl.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/fault_points.hpp"
#include "server/network/io/asio_ns.hpp"
#include "server/network/io/executor.hpp"

namespace irs::network {

using Clock = std::chrono::steady_clock;

struct TlsOptions {
  bool verify = true;
  bool verify_host = true;
  bool sni = true;
  std::string_view ca_file;
  std::string_view crl_file;
  std::string_view crl_dir;
  std::string_view cert_file;
  std::string_view key_file;
  std::string_view key_password;
  std::string_view alpn;
  int32_t min_version = 0;
  int32_t max_version = 0;
};

std::string EndPointBinding(X509* certificate);

class Stream final {
 public:
  using Socket = asio_ns::generic::stream_protocol::socket;
  using Pieces = std::vector<asio_ns::const_buffer>;

  enum class Status : uint8_t {
    Done,
    Again,
    End,
    Failed,
  };

  static constexpr size_t kInputSize = 64 * 1024;
  static constexpr size_t kWarmBytes = 32 * 1024;

  explicit Stream(IoExecutor& io);
  ~Stream();

  Stream(const Stream&) = delete;
  Stream& operator=(const Stream&) = delete;

  Socket& Lowest() noexcept { return _socket; }
  IoExecutor& Executor() noexcept { return _io; }
  bool IsOpen() const noexcept { return _socket.is_open(); }
  bool IsTls() const noexcept { return _ssl != nullptr; }
  bool ReadsInto() const noexcept { return _tls_lock || (!_ssl && !_injected); }
  void DecryptOnIo(absl::Mutex& lock) noexcept { _tls_lock = &lock; }
  void LimitLastRecord(size_t bytes) noexcept { _last_record = bytes; }
  SSL* Tls() const noexcept { return _ssl; }
  void Close() noexcept;

  void SetTimeouts(
    Clock::duration stall,
    Clock::time_point deadline = Clock::time_point::max(),
    Clock::duration interrupt_grace = Clock::duration::zero()) noexcept {
    _stall = stall;
    _deadline = deadline;
    _interrupt_grace = interrupt_grace;
  }

  bool Connect(std::string_view host, uint16_t port);
  bool Connect(const asio_ns::ip::tcp::endpoint& remote,
               const asio_ns::ip::address& local);
  bool ConnectUnix(std::string_view path);
  bool StartTls(std::string_view host, uint16_t port,
                const TlsOptions& options);
  bool CertificateRequested() const noexcept { return _certificate_requested; }
  bool Alive();
  Status ReadUntil(std::span<char> into, Clock::time_point until, size_t& read);
  Status ReadUntil(std::span<char> into, Clock::time_point until, size_t& read,
                   absl::FunctionRef<bool(std::span<const char>)> enough);
  void HoldReads() noexcept;
  void KeepUnread(size_t low_water, size_t chunk) noexcept {
    if (_cipher_chunk == 0) {
      _cipher_budget = chunk;
    }
    _cipher_chunk = chunk;
    _keep_low_water = low_water;
    LowWater(low_water);
  }
  void ReadAll() noexcept {
    if (_cipher_chunk == 0 && _keep_low_water == 1) {
      return;
    }
    _cipher_chunk = 0;
    _cipher_budget = std::numeric_limits<size_t>::max();
    _keep_low_water = 1;
    LowWater(1);
  }
  void Wake();
  void Interrupt();
  ptrdiff_t ReadSome(std::span<char> into);
  bool ReadExactly(std::span<char> into);
  bool Write(std::span<const asio_ns::const_buffer> pieces);
  bool Write();
  Status WriteUntil(Clock::time_point until);

  Pieces& Outgoing() noexcept { return _outgoing; }

  bool AcceptTls(SSL_CTX* context);
  void Inject(std::span<const char> bytes);
  Status TryHandshake();
  Status TryRead(std::span<char> into, size_t& read);
  Status TryWrite();
  size_t PendingOutput() const noexcept {
    return _output.size() - _output_sent;
  }
  bool ReadArmed() const noexcept {
    return _read_armed.load(std::memory_order_acquire);
  }
  bool WriteArmed() const noexcept {
    return _write_armed.load(std::memory_order_acquire);
  }

  template<typename Deliver, typename Handler>
  void ArmRead(std::span<char> into, Deliver&& deliver, Handler&& handler) {
    LowWater(_keep_low_water);
    _read_armed.store(true, std::memory_order_relaxed);
    if (_tls_lock) {
      TlsReadOp<std::decay_t<Deliver>, std::decay_t<Handler>> op{
        this, into, std::forward<Deliver>(deliver),
        std::forward<Handler>(handler)};
      if (TlsBuffered()) {
        asio_ns::post(_socket.get_executor(),
                      [op = std::move(op)] mutable { op({}, 0); });
      } else {
        WaitReadable(std::move(op));
      }
      return;
    }
    ReadOp<std::decay_t<Deliver>, std::decay_t<Handler>> op{
      this, std::forward<Deliver>(deliver), std::forward<Handler>(handler)};
    if (!ReadsInto()) {
      WaitReadable(std::move(op));
      return;
    }
    _socket.async_read_some(asio_ns::buffer(into.data(), into.size()),
                            std::move(op));
  }

  template<typename Handler>
  void ArmWrite(Handler&& handler) {
    _write_armed.store(true, std::memory_order_relaxed);
    auto done = [this, handler = std::forward<Handler>(handler)](
                  const asio_ns::error_code& ec, size_t written) mutable {
      SDB_PARK_ONCE_ON_FAILURE("pause_write_completed");
      _sent += written;
      if (_ssl) {
        _inflight.clear();
      } else {
        _outgoing.clear();
        _outgoing_begin = 0;
      }
      _write_armed.store(false, std::memory_order_release);
      handler(ec, written);
    };
    if (_ssl) {
      _inflight.swap(_output);
      const auto sent = std::exchange(_output_sent, 0);
      asio_ns::async_write(
        _socket,
        asio_ns::buffer(_inflight.data() + sent, _inflight.size() - sent),
        std::move(done));
    } else {
      asio_ns::async_write(
        _socket,
        std::span<const asio_ns::const_buffer>{_outgoing}.subspan(
          _outgoing_begin),
        std::move(done));
    }
  }

  void Cancel() noexcept;

  size_t BytesSent() const noexcept { return _sent; }
  size_t BytesReceived() const noexcept { return _received; }
  bool TimedOut() const noexcept { return _timed_out; }
  const std::string& Error() const noexcept { return _error; }
  const asio_ns::error_code& ErrorCode() const noexcept { return _code; }
  bool Fail(std::string_view what);
  bool Fail(std::string_view what, const asio_ns::error_code& ec);

 private:
  friend struct TlsGlue;

  template<typename Deliver, typename Handler>
  struct ReadOp {
    Stream* stream;
    Deliver deliver;
    Handler handler;

    void operator()(const asio_ns::error_code& ec, size_t read) {
      stream->_received += read;
      const std::span<char> next = deliver(ec, read);
      if (next.empty()) {
        stream->_read_armed.store(false, std::memory_order_release);
        handler(ec, read);
        return;
      }
      handler(ec, read);
      auto& socket = stream->_socket;
      socket.async_read_some(asio_ns::buffer(next.data(), next.size()),
                             std::move(*this));
    }
  };

  template<typename Deliver, typename Handler>
  struct TlsReadOp {
    Stream* stream;
    std::span<char> into;
    Deliver deliver;
    Handler handler;

    void operator()(const asio_ns::error_code& ec, size_t) {
      if (stream->_cipher_chunk != 0) {
        stream->_cipher_budget = stream->_cipher_chunk;
      }
      auto code = ec;
      for (;;) {
        size_t read = 0;
        auto status = Status::Done;
        bool contended = false;
        if (!code) {
          status = stream->DecryptInto(into, read, contended);
          if (read == 0 && !contended) {
            if (status == Status::Again) {
              stream->WaitReadable(std::move(*this));
              return;
            }
            if (status == Status::End) {
              code = asio_ns::error::eof;
            } else {
              code = asio_ns::error::connection_aborted;
            }
          }
        }
        const std::span<char> next =
          read == 0 && contended ? std::span<char>{} : deliver(code, read);
        if (next.empty() || contended) {
          stream->_read_armed.store(false, std::memory_order_release);
          handler(code, read);
          return;
        }
        handler(code, read);
        into = next;
        if (status == Status::Again) {
          stream->WaitReadable(std::move(*this));
          return;
        }
      }
    }
  };

  template<typename Handler>
  void WaitFor(asio_ns::socket_base::wait_type what, Handler&& handler) {
    _socket.async_wait(
      what, [handler = std::forward<Handler>(handler)](
              const asio_ns::error_code& ec) mutable { handler(ec, 0); });
  }

  template<typename Handler>
  void WaitReadable(Handler&& handler) {
    WaitFor(asio_ns::socket_base::wait_read, std::forward<Handler>(handler));
  }

  template<typename Handler>
  void WaitWritable(Handler&& handler) {
    WaitFor(asio_ns::socket_base::wait_write, std::forward<Handler>(handler));
  }

  template<typename Enough, typename Handler>
  struct FillOp;

  template<typename Arm>
  asio_ns::error_code AwaitUntil(Arm&& arm, Clock::time_point deadline,
                                 size_t& bytes, bool& expired);
  template<typename Arm>
  asio_ns::error_code Await(Arm&& arm, size_t& bytes);
  template<typename Arm>
  asio_ns::error_code AwaitWakeable(Arm&& arm, Clock::time_point until,
                                    size_t& bytes, bool& expired);
  asio_ns::error_code AwaitRead(std::span<char> into, size_t& read);
  asio_ns::error_code AwaitFill(std::span<char> into, size_t& read) {
    return AwaitRead(into.first(std::min<size_t>(into.size(), 1)), read);
  }
  asio_ns::error_code AwaitWritable();
  Status Send(std::span<const asio_ns::const_buffer>& rest, size_t& skip);
  bool ReadFull(std::span<char> into);
  void Progressed() noexcept;
  void LowWater(size_t bytes) noexcept;
  bool TakeWoken();
  bool Stopped() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_wake_mutex);
  void CancelWait() noexcept;
  void PostWakeCancel() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_wake_mutex);
  void AwaitWakeCancels() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_wake_mutex);
  asio_ns::error_code Open(
    const asio_ns::generic::stream_protocol::endpoint& endpoint,
    const asio_ns::generic::stream_protocol::endpoint* local = nullptr);
  bool FailErrno(std::string_view what, int error);
  bool Settle();
  Status RunTls(int result);
  Status DecryptInto(std::span<char> into, size_t& read, bool& contended);
  bool TlsBuffered();
  size_t TakeInput(char* out, size_t size) noexcept;
  int ReadCipher(char* out, int size, BIO* bio);
  int WriteCipher(const char* in, int size);
  bool StartSsl(SSL_CTX* context);

  IoExecutor& _io;
  Socket _socket;
  SSL* _ssl = nullptr;
  absl::Mutex* _tls_lock = nullptr;
  std::unique_ptr<char[]> _input;
  size_t _input_begin = 0;
  size_t _input_end = 0;
  bool _input_eof = false;
  bool _injected = false;
  bool _timed_out = false;
  bool _certificate_requested = false;
  bool _wait_canceled = false;
  std::atomic<bool> _read_armed = false;
  std::atomic<bool> _write_armed = false;
  absl::Mutex _wake_mutex;
  size_t _wake_cancels ABSL_GUARDED_BY(_wake_mutex) = 0;
  bool _waiting ABSL_GUARDED_BY(_wake_mutex) = false;
  bool _woken ABSL_GUARDED_BY(_wake_mutex) = false;
  bool _blocked ABSL_GUARDED_BY(_wake_mutex) = false;
  bool _interrupted ABSL_GUARDED_BY(_wake_mutex) = false;
  Clock::duration _stall = Clock::duration::max();
  Clock::time_point _deadline = Clock::time_point::max();
  Clock::duration _interrupt_grace = Clock::duration::zero();
  std::atomic<Clock::rep> _progress = 0;
  int _low_water = 1;
  size_t _keep_low_water = 1;
  size_t _cipher_chunk = 0;
  size_t _cipher_budget = std::numeric_limits<size_t>::max();
  size_t _last_record = std::numeric_limits<size_t>::max();
  int _io_errno = 0;
  const char* _io_what = "";
  asio_ns::error_code _code;
  Pieces _outgoing;
  size_t _outgoing_begin = 0;
  std::string _output;
  size_t _output_sent = 0;
  std::string _inflight;
  std::string _peer;
  std::string _error;
  size_t _sent = 0;
  size_t _received = 0;
};

}  // namespace irs::network
