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

#include <absl/container/inlined_vector.h>
#include <openssl/ssl.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iresearch/network/asio_ns.hpp>
#include <iresearch/network/io_executor.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>

namespace irs::network {

using Clock = std::chrono::steady_clock;

struct TlsOptions {
  bool verify = true;
  std::string_view ca_file;
};

// A byte stream whose CPU work -- TLS and whatever parses its bytes -- runs on
// the calling thread. The io threads only complete the connect, read and write
// that would block it.
class Stream final {
 public:
  using Socket = asio_ns::generic::stream_protocol::socket;

  static constexpr size_t kInputSize = 64 * 1024;

  explicit Stream(IoExecutor& io);
  ~Stream();

  Stream(const Stream&) = delete;
  Stream& operator=(const Stream&) = delete;

  // Every wait fails after `stall` without progress or at `deadline`.
  void SetTimeouts(Clock::duration stall, Clock::time_point deadline =
                                            Clock::time_point::max()) noexcept {
    _stall = stall;
    _deadline = deadline;
  }

  bool Connect(std::string_view host, uint16_t port);
  bool StartTls(std::string_view host, uint16_t port,
                const TlsOptions& options);

  bool IsOpen() const noexcept { return _socket.is_open(); }
  bool IsTls() const noexcept { return _ssl != nullptr; }
  bool Alive();
  void Close() noexcept;

  // Bytes read into `into`, 0 at the end of the stream, -1 on failure.
  ptrdiff_t ReadSome(std::span<char> into);
  bool ReadExactly(std::span<char> into);
  bool Write(std::span<const asio_ns::const_buffer> pieces);

  size_t BytesSent() const noexcept { return _sent; }
  size_t BytesReceived() const noexcept { return _received; }
  bool TimedOut() const noexcept { return _timed_out; }
  const std::string& Error() const noexcept { return _error; }

 private:
  friend struct TlsGlue;

  template<typename Initiate>
  asio_ns::error_code Await(Initiate&& initiate, size_t& bytes);

  size_t TakeInput(char* out, size_t size) noexcept;
  int ReadCipher(char* out, int size, BIO* bio);
  int WriteCipher(const char* in, int size);
  bool FillInput();
  using Buffers = absl::InlinedVector<asio_ns::const_buffer, 8>;
  bool SendAll(Buffers& rest);
  bool Flush();
  template<typename Op>
  int RunTls(Op&& op);
  bool Fail(std::string_view what);
  bool Fail(std::string_view what, const asio_ns::error_code& ec);

  Socket _socket;
  SSL* _ssl = nullptr;
  std::unique_ptr<char[]> _input;
  size_t _input_begin = 0;
  size_t _input_end = 0;
  bool _input_eof = false;
  bool _timed_out = false;
  Clock::duration _stall = Clock::duration::max();
  Clock::time_point _deadline = Clock::time_point::max();
  asio_ns::error_code _io_ec;
  const char* _io_what = "";
  std::string _output;
  std::string _peer;
  std::string _error;
  size_t _sent = 0;
  size_t _received = 0;
};

}  // namespace irs::network
