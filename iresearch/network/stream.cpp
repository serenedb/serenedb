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

#include <absl/base/no_destructor.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>
#include <absl/synchronization/notification.h>
#include <absl/time/time.h>
#include <openssl/err.h>
#include <openssl/x509v3.h>
#include <sys/stat.h>

#include <algorithm>
#include <cstring>
#include <iresearch/network/io_thread_pool.hpp>
#include <iresearch/network/stream.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <string>
#include <vector>

namespace irs::network {
namespace {

constexpr const char* kCaBundles[] = {
  "/etc/ssl/certs/ca-certificates.crt",
  "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
  "/etc/pki/tls/certs/ca-bundle.crt",
  "/etc/ssl/ca-bundle.pem",
  "/etc/ssl/cert.pem",
};

constexpr auto kDnsTtl = std::chrono::seconds{5};

using Endpoint = asio_ns::ip::tcp::endpoint;

struct Dns {
  struct Entry {
    std::vector<Endpoint> endpoints;
    Clock::time_point expires;
    uint32_t next = 0;
  };

  absl::Mutex mutex;
  containers::FlatHashMap<std::string, Entry> entries ABSL_GUARDED_BY(mutex);

  static Dns& Get() {
    static absl::NoDestructor<Dns> dns;
    return *dns;
  }

  asio_ns::error_code Resolve(const asio_ns::any_io_executor& executor,
                              std::string_view host, uint16_t port,
                              std::vector<Endpoint>& endpoints,
                              uint32_t& first) {
    auto key = absl::StrCat(host, ":", port);
    const auto now = Clock::now();
    {
      absl::MutexLock lock{&mutex};
      if (auto it = entries.find(key);
          it != entries.end() && it->second.expires > now) {
        endpoints = it->second.endpoints;
        first = it->second.next++;
        return {};
      }
    }
    asio_ns::error_code ec;
    asio_ns::ip::tcp::resolver resolver{executor};
    asio_ns::ip::tcp::resolver::results_type results;
    {
      duckdb::TaskScheduler::BlockingScope blocking;
      results =
        resolver.resolve(host, std::to_string(port),
                         asio_ns::ip::tcp::resolver::numeric_service, ec);
    }
    if (ec) {
      return ec;
    }
    endpoints.clear();
    for (const auto& result : results) {
      endpoints.push_back(result.endpoint());
    }
    first = 0;
    absl::MutexLock lock{&mutex};
    auto& entry = entries[std::move(key)];
    entry.endpoints = endpoints;
    entry.expires = now + kDnsTtl;
    entry.next = 1;
    return {};
  }
};

int PeerIndex() {
  static const int index =
    SSL_get_ex_new_index(0, nullptr, nullptr, nullptr, nullptr);
  return index;
}

struct Tls {
  absl::Mutex mutex;
  containers::FlatHashMap<std::string, SSL_CTX*> contexts
    ABSL_GUARDED_BY(mutex);
  containers::FlatHashMap<std::string, SSL_SESSION*> sessions
    ABSL_GUARDED_BY(mutex);

  static Tls& Get() {
    static absl::NoDestructor<Tls> tls;
    return *tls;
  }

  SSL_CTX* Context(const TlsOptions& options, std::string& error);

  SSL_SESSION* FindSession(const std::string& peer) {
    absl::MutexLock lock{&mutex};
    auto it = sessions.find(peer);
    if (it == sessions.end()) {
      return nullptr;
    }
    SSL_SESSION_up_ref(it->second);
    return it->second;
  }

  void StoreSession(const std::string& peer, SSL_SESSION* session) {
    absl::MutexLock lock{&mutex};
    auto [it, inserted] = sessions.try_emplace(peer, session);
    if (!inserted) {
      SSL_SESSION_free(it->second);
      it->second = session;
    }
  }
};

}  // namespace

struct TlsGlue {
  static int Read(BIO* bio, char* out, int size) {
    BIO_clear_retry_flags(bio);
    return static_cast<Stream*>(BIO_get_data(bio))->ReadCipher(out, size, bio);
  }

  static int Write(BIO* bio, const char* in, int size) {
    BIO_clear_retry_flags(bio);
    return static_cast<Stream*>(BIO_get_data(bio))->WriteCipher(in, size);
  }

  static long Control(BIO*, int command, long, void*) {
    return command == BIO_CTRL_FLUSH ? 1 : 0;
  }

  static BIO_METHOD* Method() {
    static BIO_METHOD* method = [] {
      auto* result = BIO_meth_new(BIO_get_new_index() | BIO_TYPE_SOURCE_SINK,
                                  "serenedb stream");
      BIO_meth_set_read(result, &Read);
      BIO_meth_set_write(result, &Write);
      BIO_meth_set_ctrl(result, &Control);
      return result;
    }();
    return method;
  }

  static int OnNewSession(SSL* ssl, SSL_SESSION* session) {
    auto* stream = static_cast<Stream*>(SSL_get_ex_data(ssl, PeerIndex()));
    if (stream == nullptr) {
      return 0;
    }
    Tls::Get().StoreSession(stream->_peer, session);
    return 1;
  }
};

namespace {

SSL_CTX* Tls::Context(const TlsOptions& options, std::string& error) {
  auto key = absl::StrCat(options.verify ? "1" : "0", options.ca_file);
  if (options.verify && !options.ca_file.empty()) {
    struct stat info;
    if (::stat(std::string{options.ca_file}.c_str(), &info) != 0) {
      error =
        absl::StrCat("error setting certificate verify locations: CAfile: ",
                     options.ca_file);
      return nullptr;
    }
    absl::StrAppend(&key, ":", info.st_ino, ":", info.st_size, ":",
                    info.st_mtim.tv_sec, ".", info.st_mtim.tv_nsec);
  }
  absl::MutexLock lock{&mutex};
  if (auto it = contexts.find(key); it != contexts.end()) {
    return it->second;
  }
  SSL_CTX* context = SSL_CTX_new(TLS_client_method());
  if (context == nullptr) {
    error = "SSL: could not create a context";
    return nullptr;
  }
  SSL_CTX_set_min_proto_version(context, TLS1_2_VERSION);
  SSL_CTX_set_options(context, SSL_OP_IGNORE_UNEXPECTED_EOF |
                                 SSL_OP_NO_COMPRESSION |
                                 SSL_OP_NO_RENEGOTIATION);
  SSL_CTX_set_session_cache_mode(
    context, SSL_SESS_CACHE_CLIENT | SSL_SESS_CACHE_NO_INTERNAL_STORE);
  SSL_CTX_sess_set_new_cb(context, &TlsGlue::OnNewSession);
  if (options.verify) {
    SSL_CTX_set_verify(context, SSL_VERIFY_PEER, nullptr);
    X509_STORE_set_flags(SSL_CTX_get_cert_store(context),
                         X509_V_FLAG_PARTIAL_CHAIN);
    if (!options.ca_file.empty()) {
      if (SSL_CTX_load_verify_locations(
            context, std::string{options.ca_file}.c_str(), nullptr) != 1) {
        SSL_CTX_free(context);
        error =
          absl::StrCat("error setting certificate verify locations: CAfile: ",
                       options.ca_file);
        return nullptr;
      }
    } else {
      const auto* bundle = std::find_if(
        std::begin(kCaBundles), std::end(kCaBundles), [](const char* path) {
          struct stat info;
          return ::stat(path, &info) == 0;
        });
      if (bundle == std::end(kCaBundles) ||
          SSL_CTX_load_verify_locations(context, *bundle, nullptr) != 1) {
        SSL_CTX_set_default_verify_paths(context);
      }
    }
  }
  contexts.emplace(std::move(key), context);
  return context;
}

}  // namespace

Stream::Stream(IoExecutor& io) : _socket{io.Context()} {}

Stream::~Stream() { Close(); }

void Stream::Close() noexcept {
  if (_ssl != nullptr) {
    SSL_free(_ssl);
    _ssl = nullptr;
  }
  asio_ns::error_code ignored;
  _socket.close(ignored);
  _input_begin = 0;
  _input_end = 0;
  _input_eof = false;
  _timed_out = false;
  _io_ec.clear();
  _output.clear();
}

bool Stream::Fail(std::string_view what) {
  _error.assign(what);
  return false;
}

bool Stream::Fail(std::string_view what, const asio_ns::error_code& ec) {
  if (ec == asio_ns::error::timed_out && _timed_out) {
    return Fail("Timeout was reached");
  }
  _error = absl::StrCat(what, ": ", ec.message());
  return false;
}

template<typename Initiate>
asio_ns::error_code Stream::Await(Initiate&& initiate, size_t& bytes) {
  SDB_ASSERT(!IoThreadPool::OnIoThread());
  struct Completion {
    absl::Notification done;
    asio_ns::error_code ec;
    size_t bytes = 0;
  } completion;
  initiate([&completion](const asio_ns::error_code& ec, size_t n) {
    completion.ec = ec;
    completion.bytes = n;
    completion.done.Notify();
  });
  auto deadline = _deadline;
  if (_stall != Clock::duration::max()) {
    deadline = std::min(deadline, Clock::now() + _stall);
  }
  {
    duckdb::TaskScheduler::BlockingScope blocking;
    if (deadline == Clock::time_point::max()) {
      completion.done.WaitForNotification();
    } else if (!completion.done.WaitForNotificationWithTimeout(
                 absl::FromChrono(deadline - Clock::now()))) {
      absl::Notification cancelled;
      asio_ns::post(_socket.get_executor(), [&] {
        asio_ns::error_code ignored;
        _socket.cancel(ignored);
        cancelled.Notify();
      });
      cancelled.WaitForNotification();
      completion.done.WaitForNotification();
      if (completion.ec == asio_ns::error::operation_aborted) {
        _timed_out = true;
        completion.ec = asio_ns::error::timed_out;
      }
    }
  }
  bytes = completion.bytes;
  return completion.ec;
}

bool Stream::Connect(std::string_view host, uint16_t port) {
  Close();
  std::vector<Endpoint> endpoints;
  uint32_t first = 0;
  auto ec =
    Dns::Get().Resolve(_socket.get_executor(), host, port, endpoints, first);
  if (ec) {
    return Fail(absl::StrCat("Could not resolve host: ", host), ec);
  }
  for (size_t i = 0; i != endpoints.size(); ++i) {
    const asio_ns::generic::stream_protocol::endpoint endpoint{
      endpoints[(first + i) % endpoints.size()]};
    _socket.open(endpoint.protocol(), ec);
    if (!ec) {
      _socket.non_blocking(true, ec);
    }
    if (!ec) {
      size_t unused = 0;
      ec = Await(
        [&](auto&& handler) {
          _socket.async_connect(
            endpoint,
            [handler = std::forward<decltype(handler)>(handler)](
              const asio_ns::error_code& error) mutable { handler(error, 0); });
        },
        unused);
    }
    if (!ec) {
      _socket.set_option(asio_ns::ip::tcp::no_delay{true}, ec);
      return true;
    }
    asio_ns::error_code ignored;
    _socket.close(ignored);
    if (_timed_out) {
      break;
    }
  }
  return Fail(absl::StrCat("Failed to connect to ", host, " port ", port), ec);
}

bool Stream::StartTls(std::string_view host, uint16_t port,
                      const TlsOptions& options) {
  SSL_CTX* context = Tls::Get().Context(options, _error);
  if (context == nullptr) {
    return false;
  }
  _ssl = SSL_new(context);
  if (_ssl == nullptr) {
    return Fail("SSL: could not create a connection");
  }
  BIO* bio = BIO_new(TlsGlue::Method());
  BIO_set_data(bio, this);
  BIO_set_init(bio, 1);
  SSL_set_bio(_ssl, bio, bio);
  SSL_set_ex_data(_ssl, PeerIndex(), this);
  _peer = absl::StrCat(options.verify ? "1" : "0", options.ca_file, "|", host,
                       ":", port);
  const std::string name{host};
  asio_ns::error_code not_ip;
  asio_ns::ip::make_address(name, not_ip);
  if (not_ip) {
    SSL_set_tlsext_host_name(_ssl, name.c_str());
  }
  if (options.verify) {
    if (not_ip) {
      SSL_set1_host(_ssl, name.c_str());
    } else {
      X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(_ssl), name.c_str());
    }
  }
  if (auto* session = Tls::Get().FindSession(_peer)) {
    SSL_set_session(_ssl, session);
    SSL_SESSION_free(session);
  }
  SSL_set_connect_state(_ssl);
  if (!_input) {
    _input = std::make_unique_for_overwrite<char[]>(kInputSize);
  }
  const int result = RunTls([&] { return SSL_do_handshake(_ssl); });
  return result > 0 ||
         (result == 0 && Fail("SSL connection closed during the handshake"));
}

size_t Stream::TakeInput(char* out, size_t size) noexcept {
  const auto taken = std::min(size, _input_end - _input_begin);
  std::memcpy(out, _input.get() + _input_begin, taken);
  _input_begin += taken;
  return taken;
}

int Stream::ReadCipher(char* out, int size, BIO* bio) {
  if (_input_begin != _input_end) {
    return static_cast<int>(TakeInput(out, static_cast<size_t>(size)));
  }
  if (_input_eof) {
    return 0;
  }
  asio_ns::error_code ec;
  const auto read =
    _socket.read_some(asio_ns::buffer(out, static_cast<size_t>(size)), ec);
  if (!ec) {
    _received += read;
    return static_cast<int>(read);
  }
  if (ec == asio_ns::error::would_block || ec == asio_ns::error::try_again) {
    BIO_set_retry_read(bio);
    return -1;
  }
  if (ec == asio_ns::error::eof) {
    _input_eof = true;
    return 0;
  }
  _io_ec = ec;
  _io_what = "Recv failure";
  return -1;
}

int Stream::WriteCipher(const char* in, int size) {
  const auto total = static_cast<size_t>(size);
  size_t written = 0;
  if (_output.empty()) {
    asio_ns::error_code ec;
    written = _socket.write_some(asio_ns::buffer(in, total), ec);
    if (ec && ec != asio_ns::error::would_block &&
        ec != asio_ns::error::try_again) {
      _io_ec = ec;
      _io_what = "Send failure";
      return -1;
    }
    _sent += written;
  }
  _output.append(in + written, total - written);
  return size;
}

bool Stream::FillInput() {
  _input_begin = 0;
  _input_end = 0;
  size_t read = 0;
  const auto ec = Await(
    [&](auto&& handler) {
      _socket.async_read_some(asio_ns::buffer(_input.get(), kInputSize),
                              std::forward<decltype(handler)>(handler));
    },
    read);
  _received += read;
  _input_end = read;
  if (ec == asio_ns::error::eof) {
    _input_eof = true;
    return true;
  }
  return !ec || Fail("Recv failure", ec);
}

bool Stream::SendAll(Buffers& rest) {
  while (!rest.empty()) {
    asio_ns::error_code ec;
    auto written = _socket.write_some(rest, ec);
    if (ec == asio_ns::error::would_block || ec == asio_ns::error::try_again) {
      ec = Await(
        [&](auto&& handler) {
          _socket.async_write_some(rest,
                                   std::forward<decltype(handler)>(handler));
        },
        written);
    }
    if (ec) {
      return Fail("Send failure", ec);
    }
    _sent += written;
    auto sent = rest.begin();
    for (; sent != rest.end() && written >= sent->size(); ++sent) {
      written -= sent->size();
    }
    rest.erase(rest.begin(), sent);
    if (!rest.empty()) {
      rest.front() += written;
    }
  }
  return true;
}

bool Stream::Flush() {
  if (_output.empty()) {
    return true;
  }
  Buffers rest{asio_ns::buffer(_output)};
  const bool sent = SendAll(rest);
  _output.clear();
  return sent;
}

template<typename Op>
int Stream::RunTls(Op&& op) {
  while (true) {
    ERR_clear_error();
    _io_ec.clear();
    const int result = op();
    if (!Flush()) {
      return -1;
    }
    if (result > 0) {
      return result;
    }
    switch (SSL_get_error(_ssl, result)) {
      case SSL_ERROR_WANT_READ:
        if (!FillInput()) {
          return -1;
        }
        continue;
      case SSL_ERROR_ZERO_RETURN:
        return 0;
      case SSL_ERROR_SYSCALL:
        if (!_io_ec) {
          return 0;
        }
        Fail(_io_what, _io_ec);
        return -1;
      default:
        break;
    }
    if (const auto verify = SSL_get_verify_result(_ssl); verify != X509_V_OK) {
      Fail(absl::StrCat("SSL certificate problem: ",
                        X509_verify_cert_error_string(verify)));
    } else {
      char reason[256];
      ERR_error_string_n(ERR_get_error(), reason, sizeof(reason));
      Fail(absl::StrCat("SSL error: ", reason));
    }
    return -1;
  }
}

ptrdiff_t Stream::ReadSome(std::span<char> into) {
  if (_ssl != nullptr) {
    size_t read = 0;
    const int result = RunTls(
      [&] { return SSL_read_ex(_ssl, into.data(), into.size(), &read); });
    return result > 0 ? static_cast<ptrdiff_t>(read) : result;
  }
  asio_ns::error_code ec;
  auto read = _socket.read_some(asio_ns::buffer(into.data(), into.size()), ec);
  if (ec == asio_ns::error::would_block || ec == asio_ns::error::try_again) {
    ec = Await(
      [&](auto&& handler) {
        _socket.async_read_some(asio_ns::buffer(into.data(), into.size()),
                                std::forward<decltype(handler)>(handler));
      },
      read);
  }
  _received += read;
  if (!ec) {
    return static_cast<ptrdiff_t>(read);
  }
  if (ec == asio_ns::error::eof) {
    return 0;
  }
  Fail("Recv failure", ec);
  return -1;
}

bool Stream::ReadExactly(std::span<char> into) {
  while (!into.empty()) {
    const auto read = ReadSome(into);
    if (read <= 0) {
      return read == 0 && Fail("Connection closed before the end of the data");
    }
    into = into.subspan(static_cast<size_t>(read));
  }
  return true;
}

bool Stream::Write(std::span<const asio_ns::const_buffer> pieces) {
  if (_ssl != nullptr) {
    for (const auto& piece : pieces) {
      const auto* data = static_cast<const char*>(piece.data());
      size_t left = piece.size();
      while (left != 0) {
        size_t written = 0;
        const int result = RunTls([&] {
          return SSL_write_ex(_ssl, data, std::min(left, kInputSize), &written);
        });
        if (result <= 0) {
          return result == 0 && Fail("Send failure: connection closed");
        }
        data += written;
        left -= written;
      }
    }
    return true;
  }
  Buffers rest{pieces.begin(), pieces.end()};
  return SendAll(rest);
}

bool Stream::Alive() {
  if (!IsOpen() || _input_eof || _input_begin != _input_end ||
      !_output.empty()) {
    return false;
  }
  char byte;
  if (_ssl != nullptr) {
    ERR_clear_error();
    size_t read = 0;
    if (SSL_read_ex(_ssl, &byte, 1, &read) == 1) {
      return false;
    }
    return SSL_get_error(_ssl, 0) == SSL_ERROR_WANT_READ && _output.empty();
  }
  asio_ns::error_code ec;
  _socket.receive(asio_ns::buffer(&byte, 1), asio_ns::socket_base::message_peek,
                  ec);
  return ec == asio_ns::error::would_block || ec == asio_ns::error::try_again;
}

}  // namespace irs::network
