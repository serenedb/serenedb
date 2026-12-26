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

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/cleanup/cleanup.h>
#include <absl/hash/hash.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <absl/synchronization/mutex.h>
#include <absl/synchronization/notification.h>
#include <absl/time/time.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/objects.h>
#include <openssl/x509v3.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/network/await.hpp>
#include <iresearch/network/io_thread_pool.hpp>
#include <iresearch/network/ssl_context.hpp>
#include <iresearch/network/stream.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/posix.hpp>
#include <string>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/reserve.hpp"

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
    irs::containers::ReserveMore(endpoints, results.size());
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

int CertificateRequestIndex() {
  static const int index =
    SSL_SESSION_get_ex_new_index(0, nullptr, nullptr, nullptr, nullptr);
  return index;
}

class Sessions {
 public:
  ~Sessions() {
    for (const auto& [peer, session] : _by_peer) {
      SSL_SESSION_free(session);
    }
  }

  static void AddTo(SSL_CTX* context) {
    SSL_CTX_set_ex_data(context, Index(), new Sessions);
  }
  static Sessions& Of(const SSL_CTX* context) {
    return *static_cast<Sessions*>(SSL_CTX_get_ex_data(context, Index()));
  }

  SSL_SESSION* Find(const std::string& peer) {
    absl::MutexLock lock{&_mutex};
    auto it = _by_peer.find(peer);
    return it == _by_peer.end() || it->second == nullptr
             ? nullptr
             : SSL_SESSION_dup(it->second);
  }

  void Store(const std::string& peer, SSL_SESSION* session) {
    absl::MutexLock lock{&_mutex};
    auto [it, inserted] = _by_peer.try_emplace(peer, session);
    if (!inserted) {
      const bool resumes = it->second != nullptr;
      SSL_SESSION_free(resumes ? std::exchange(it->second, session) : session);
    }
  }

  void Forget(const std::string& peer) {
    absl::MutexLock lock{&_mutex};
    if (auto it = _by_peer.find(peer);
        it != _by_peer.end() && it->second != nullptr) {
      SSL_SESSION_free(it->second);
      _by_peer.erase(it);
    }
  }

  void StopResuming(const std::string& peer) {
    absl::MutexLock lock{&_mutex};
    SSL_SESSION_free(std::exchange(_by_peer[peer], nullptr));
  }

 private:
  static int Index() {
    static const int index = SSL_CTX_get_ex_new_index(
      0, nullptr, nullptr, nullptr,
      [](void*, void* sessions, CRYPTO_EX_DATA*, int, long, void*) {
        delete static_cast<Sessions*>(sessions);
      });
    return index;
  }

  absl::Mutex _mutex;
  containers::FlatHashMap<std::string, SSL_SESSION*> _by_peer
    ABSL_GUARDED_BY(_mutex);
};

struct Tls {
  struct Entry {
    uint64_t version;
    SslContext context;
  };

  absl::Mutex mutex;
  containers::FlatHashMap<std::string, Entry> contexts ABSL_GUARDED_BY(mutex);

  static Tls& Get() {
    static absl::NoDestructor<Tls> tls;
    return *tls;
  }

  SslContext Context(const TlsOptions& options, std::string& error);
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
    if (auto* copy = SSL_SESSION_dup(session)) {
      Sessions::Of(SSL_get_SSL_CTX(ssl)).Store(stream->_peer, copy);
    }
    return 0;
  }

  static int OnCertificateRequest(SSL* ssl, void*) {
    static bool requested = true;
    return SSL_SESSION_set_ex_data(SSL_get_session(ssl),
                                   CertificateRequestIndex(), &requested);
  }
};

namespace {

int KeyPassword(char* buffer, int size, int, void* data) {
  if (data == nullptr || size <= 0) {
    return 0;
  }
  const auto& password = *static_cast<const std::string_view*>(data);
  const auto length = std::min(password.size(), static_cast<size_t>(size));
  std::memcpy(buffer, password.data(), length);
  return static_cast<int>(length);
}

bool AddFile(uint64_t& version, std::string_view path) {
  if (path.empty()) {
    return true;
  }
  struct stat info;
  if (::stat(std::string{path}.c_str(), &info) != 0) {
    return false;
  }
  const auto modified = ModificationTime(info);
  version = absl::HashOf(version, info.st_ino, info.st_size, modified.tv_sec,
                         modified.tv_nsec);
  return true;
}

bool IsRevocationList(std::string_view name) {
  constexpr size_t kHashDigits = 8;
  if (name.size() < kHashDigits) {
    return false;
  }
  auto number = name.substr(kHashDigits);
  return absl::ConsumePrefix(&number, ".r") && !number.empty() &&
         absl::c_all_of(number, absl::ascii_isdigit) &&
         absl::c_all_of(name.substr(0, kHashDigits), absl::ascii_isxdigit);
}

void AddRevocationLists(uint64_t& version, std::string_view directory) {
  if (directory.empty()) {
    return;
  }
  uint64_t lists = 0;
  std::error_code ec;
  for (std::filesystem::directory_iterator it{std::filesystem::path{directory},
                                              ec};
       !ec && it != std::filesystem::directory_iterator{}; it.increment(ec)) {
    const std::string_view path = it->path().native();
    const auto name = path.substr(path.rfind('/') + 1);
    if (IsRevocationList(name)) {
      uint64_t list = absl::HashOf(name);
      std::ignore = AddFile(list, path);
      lists += list;
    }
  }
  version = absl::HashOf(version, lists);
}

std::string LastSslError() {
  char reason[256];
  ERR_error_string_n(ERR_get_error(), reason, sizeof(reason));
  return reason;
}

bool IsAlert(unsigned long error) {
  return ERR_GET_LIB(error) == ERR_LIB_SSL && ERR_GET_RFLAGS(error) == 0 &&
         ERR_GET_REASON(error) >= SSL_AD_REASON_OFFSET;
}

SslContext MakeContext(const TlsOptions& options, bool crl_found,
                       std::string& error) {
  SslContext made{SSL_CTX_new(TLS_client_method())};
  if (!made) {
    error = "SSL: could not create a context";
    return nullptr;
  }
  const auto fail = [&](std::string message) -> SslContext {
    error = std::move(message);
    return nullptr;
  };
  SSL_CTX* const context = made.get();
  Sessions::AddTo(context);
  SSL_CTX_set_min_proto_version(
    context, options.min_version != 0 ? options.min_version : TLS1_2_VERSION);
  if (options.max_version != 0) {
    SSL_CTX_set_max_proto_version(context, options.max_version);
  }
  SSL_CTX_set_options(context, SSL_OP_IGNORE_UNEXPECTED_EOF |
                                 SSL_OP_NO_COMPRESSION |
                                 SSL_OP_NO_RENEGOTIATION);
  SSL_CTX_set_session_cache_mode(
    context, SSL_SESS_CACHE_CLIENT | SSL_SESS_CACHE_NO_INTERNAL_STORE);
  SSL_CTX_sess_set_new_cb(context, &TlsGlue::OnNewSession);
  SSL_CTX_set_cert_cb(context, &TlsGlue::OnCertificateRequest, nullptr);
  SSL_CTX_set_default_passwd_cb(context, &KeyPassword);
  if (options.verify) {
    SSL_CTX_set_verify(context, SSL_VERIFY_PEER, nullptr);
    auto* store = SSL_CTX_get_cert_store(context);
    X509_STORE_set_flags(store, X509_V_FLAG_PARTIAL_CHAIN);
    if (!options.ca_file.empty()) {
      if (SSL_CTX_load_verify_locations(
            context, std::string{options.ca_file}.c_str(), nullptr) != 1) {
        return fail(absl::StrCat(
          "SSL: error setting certificate verify locations: CAfile: ",
          options.ca_file));
      }
    } else if (std::getenv(X509_get_default_cert_file_env()) != nullptr ||
               std::getenv(X509_get_default_cert_dir_env()) != nullptr) {
      SSL_CTX_set_default_verify_paths(context);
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
    const std::string crl_file{crl_found ? options.crl_file
                                         : std::string_view{}};
    const std::string crl_dir{options.crl_dir};
    if ((!crl_file.empty() || !crl_dir.empty()) &&
        X509_STORE_load_locations(
          store, crl_file.empty() ? nullptr : crl_file.c_str(),
          crl_dir.empty() ? nullptr : crl_dir.c_str()) == 1) {
      X509_STORE_set_flags(store,
                           X509_V_FLAG_CRL_CHECK | X509_V_FLAG_CRL_CHECK_ALL);
    }
    ERR_clear_error();
  }
  if (!options.cert_file.empty()) {
    if (SSL_CTX_use_certificate_chain_file(
          context, std::string{options.cert_file}.c_str()) != 1) {
      return fail(absl::StrCat("could not read certificate file \"",
                               options.cert_file, "\": ", LastSslError()));
    }
    auto password = options.key_password;
    SSL_CTX_set_default_passwd_cb_userdata(context, &password);
    const bool loaded =
      SSL_CTX_use_PrivateKey_file(
        context, std::string{options.key_file}.c_str(), SSL_FILETYPE_PEM) == 1;
    SSL_CTX_set_default_passwd_cb_userdata(context, nullptr);
    if (!loaded) {
      return fail(absl::StrCat("could not load private key file \"",
                               options.key_file, "\": ", LastSslError()));
    }
    if (SSL_CTX_check_private_key(context) != 1) {
      return fail(absl::StrCat("certificate does not match private key file \"",
                               options.key_file, "\": ", LastSslError()));
    }
  }
  return made;
}

SslContext Tls::Context(const TlsOptions& options, std::string& error) {
  const auto ca_file = options.verify ? options.ca_file : std::string_view{};
  uint64_t version = 0;
  if (!AddFile(version, ca_file)) {
    error = absl::StrCat(
      "SSL: error setting certificate verify locations: CAfile: ", ca_file);
    return nullptr;
  }
  const bool crl_found = AddFile(version, options.crl_file);
  AddRevocationLists(version, options.crl_dir);
  if (!AddFile(version, options.cert_file)) {
    error = absl::StrCat("could not open certificate file \"",
                         options.cert_file, "\"");
    return nullptr;
  }
  if (!AddFile(version, options.key_file)) {
    error = absl::StrCat("could not open private key file \"", options.key_file,
                         "\"");
    return nullptr;
  }
  const auto key = absl::StrCat(
    options.verify ? "1" : "0", options.min_version, ".", options.max_version,
    "|", options.key_password, "|", ca_file, "|", options.crl_file, "|",
    options.crl_dir, "|", options.cert_file, "|", options.key_file);
  absl::MutexLock lock{&mutex};
  auto it = contexts.find(key);
  if (it == contexts.end() || it->second.version != version) {
    auto context = MakeContext(options, crl_found, error);
    if (!context) {
      return nullptr;
    }
    it =
      contexts.insert_or_assign(key, Entry{version, std::move(context)}).first;
  }
  return ShareContext(it->second.context);
}

bool WouldBlock(int error) noexcept {
  return error == EAGAIN || error == EWOULDBLOCK || error == EINTR;
}

void Advance(std::span<const asio_ns::const_buffer>& rest, size_t& skip,
             size_t bytes) noexcept {
  while (!rest.empty()) {
    const auto left = rest.front().size() - skip;
    if (bytes < left) {
      skip += bytes;
      return;
    }
    bytes -= left;
    skip = 0;
    rest = rest.subspan(1);
  }
}

bool Always(std::span<const char>) noexcept { return true; }

constexpr size_t kMaxLowWater = 128 * 1024;

constexpr size_t kMaxSendBytes = 64 * 1024;

}  // namespace

template<typename Enough, typename Handler>
struct Stream::FillOp {
  Stream* stream;
  std::span<char> into;
  Enough enough;
  Handler handler;
  size_t got = 0;

  void operator()(const asio_ns::error_code& ec, size_t read) {
    got += read;
    if (ec || got == into.size() || enough(into.first(got))) {
      handler(ec, got);
      return;
    }
    auto& socket = stream->_socket;
    const auto rest = into.subspan(got);
    socket.async_read_some(asio_ns::buffer(rest.data(), rest.size()),
                           std::move(*this));
  }
};

void Stream::Progressed() noexcept {
  if (_stall != Clock::duration::max()) {
    _progress.store(Clock::now().time_since_epoch().count(),
                    std::memory_order_relaxed);
  }
}

void Stream::HoldReads() noexcept { LowWater(kMaxLowWater); }

void Stream::LowWater(size_t bytes) noexcept {
  const auto value = static_cast<int>(bytes);
  if (value != _low_water &&
      ::setsockopt(_socket.native_handle(), SOL_SOCKET, SO_RCVLOWAT, &value,
                   sizeof(value)) == 0) {
    _low_water = value;
  }
}

std::string EndPointBinding(X509* certificate) {
  if (certificate == nullptr) {
    return {};
  }
  int hash = NID_undef;
  if (X509_get_signature_info(certificate, &hash, nullptr, nullptr, nullptr) ==
        0 ||
      hash == NID_undef || hash == NID_md5 || hash == NID_sha1) {
    hash = NID_sha256;
  }
  const EVP_MD* digest = EVP_get_digestbynid(hash);
  if (digest == nullptr) {
    digest = EVP_sha256();
  }
  unsigned char* der = nullptr;
  const int der_size = i2d_X509(certificate, &der);
  if (der_size <= 0) {
    return {};
  }
  std::string binding;
  binding.resize_and_overwrite(EVP_MAX_MD_SIZE,
                               [](char*, size_t n) { return n; });
  unsigned int size = 0;
  const int ok = EVP_Digest(der, static_cast<size_t>(der_size),
                            reinterpret_cast<unsigned char*>(binding.data()),
                            &size, digest, nullptr);
  OPENSSL_free(der);
  if (ok == 0) {
    return {};
  }
  binding.resize(size);
  return binding;
}

Stream::Stream(IoExecutor& io) : _io{io}, _socket{io.Context()} {}

Stream::~Stream() { Close(); }

bool Stream::CertificateRequested() const noexcept {
  return SSL_SESSION_get_ex_data(SSL_get_session(_ssl),
                                 CertificateRequestIndex()) != nullptr;
}

void Stream::Close() noexcept {
  if (_ssl != nullptr) {
    SSL_free(_ssl);
    _ssl = nullptr;
  }
  asio_ns::error_code ignored;
  _socket.close(ignored);
  _low_water = 1;
  _input_begin = 0;
  _input_end = 0;
  _input_eof = false;
  _injected = false;
  _timed_out = false;
  _io_errno = 0;
  _code.clear();
  _outgoing.clear();
  _outgoing_begin = 0;
  _output.clear();
  _output_sent = 0;
  _inflight.clear();
}

void Stream::Cancel() noexcept {
  asio_ns::error_code ignored;
  _socket.cancel(ignored);
}

bool Stream::Fail(std::string_view what) {
  _error.assign(what);
  return false;
}

bool Stream::Fail(std::string_view what, const asio_ns::error_code& ec) {
  _code = ec;
  if (ec == asio_ns::error::timed_out && _timed_out) {
    return Fail("Timeout was reached");
  }
  _error = absl::StrCat(what, ": ", ec.message());
  return false;
}

bool Stream::FailErrno(std::string_view what, int error) {
  _code = {error, asio_ns::error::get_system_category()};
  return Fail(absl::StrCat(what, ": ", std::strerror(error)));
}

template<typename Arm>
asio_ns::error_code Stream::AwaitUntil(Arm&& arm, Clock::time_point deadline,
                                       size_t& bytes, bool& expired) {
  const auto waited = AwaitIo(
    _socket.get_executor(), std::forward<Arm>(arm), [this] { Cancel(); },
    deadline);
  expired = waited.timed_out;
  bytes = waited.bytes;
  return waited.ec;
}

template<typename Arm>
asio_ns::error_code Stream::Await(Arm&& arm, size_t& bytes) {
  bytes = 0;
  {
    absl::MutexLock lock{&_wake_mutex};
    if (_interrupted) {
      return asio_ns::error::interrupted;
    }
  }
  Progressed();
  const auto waited = AwaitIo(
    _socket.get_executor(),
    [&](auto&& handler) {
      arm(std::forward<decltype(handler)>(handler));
      absl::MutexLock lock{&_wake_mutex};
      _blocked = true;
      if (_interrupted) {
        PostWakeCancel();
      }
    },
    [this] { Cancel(); },
    [this] {
      if (_stall == Clock::duration::max()) {
        return _deadline;
      }
      const Clock::time_point progress{
        Clock::duration{_progress.load(std::memory_order_relaxed)}};
      return std::min(_deadline, progress + _stall);
    });
  bytes = waited.bytes;
  {
    absl::MutexLock lock{&_wake_mutex};
    _blocked = false;
    AwaitWakeCancels();
    if (_interrupted) {
      return asio_ns::error::interrupted;
    }
  }
  if (waited.timed_out) {
    _timed_out = true;
    return asio_ns::error::timed_out;
  }
  return waited.ec;
}

asio_ns::error_code Stream::AwaitFill(std::span<char> into, size_t& read) {
  return AwaitRead(into.first(std::min<size_t>(into.size(), 1)), read);
}

asio_ns::error_code Stream::AwaitRead(std::span<char> into, size_t& read) {
  const bool direct = ReadsInto();
  LowWater(1);
  const auto ec = Await(
    [&](auto&& handler) {
      if (!direct) {
        WaitReadable(std::forward<decltype(handler)>(handler));
        return;
      }
      _socket.async_read_some(asio_ns::buffer(into.data(), into.size()),
                              std::forward<decltype(handler)>(handler));
    },
    read);
  _received += read;
  return ec;
}

asio_ns::error_code Stream::AwaitWritable() {
  size_t unused = 0;
  return Await(
    [&](auto&& handler) {
      WaitWritable(std::forward<decltype(handler)>(handler));
    },
    unused);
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
    ec = Open(endpoints[(first + i) % endpoints.size()]);
    if (!ec) {
      _socket.set_option(asio_ns::ip::tcp::no_delay{true}, ec);
      return true;
    }
    if (_timed_out) {
      break;
    }
  }
  return Fail(absl::StrCat("Failed to connect to ", host, " port ", port), ec);
}

asio_ns::error_code Stream::Open(
  const asio_ns::generic::stream_protocol::endpoint& endpoint,
  const asio_ns::generic::stream_protocol::endpoint* local) {
  asio_ns::error_code ec;
  _socket.open(endpoint.protocol(), ec);
  if (!ec && local != nullptr) {
    _socket.bind(*local, ec);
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
  if (ec) {
    asio_ns::error_code ignored;
    _socket.close(ignored);
  }
  return ec;
}

bool Stream::Connect(const asio_ns::ip::tcp::endpoint& remote,
                     const asio_ns::ip::address& local) {
  Close();
  const asio_ns::generic::stream_protocol::endpoint from{
    asio_ns::ip::tcp::endpoint{local, 0}};
  const auto ec =
    Open(asio_ns::generic::stream_protocol::endpoint{remote}, &from);
  return !ec || Fail(absl::StrCat("Failed to connect to ",
                                  remote.address().to_string(), " from ",
                                  local.to_string()),
                     ec);
}

bool Stream::ConnectUnix(std::string_view path) {
  Close();
  const auto ec = path.size() < sizeof(sockaddr_un::sun_path)
                    ? Open(asio_ns::local::stream_protocol::endpoint{path})
                    : asio_ns::error_code{asio_ns::error::name_too_long};
  return !ec || Fail(absl::StrCat("Failed to connect to ", path), ec);
}

bool Stream::StartSsl(SSL_CTX* context) {
  _ssl = SDB_FAILURE_ARMED("ssl_new_fails") ? nullptr : SSL_new(context);
  if (_ssl == nullptr) {
    return Fail("SSL: could not create a connection");
  }
  BIO* bio = BIO_new(TlsGlue::Method());
  BIO_set_data(bio, this);
  BIO_set_init(bio, 1);
  SSL_set_bio(_ssl, bio, bio);
  SSL_set_ex_data(_ssl, PeerIndex(), this);
  SSL_set_read_ahead(_ssl, 1);
  SSL_set_default_read_buffer_len(_ssl, kInputSize);
  return true;
}

bool Stream::StartTls(std::string_view host, uint16_t port,
                      const TlsOptions& options) {
  const auto context = Tls::Get().Context(options, _error);
  if (!context || !StartSsl(context.get())) {
    return false;
  }
  _peer = absl::StrCat(host, ":", port);
  std::string name{host};
  asio_ns::error_code not_ip;
  asio_ns::ip::make_address(name, not_ip);
  if (!not_ip) {
    name.resize(std::min(name.find('%'), name.size()));
  }
  if (not_ip && options.sni) {
    SSL_set_tlsext_host_name(_ssl, name.c_str());
  }
  if (!options.alpn.empty() &&
      SSL_set_alpn_protos(
        _ssl, reinterpret_cast<const unsigned char*>(options.alpn.data()),
        static_cast<unsigned int>(options.alpn.size())) != 0) {
    return Fail("SSL: could not set ALPN");
  }
  const bool verify_host = options.verify && options.verify_host;
  if (verify_host && (not_ip ? SSL_set1_host(_ssl, name.c_str())
                             : X509_VERIFY_PARAM_set1_ip_asc(
                                 SSL_get0_param(_ssl), name.c_str())) != 1) {
    return Fail(absl::StrCat("SSL: could not check the host \"", host, "\""));
  }
  auto& sessions = Sessions::Of(context.get());
  bool resumes = false;
  if (auto* session = sessions.Find(_peer)) {
    auto* certificate = SSL_SESSION_get0_peer(session);
    resumes =
      (!verify_host ||
       (not_ip
          ? X509_check_host(certificate, name.data(), name.size(), 0, nullptr)
          : X509_check_ip_asc(certificate, name.c_str(), 0)) == 1) &&
      SSL_set_session(_ssl, session) == 1;
    SSL_SESSION_free(session);
  }
  absl::Cleanup forget = [&] {
    if (resumes && _refused) {
      sessions.StopResuming(_peer);
    } else if (resumes) {
      sessions.Forget(_peer);
    }
  };
  SSL_set_connect_state(_ssl);
  while (true) {
    const auto status = TryHandshake();
    if (!Settle()) {
      return false;
    }
    if (status == Status::Done) {
      std::move(forget).Cancel();
      return true;
    }
    if (status != Status::Again) {
      return status == Status::End &&
             Fail("SSL connection closed during the handshake");
    }
    size_t read = 0;
    if (const auto ec = AwaitRead({}, read); ec && ec != asio_ns::error::eof) {
      return Fail("Recv failure", ec);
    }
  }
}

bool Stream::AcceptTls(SSL_CTX* context) {
  SDB_ASSERT(!ReadArmed() && !WriteArmed());
  if (!StartSsl(context)) {
    return false;
  }
  SSL_set_accept_state(_ssl);
  return true;
}

void Stream::Inject(std::span<const char> bytes) {
  if (bytes.empty()) {
    return;
  }
  if (!_input) {
    _input = std::make_unique_for_overwrite<char[]>(kInputSize);
  }
  SDB_ASSERT(bytes.size() <= kInputSize && _input_begin == _input_end);
  std::copy_n(bytes.data(), bytes.size(), _input.get());
  _input_begin = 0;
  _input_end = bytes.size();
  _injected = true;
}

size_t Stream::TakeInput(char* out, size_t size) noexcept {
  const auto taken = std::min(size, _input_end - _input_begin);
  std::memcpy(out, _input.get() + _input_begin, taken);
  _input_begin += taken;
  return taken;
}

int Stream::ReadCipher(char* out, int size, BIO* bio) {
  if (_tls_lock == nullptr && _read_armed.load(std::memory_order_acquire)) {
    BIO_set_retry_read(bio);
    return -1;
  }
  if (_input_begin != _input_end) {
    const auto taken = TakeInput(out, static_cast<size_t>(size));
    if (_input_begin == _input_end && SSL_in_init(_ssl) == 0) {
      _input.reset();
    }
    return static_cast<int>(taken);
  }
  if (_input_eof) {
    return 0;
  }
  if (_cipher_budget == 0) {
    BIO_set_retry_read(bio);
    return -1;
  }
  const bool staged = SSL_in_init(_ssl) != 0;
  if (!staged) {
    _input.reset();
  } else if (!_input) {
    _input = std::make_unique_for_overwrite<char[]>(kInputSize);
  }
  const auto got = ::recv(
    _socket.native_handle(), staged ? _input.get() : out,
    staged ? kInputSize : std::min(static_cast<size_t>(size), _cipher_budget),
    MSG_DONTWAIT);
  if (got > 0) {
    _received += static_cast<size_t>(got);
    if (_cipher_chunk != 0) {
      _cipher_budget -= std::min(_cipher_budget, static_cast<size_t>(got));
    }
    if (staged) {
      _input_begin = 0;
      _input_end = static_cast<size_t>(got);
      return static_cast<int>(TakeInput(out, static_cast<size_t>(size)));
    }
    return static_cast<int>(got);
  }
  if (got == 0) {
    _input_eof = true;
    return 0;
  }
  if (WouldBlock(errno)) {
    BIO_set_retry_read(bio);
    return -1;
  }
  _io_errno = errno;
  _io_what = "Recv failure";
  return -1;
}

int Stream::WriteCipher(const char* in, int size) {
  const auto total = static_cast<size_t>(size);
  size_t written = 0;
  if (_output.empty() && !_write_armed.load(std::memory_order_acquire)) {
    const auto sent =
      ::send(_socket.native_handle(), in, total, MSG_DONTWAIT | MSG_NOSIGNAL);
    if (sent < 0) {
      if (!WouldBlock(errno)) {
        _io_errno = errno;
        _io_what = "Send failure";
        return -1;
      }
    } else {
      written = static_cast<size_t>(sent);
      _sent += written;
    }
  }
  _output.append(in + written, total - written);
  return size;
}

Stream::Status Stream::RunTls(int result) {
  switch (SSL_get_error(_ssl, result)) {
    case SSL_ERROR_WANT_READ:
    case SSL_ERROR_WANT_WRITE:
      return Status::Again;
    case SSL_ERROR_ZERO_RETURN:
      return Status::End;
    case SSL_ERROR_SYSCALL:
      if (_io_errno == 0) {
        return Status::End;
      }
      FailErrno(_io_what, _io_errno);
      return Status::Failed;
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
  return Status::Failed;
}

Stream::Status Stream::TryHandshake() {
  ERR_clear_error();
  _io_errno = 0;
  const int result = SSL_do_handshake(_ssl);
  _refused = IsAlert(ERR_peek_error());
  return result == 1 ? Status::Done : RunTls(result);
}

Stream::Status Stream::TryRead(std::span<char> into, size_t& read) {
  read = 0;
  if (_ssl != nullptr) {
    ERR_clear_error();
    _io_errno = 0;
    const int result = SSL_read_ex(_ssl, into.data(), into.size(), &read);
    return result == 1 ? Status::Done : RunTls(result);
  }
  if (_input_begin != _input_end) {
    read = TakeInput(into.data(), into.size());
    _injected = _input_begin != _input_end;
    return Status::Done;
  }
  _injected = false;
  const auto got =
    ::recv(_socket.native_handle(), into.data(), into.size(), MSG_DONTWAIT);
  if (got > 0) {
    _received += static_cast<size_t>(got);
    read = static_cast<size_t>(got);
    return Status::Done;
  }
  if (got == 0) {
    return Status::End;
  }
  if (WouldBlock(errno)) {
    return Status::Again;
  }
  FailErrno("Recv failure", errno);
  return Status::Failed;
}

Stream::Status Stream::DecryptInto(std::span<char> into, size_t& read,
                                   bool& contended) {
  read = 0;
  while (read != into.size()) {
    SDB_IF_FAILURE("tls_decrypt_contended") {
      contended = true;
      return Status::Again;
    }
    if (!_tls_lock->TryLock()) {
      contended = true;
      return Status::Again;
    }
    size_t got = 0;
    const auto status = TryRead(into.subspan(read), got);
    _tls_lock->Unlock();
    read += got;
    if (status != Status::Done) {
      return status;
    }
  }
  return Status::Done;
}

bool Stream::TlsBuffered() {
  absl::MutexLock lock{_tls_lock};
  return _input_begin != _input_end || SSL_has_pending(_ssl) == 1;
}

Stream::Status Stream::Send(std::span<const asio_ns::const_buffer>& rest,
                            size_t& skip) {
  if (_ssl != nullptr) {
    if (!_output.empty() && !_write_armed.load(std::memory_order_acquire)) {
      const auto sent =
        ::send(_socket.native_handle(), _output.data() + _output_sent,
               PendingOutput(), MSG_DONTWAIT | MSG_NOSIGNAL);
      if (sent < 0 && !WouldBlock(errno)) {
        FailErrno("Send failure", errno);
        return Status::Failed;
      }
      if (sent > 0) {
        _sent += static_cast<size_t>(sent);
        _output_sent += static_cast<size_t>(sent);
        if (_output_sent == _output.size()) {
          _output.clear();
          _output_sent = 0;
        }
      }
    }
    while (!rest.empty() && _output.empty()) {
      const auto& piece = rest.front();
      if (skip == piece.size()) {
        rest = rest.subspan(1);
        skip = 0;
        continue;
      }
      ERR_clear_error();
      _io_errno = 0;
      size_t written = 0;
      const int result =
        SSL_write_ex(_ssl, static_cast<const char*>(piece.data()) + skip,
                     std::min(piece.size() - skip, kInputSize), &written);
      if (result != 1) {
        const auto status = RunTls(result);
        if (status != Status::End) {
          return status;
        }
        Fail("Send failure: connection closed");
        return Status::Failed;
      }
      skip += written;
    }
    return rest.empty() && _output.empty() ? Status::Done : Status::Again;
  }
  while (!rest.empty()) {
    iovec pieces[64];
    size_t count = 0;
    for (size_t bytes = 0, offset = skip;
         count != std::size(pieces) && count != rest.size() &&
         bytes != kMaxSendBytes;
         ++count, offset = 0) {
      const auto take =
        std::min(rest[count].size() - offset, kMaxSendBytes - bytes);
      pieces[count] = {
        const_cast<char*>(static_cast<const char*>(rest[count].data())) +
          offset,
        take};
      bytes += take;
    }
    msghdr message{};
    message.msg_iov = pieces;
    message.msg_iovlen = count;
    const auto sent =
      ::sendmsg(_socket.native_handle(), &message, MSG_DONTWAIT | MSG_NOSIGNAL);
    if (sent < 0) {
      if (WouldBlock(errno)) {
        return Status::Again;
      }
      FailErrno("Send failure", errno);
      return Status::Failed;
    }
    _sent += static_cast<size_t>(sent);
    Advance(rest, skip, static_cast<size_t>(sent));
  }
  return Status::Done;
}

Stream::Status Stream::TryWrite() {
  auto rest =
    std::span<const asio_ns::const_buffer>{_outgoing}.subspan(_outgoing_begin);
  size_t skip = 0;
  const auto status = Send(rest, skip);
  if (rest.empty()) {
    _outgoing.clear();
    _outgoing_begin = 0;
  } else {
    _outgoing_begin = static_cast<size_t>(rest.data() - _outgoing.data());
    _outgoing[_outgoing_begin] += skip;
  }
  return status;
}

bool Stream::Settle() { return _output.empty() || Write({}); }

Stream::Status Stream::ReadUntil(std::span<char> into, Clock::time_point until,
                                 size_t& read) {
  return ReadUntil(into, until, read, Always);
}

Stream::Status Stream::ReadUntil(
  std::span<char> into, Clock::time_point until, size_t& read,
  absl::FunctionRef<bool(std::span<const char>)> enough) {
  for (;;) {
    const auto status = TryRead(into, read);
    if (_ssl != nullptr && !Settle()) {
      return Status::Failed;
    }
    if (status != Status::Again) {
      return status;
    }
    if (until <= Clock::now() || TakeWoken()) {
      return Status::Again;
    }
    const bool direct = ReadsInto();
    LowWater(1);
    size_t got = 0;
    bool expired = false;
    const auto ec = AwaitWakeable(
      [&](auto&& handler) {
        if (!direct) {
          WaitReadable(std::forward<decltype(handler)>(handler));
          return;
        }
        using Op = FillOp<absl::FunctionRef<bool(std::span<const char>)>,
                          std::decay_t<decltype(handler)>>;
        _socket.async_read_some(
          asio_ns::buffer(into.data(), into.size()),
          Op{this, into, enough, std::forward<decltype(handler)>(handler)});
      },
      until, got, expired);
    _received += got;
    if (got != 0) {
      read = got;
      return Status::Done;
    }
    if (expired || ec == asio_ns::error::operation_aborted) {
      return Status::Again;
    }
    if (ec == asio_ns::error::eof) {
      if (direct) {
        return Status::End;
      }
      continue;
    }
    if (ec) {
      Fail("Recv failure", ec);
      return Status::Failed;
    }
  }
}

bool Stream::TakeWoken() {
  absl::MutexLock lock{&_wake_mutex};
  return std::exchange(_woken, false);
}

template<typename Arm>
asio_ns::error_code Stream::AwaitWakeable(Arm&& arm, Clock::time_point until,
                                          size_t& bytes, bool& expired) {
  const auto ec = AwaitUntil(
    [&](auto&& handler) {
      arm(std::forward<decltype(handler)>(handler));
      absl::MutexLock lock{&_wake_mutex};
      _waiting = true;
      if (_woken) {
        PostWakeCancel();
      }
    },
    until, bytes, expired);
  absl::MutexLock lock{&_wake_mutex};
  _waiting = false;
  AwaitWakeCancels();
  if (expired || ec == asio_ns::error::operation_aborted) {
    _woken = false;
  }
  return ec;
}

void Stream::Wake() {
  absl::MutexLock lock{&_wake_mutex};
  _woken = true;
  if (_waiting) {
    PostWakeCancel();
  }
}

void Stream::Interrupt() {
  absl::MutexLock lock{&_wake_mutex};
  _interrupted = true;
  if (_waiting || _blocked) {
    PostWakeCancel();
  }
}

void Stream::PostWakeCancel() {
  ++_wake_cancels;
  asio_ns::post(_socket.get_executor(), [this] {
    absl::MutexLock lock{&_wake_mutex};
    if (_waiting || (_blocked && _interrupted)) {
      Cancel();
    }
    --_wake_cancels;
  });
}

void Stream::AwaitWakeCancels() {
  if (_wake_cancels != 0) {
    duckdb::TaskScheduler::BlockingScope blocking;
    _wake_mutex.Await(absl::Condition(
      +[](size_t* cancels) { return *cancels == 0; }, &_wake_cancels));
  }
}

ptrdiff_t Stream::ReadSome(std::span<char> into) {
  size_t total = 0;
  while (true) {
    size_t read = 0;
    const auto rest = into.subspan(total);
    const auto status = TryRead(rest, read);
    if (_ssl != nullptr && !Settle()) {
      return total != 0 ? static_cast<ptrdiff_t>(total) : -1;
    }
    switch (status) {
      case Status::Done:
        total += read;
        if (total == into.size()) {
          return static_cast<ptrdiff_t>(total);
        }
        continue;
      case Status::End:
        return static_cast<ptrdiff_t>(total);
      case Status::Failed:
        return total != 0 ? static_cast<ptrdiff_t>(total) : -1;
      case Status::Again:
        break;
    }
    if (total != 0) {
      return static_cast<ptrdiff_t>(total);
    }
    const auto ec = AwaitRead(rest, read);
    if (ec == asio_ns::error::eof) {
      if (_ssl == nullptr) {
        return 0;
      }
      continue;
    }
    if (ec) {
      Fail("Recv failure", ec);
      return -1;
    }
    total += read;
    if (total == into.size()) {
      return static_cast<ptrdiff_t>(total);
    }
  }
}

bool Stream::ReadExactly(std::span<char> into) {
  static const auto page = static_cast<uintptr_t>(::sysconf(_SC_PAGESIZE));
  const bool warming =
    _ssl == nullptr && _input_begin == _input_end && into.size() > kWarmBytes;
  char* warmed = into.data();
  while (!into.empty()) {
    auto step = into;
    if (warming) {
      step = into.first(std::min(into.size(), kWarmBytes));
      for (char* const end = step.data() + step.size(); warmed < end;) {
        *reinterpret_cast<volatile char*>(warmed) = 0;
        warmed = reinterpret_cast<char*>(
          (reinterpret_cast<uintptr_t>(warmed) | (page - 1)) + 1);
      }
    }
    if (!ReadFull(step)) {
      return false;
    }
    into = into.subspan(step.size());
  }
  return true;
}

bool Stream::ReadFull(std::span<char> into) {
  while (!into.empty()) {
    size_t read = 0;
    const auto status = TryRead(into, read);
    if (_ssl != nullptr && !Settle()) {
      return false;
    }
    switch (status) {
      case Status::Done:
        into = into.subspan(read);
        continue;
      case Status::End:
        return Fail("Connection closed before the end of the data");
      case Status::Failed:
        return false;
      case Status::Again:
        break;
    }
    const bool direct = ReadsInto();
    const auto ec = AwaitFill(into, read);
    into = into.subspan(read);
    if (ec == asio_ns::error::eof) {
      if (direct) {
        return into.empty() ||
               Fail("Connection closed before the end of the data");
      }
      continue;
    }
    if (ec) {
      return Fail("Recv failure", ec);
    }
  }
  return true;
}

bool Stream::Write(std::span<const asio_ns::const_buffer> pieces) {
  size_t skip = 0;
  while (true) {
    switch (Send(pieces, skip)) {
      case Status::Done:
        return true;
      case Status::Failed:
        return false;
      case Status::End:
        return Fail("Send failure: connection closed");
      case Status::Again:
        break;
    }
    if (const auto ec = AwaitWritable()) {
      return Fail("Send failure", ec);
    }
  }
}

bool Stream::Write() {
  const bool written = Write(
    std::span<const asio_ns::const_buffer>{_outgoing}.subspan(_outgoing_begin));
  _outgoing.clear();
  _outgoing_begin = 0;
  return written;
}

Stream::Status Stream::WriteUntil(Clock::time_point until) {
  while (true) {
    const auto status = TryWrite();
    if (status != Status::Again) {
      return status;
    }
    size_t unused = 0;
    bool expired = false;
    const auto ec = AwaitUntil(
      [&](auto&& handler) {
        WaitWritable(std::forward<decltype(handler)>(handler));
      },
      until, unused, expired);
    if (expired) {
      return Status::Again;
    }
    if (ec) {
      Fail("Send failure", ec);
      return Status::Failed;
    }
  }
}

bool Stream::Alive() {
  if (!IsOpen() || _input_eof || _input_begin != _input_end ||
      !_output.empty() || ReadArmed() || WriteArmed()) {
    return false;
  }
  char byte;
  if (_ssl != nullptr) {
    ERR_clear_error();
    _io_errno = 0;
    size_t read = 0;
    if (SSL_read_ex(_ssl, &byte, 1, &read) == 1) {
      return false;
    }
    return SSL_get_error(_ssl, 0) == SSL_ERROR_WANT_READ && _output.empty();
  }
  const auto got =
    ::recv(_socket.native_handle(), &byte, 1, MSG_PEEK | MSG_DONTWAIT);
  return got < 0 && (errno == EAGAIN || errno == EWOULDBLOCK);
}

}  // namespace irs::network
