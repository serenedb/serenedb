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

#include "server/network/pg/client.hpp"

#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/random/random.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pwd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <span>

#include "iresearch/parallel/task_scheduler_token.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/system/posix.hpp"
#include "server/app/async_runtime.hpp"
#include "server/network/pg/protocol.hpp"
#include "server/network/pg/wire.hpp"
#include "server/network/stream.hpp"

namespace irs::pg {
namespace {

constexpr size_t kMinRead = 16 * 1024;
constexpr size_t kDirectWrite = 64 * 1024;
constexpr size_t kFlushBacklog = 256 * 1024;
constexpr uint32_t kMaxMessage = std::numeric_limits<int32_t>::max();
constexpr auto kLookInterval = std::chrono::milliseconds{100};
constexpr auto kCancelLimit = std::chrono::seconds{5};
constexpr std::string_view kNoConnection = "no connection to the server";

uint64_t CopyPayload(std::string_view front) noexcept {
  if (front.size() <= kFrameHeader || front.front() != PQ_MSG_COPY_DATA) {
    return 0;
  }
  const auto length = absl::big_endian::Load32(front.data() + kFrameTag);
  return length > kInt32 && length <= kMaxMessage ? length - kInt32 : 0;
}

class CopyRows {
 public:
  CopyRows(uint64_t rest, size_t rows) noexcept
    : _skip{rest}, _rows{rows}, _row{rest != 0} {}

  bool operator()(std::span<const char> got) noexcept {
    const char* const data = got.data();
    const size_t size = got.size();
    for (;;) {
      if (_skip == 0 && std::exchange(_row, false) && --_rows == 0) {
        return true;
      }
      if (_seen == size) {
        return false;
      }
      if (_skip != 0) {
        const auto take = std::min<uint64_t>(_skip, size - _seen);
        _skip -= take;
        _seen += take;
        continue;
      }
      for (; _have == 0 && size - _seen >= kFrameHeader;) {
        const auto length = absl::big_endian::Load32(data + _seen + kFrameTag);
        if (data[_seen] != PQ_MSG_COPY_DATA || length < kInt32) {
          return true;
        }
        const auto end = _seen + kFrameTag + uint64_t{length};
        if (end > size) {
          _skip = end - size;
          _row = true;
          _seen = size;
          return false;
        }
        _seen = end;
        if (--_rows == 0) {
          return true;
        }
      }
      if (_seen == size) {
        return false;
      }
      _head[_have++] = data[_seen++];
      if (_have != kFrameHeader) {
        continue;
      }
      _have = 0;
      const auto length = absl::big_endian::Load32(_head + kFrameTag);
      if (_head[0] != PQ_MSG_COPY_DATA || length < kInt32) {
        return true;
      }
      _skip = length - kInt32;
      _row = true;
    }
  }

 private:
  uint64_t _skip;
  size_t _rows;
  size_t _seen = 0;
  size_t _have = 0;
  char _head[kFrameHeader];
  bool _row;
};

bool IsNumericHost(std::string_view host) {
  asio_ns::error_code ec;
  asio_ns::ip::make_address(host, ec);
  return !ec;
}

std::string UserName(uint32_t uid) {
  const auto* entry = ::getpwuid(uid);
  return entry && entry->pw_name ? std::string{entry->pw_name}
                                 : absl::StrCat(uid);
}

std::string RemoteAddress(network::Stream::Socket& socket) {
  asio_ns::error_code ec;
  const auto endpoint = socket.remote_endpoint(ec);
  if (ec || (endpoint.data()->sa_family != AF_INET &&
             endpoint.data()->sa_family != AF_INET6)) {
    return {};
  }
  asio_ns::ip::tcp::endpoint address;
  std::memcpy(address.data(), endpoint.data(), endpoint.size());
  address.resize(endpoint.size());
  return address.address().to_string();
}

std::optional<uint32_t> PeerUid(network::Stream::Socket& socket) {
#ifdef SO_PEERCRED
  ucred credentials{};
  socklen_t size = sizeof(credentials);
  if (::getsockopt(socket.native_handle(), SOL_SOCKET, SO_PEERCRED,
                   &credentials, &size) != 0) {
    return std::nullopt;
  }
  return credentials.uid;
#else
  uid_t uid = 0;
  gid_t gid = 0;
  if (::getpeereid(socket.native_handle(), &uid, &gid) != 0) {
    return std::nullopt;
  }
  return uid;
#endif
}

bool IsResolveError(const asio_ns::error_code& ec) {
  return ec.category() == asio_ns::error::get_netdb_category() ||
         ec.category() == asio_ns::error::get_addrinfo_category();
}

bool IsClosedError(const asio_ns::error_code& ec) {
  return ec == asio_ns::error::eof || ec == asio_ns::error::connection_reset ||
         ec == asio_ns::error::broken_pipe ||
         ec == asio_ns::error::connection_aborted;
}

}  // namespace

int64_t Result::AffectedRows() const noexcept {
  const std::string_view tag = _tag;
  const auto space = tag.rfind(' ');
  if (space == std::string_view::npos) {
    return -1;
  }
  const auto verb = tag.substr(0, tag.find(' '));
  if (verb != "INSERT" && verb != "UPDATE" && verb != "DELETE" &&
      verb != "SELECT" && verb != "MOVE" && verb != "FETCH" && verb != "COPY" &&
      verb != "MERGE") {
    return -1;
  }
  int64_t rows = 0;
  return absl::SimpleAtoi(tag.substr(space + 1), &rows) ? rows : -1;
}

void Result::Clear() noexcept {
  _parameter_types.clear();
  ClearRows();
}

void Result::ClearRows() noexcept {
  _fields.clear();
  _row_starts.clear();
  _cells.clear();
  _data.clear();
  _tag.clear();
  _rows = 0;
  _described = false;
}

void Result::Describe(std::string_view payload) {
  ClearRows();
  _described = true;
  if (payload.size() < 2) {
    return;
  }
  const auto count = absl::big_endian::Load16(payload.data());
  payload.remove_prefix(2);
  _fields.reserve(count);
  for (uint16_t i = 0; i != count; ++i) {
    const auto end = payload.find('\0');
    if (end == std::string_view::npos || payload.size() < end + 1 + 18) {
      return;
    }
    auto& field = _fields.emplace_back();
    field.name = payload.substr(0, end);
    const char* at = payload.data() + end + 1;
    field.table = absl::big_endian::Load32(at);
    field.column = static_cast<int16_t>(absl::big_endian::Load16(at + 4));
    field.type = absl::big_endian::Load32(at + 6);
    field.size = static_cast<int16_t>(absl::big_endian::Load16(at + 10));
    field.modifier = static_cast<int32_t>(absl::big_endian::Load32(at + 12));
    field.format = static_cast<int16_t>(absl::big_endian::Load16(at + 16));
    payload.remove_prefix(end + 1 + 18);
  }
}

bool Result::AddRow(std::string_view payload) {
  if (payload.size() < 2 ||
      absl::big_endian::Load16(payload.data()) != _fields.size()) {
    return false;
  }
  _row_starts.push_back(_data.size());
  _data.append(payload);
  size_t at = 2;
  for (size_t i = 0; i != _fields.size(); ++i) {
    if (payload.size() - at < 4) {
      return false;
    }
    const auto size =
      static_cast<int32_t>(absl::big_endian::Load32(payload.data() + at));
    at += 4;
    if (size < 0) {
      _cells.push_back({0, -1});
      continue;
    }
    if (payload.size() - at < static_cast<size_t>(size)) {
      return false;
    }
    _cells.push_back({static_cast<uint32_t>(at), size});
    at += static_cast<size_t>(size);
  }
  ++_rows;
  return true;
}

Connection::Connection() : _stream{AsyncRuntime::Get().IoPool().Next()} {}

Connection::~Connection() { Close(); }

bool Connection::IsOpen() const noexcept {
  return _stream.IsOpen() && !_broken;
}

void Connection::Interrupt() noexcept {
  _interrupted.store(true, std::memory_order_release);
  _stream.Interrupt();
  absl::MutexLock lock{&_socket_mutex};
  if (_socket >= 0) {
    ::shutdown(_socket, SHUT_RDWR);
  }
}

void Connection::Interrupted() noexcept { Interrupt(); }

void Connection::Wake() noexcept { _stream.Wake(); }

void Connection::ResetError() noexcept {
  _error = {};
  _text.clear();
}

void Connection::ClientError(int errcode, std::string message) {
  if (_error.errmsg.empty()) {
    _error.errcode = errcode;
    _error.errmsg = message;
  }
  absl::StrAppend(&_text, message, "\n");
}

void Connection::ServerError(std::string_view body, std::string_view query) {
  if (_error.errmsg.empty()) {
    _error = ParseErrorResponse(body);
  }
  _text += FormatDiagnostic(body, query);
}

void Connection::ConnectFailed(std::string_view identity, std::string message,
                               int errcode) {
  _error = {};
  _error.errcode = errcode;
  _error.errmsg = absl::StrCat(identity, ": ", message);
  absl::StrAppend(&_text, identity, ": ", message, "\n");
}

bool Connection::Lost(bool sending) {
  _broken = true;
  _transaction = 0;
  const auto& ec = _stream.ErrorCode();
  if (!ec || IsClosedError(ec)) {
    ClientError(ERRCODE_CONNECTION_FAILURE, std::string{kServerClosed});
  } else {
    ClientError(ERRCODE_CONNECTION_FAILURE,
                absl::StrCat(sending ? "could not send data to server: "
                                     : "could not receive data from server: ",
                             ec.message()));
  }
  return false;
}

void Connection::Close() noexcept {
  if (_stream.IsOpen() && !_broken) {
    constexpr char kTerminate[] = {PQ_MSG_TERMINATE, 0, 0, 0, 4};
    const asio_ns::const_buffer piece{kTerminate, sizeof(kTerminate)};
    (void)_stream.Write({&piece, 1});
  }
  {
    absl::MutexLock lock{&_socket_mutex};
    _socket = -1;
  }
  _stream.Close();
  _out.Clear();
  _flushed = _out.TotalCommitted();
  _in.Clear();
  _borrowed = 0;
  _copy_left = 0;
  _broken = false;
  _copy = 0;
  _transaction = 0;
}

bool Connection::Alive() {
  Release();
  return IsOpen() && _copy == 0 && _in.Backlog() == 0 && _stream.Alive();
}

bool Connection::Cancel() {
  if (_backend_key.empty() || !IsOpen()) {
    return false;
  }
  auto host = _host;
  if (!_address.empty()) {
    host.hostaddr = _address;
  }
  Connection request;
  bool plain = !_stream.IsTls();
  if (request.Reach(*_conninfo, host, network::Clock::now() + kCancelLimit,
                    plain) != Outcome::Connected) {
    return false;
  }
  WriteCancelRequest(request._out, _backend_key);
  const bool sent = request.Flush();
  if (sent) {
    char closed = 0;
    (void)request._stream.ReadSome({&closed, 1});
  }
  request._broken = true;
  return sent;
}

template<typename Wait>
network::Stream::Status Connection::Watch(Deadline until, Wait&& wait) {
  for (;;) {
    if (_give_up == kForever && _watched->InterruptPending()) {
      const bool sent = Cancel();
      _give_up = network::Clock::now();
      if (sent) {
        _give_up += kCancelLimit;
      }
    }
    const auto now = network::Clock::now();
    const auto last = std::min(_connect_until, _give_up);
    if (now >= last) {
      return network::Stream::Status::Failed;
    }
    const auto look = std::min({until, last, now + kLookInterval});
    const auto status = wait(look);
    if (status != network::Stream::Status::Again || look == until) {
      return status;
    }
  }
}

bool Connection::Send() {
  const bool sent = _watched ? Watch(kForever,
                                     [&](Deadline until) {
                                       return _stream.WriteUntil(until);
                                     }) == network::Stream::Status::Done
                             : _stream.Write();
  return sent || Lost(true);
}

bool Connection::Flush() {
  if (_out.TotalCommitted() == _flushed) {
    return true;
  }
  auto& pieces = _stream.Outgoing();
  pieces.clear();
  for (const auto piece : _out.Written()) {
    if (!piece.empty()) {
      pieces.emplace_back(piece.data(), piece.size());
    }
  }
  const bool sent = Send();
  _out.Clear();
  _flushed = _out.TotalCommitted();
  return sent;
}

bool Connection::TakeFrame(char& type, std::string_view& payload) {
  Release();
  while (_copy_left != 0) {
    const auto front = _in.Front();
    if (front.empty()) {
      return false;
    }
    const auto skip = std::min<uint64_t>(_copy_left, front.size());
    _in.Consume(skip);
    _copy_left -= skip;
  }
  const auto frame = _frames.TryAssemble(FrameKind::Typed, kMaxMessage);
  if (frame.status == FrameStatus::Ok) {
    _borrowed = frame.recv_consume;
    type = frame.type;
    payload = frame.payload;
    return true;
  }
  if (frame.status != FrameStatus::NeedMore) {
    _broken = true;
    ClientError(ERRCODE_PROTOCOL_VIOLATION,
                "lost synchronization with server: got message type with "
                "invalid length");
  }
  return false;
}

bool Connection::Fill() {
  if (_watched) {
    return FillUntil(kForever) == CopyStatus::Data;
  }
  const auto space = _in.Reserve(kMinRead);
  const auto read =
    _stream.ReadSome({reinterpret_cast<char*>(space.data()), space.size()});
  if (read <= 0) {
    return Lost(false);
  }
  _in.CommitWrite(static_cast<size_t>(read));
  return true;
}

CopyStatus Connection::FillUntil(Deadline until, size_t rows) {
  if (until == kNoWait) {
    return CopyStatus::Pending;
  }
  const auto space = _in.Reserve(kMinRead);
  const std::span<char> into{reinterpret_cast<char*>(space.data()),
                             space.size()};
  size_t read = 0;
  CopyRows counted{_copy_left, rows};
  const auto receive = [&](Deadline deadline) {
    return rows > 1 && _in.Backlog() == 0
             ? _stream.ReadUntil(
                 into, deadline, read,
                 [&](std::span<const char> got) { return counted(got); })
             : _stream.ReadUntil(into, deadline, read);
  };
  const auto status = _watched ? Watch(until, receive) : receive(until);
  if (rows > 1) {
    _stream.HoldReads();
  }
  switch (status) {
    case irs::network::Stream::Status::Done:
      _in.CommitWrite(read);
      return CopyStatus::Data;
    case irs::network::Stream::Status::Again:
      return CopyStatus::Pending;
    default:
      Lost(false);
      _copy = 0;
      return CopyStatus::Failed;
  }
}

bool Connection::ReadFrame(char& type, std::string_view& payload) {
  while (!TakeFrame(type, payload)) {
    if (_broken || !Fill()) {
      return false;
    }
  }
  return true;
}

bool Connection::Open(const ConnHost& host) {
  if (host.IsUnixSocket()) {
    auto path = SocketPath(host);
    if (path.front() == '@') {
      path.front() = '\0';
    }
    return _stream.ConnectUnix(path);
  }
  uint16_t port = 0;
  (void)absl::SimpleAtoi(host.port, &port);
  return _stream.Connect(host.hostaddr.empty() ? host.host : host.hostaddr,
                         port);
}

void Connection::Configure(const ConnInfo& conninfo) {
  if (!conninfo.keepalives) {
    return;
  }
  using Idle =
    asio_ns::detail::socket_option::integer<IPPROTO_TCP, kTcpKeepIdle>;
  using Interval =
    asio_ns::detail::socket_option::integer<IPPROTO_TCP, TCP_KEEPINTVL>;
  using Count =
    asio_ns::detail::socket_option::integer<IPPROTO_TCP, TCP_KEEPCNT>;
  auto& socket = _stream.Lowest();
  asio_ns::error_code ignored;
  socket.set_option(asio_ns::socket_base::keep_alive{true}, ignored);
  if (conninfo.keepalives_idle > 0) {
    socket.set_option(Idle{conninfo.keepalives_idle}, ignored);
  }
  if (conninfo.keepalives_interval > 0) {
    socket.set_option(Interval{conninfo.keepalives_interval}, ignored);
  }
  if (conninfo.keepalives_count > 0) {
    socket.set_option(Count{conninfo.keepalives_count}, ignored);
  }
#ifdef TCP_USER_TIMEOUT
  using UserTimeout =
    asio_ns::detail::socket_option::integer<IPPROTO_TCP, TCP_USER_TIMEOUT>;
  if (conninfo.tcp_user_timeout > 0) {
    socket.set_option(UserTimeout{conninfo.tcp_user_timeout}, ignored);
  }
#endif
}

bool Connection::NegotiateTls(const ConnInfo& conninfo, const ConnHost& host,
                              bool& plain) {
  const auto identity = ServerIdentity(host, _address);
  if (conninfo.sslmode == SslMode::VerifyFull && host.host.empty()) {
    ConnectFailed(identity,
                  "host name must be specified for a verified SSL connection",
                  ERRCODE_CONNECTION_FAILURE);
    return false;
  }
  TlsSettings settings;
  try {
    settings = MakeTlsSettings(conninfo);
  } catch (const SqlException& ex) {
    ConnectFailed(identity, ex.message(), ERRCODE_CONNECTION_FAILURE);
    return false;
  }
  if (conninfo.sslnegotiation == SslNegotiation::Postgres) {
    const auto mark = _text.size();
    WriteSslRequest(_out);
    char answer = 0;
    if (!Flush() || !_stream.ReadExactly({&answer, 1})) {
      _text.resize(mark);
      ConnectFailed(identity, std::string{kServerClosed},
                    ERRCODE_CONNECTION_FAILURE);
      return false;
    }
    std::string error;
    switch (OnSslAnswer(answer, conninfo.sslmode, error)) {
      case SslAnswer::Tls:
        break;
      case SslAnswer::Plain:
        plain = true;
        return true;
      case SslAnswer::Fail:
        ConnectFailed(identity, std::move(error), ERRCODE_CONNECTION_FAILURE);
        return false;
    }
  }
  uint16_t port = 0;
  (void)absl::SimpleAtoi(host.port, &port);
  const network::TlsOptions options{
    .verify = settings.verify_peer,
    .verify_host = settings.verify_host,
    .sni = settings.sni && !host.host.empty() && !IsNumericHost(host.host),
    .ca_file = settings.root_cert,
    .crl_file = settings.crl_file,
    .crl_dir = settings.crl_dir,
    .cert_file = settings.cert_file,
    .key_file = settings.key_file,
    .key_password = settings.key_password,
    .alpn = conninfo.sslnegotiation == SslNegotiation::Direct
              ? std::string_view{"\x0apostgresql"}
              : std::string_view{},
    .min_version = settings.min_version,
    .max_version = settings.max_version,
  };
  if (!_stream.StartTls(host.host, port, options)) {
    ConnectFailed(identity, _stream.Error(), ERRCODE_CONNECTION_FAILURE);
    return false;
  }
  return true;
}

Outcome Connection::RunHandshake(const ConnInfo& conninfo, const ConnHost& host,
                                 bool tls) {
  Handshake shake{
    conninfo,
    host,
    _options,
    tls,
    tls ? network::EndPointBinding(SSL_get0_peer_certificate(_stream.Tls()))
        : std::string{},
    tls && _stream.CertificateRequested()};
  shake.Start(_out);
  const auto identity = ServerIdentity(host, _address);
  const auto mark = _text.size();
  bool sent = Flush();
  for (;;) {
    char type = 0;
    std::string_view payload;
    Handshake::Step step;
    if (!sent || !ReadFrame(type, payload)) {
      _text.resize(mark);
      step = shake.Lost();
    } else {
      step = shake.On(type, payload, _out);
      if (step != Handshake::Step::Failed && !Flush()) {
        _text.resize(mark);
        step = shake.Lost();
      }
    }
    if (step == Handshake::Step::Ready) {
      _transaction = payload.empty() ? 'I' : payload.front();
      _parameters = shake.Parameters();
      _backend_key = shake.BackendKey();
      _server_version = shake.ServerVersion();
      ResetError();
      return CheckSession(conninfo, host);
    }
    if (step == Handshake::Step::Failed) {
      _error = shake.Error();
      _error.errmsg = absl::StrCat(identity, ": ", _error.errmsg);
      absl::StrAppend(&_text, identity, ": ", shake.ErrorText());
      return shake.Failure();
    }
    sent = true;
  }
}

Outcome Connection::CheckSession(const ConnInfo& conninfo,
                                 const ConnHost& host) {
  const auto attrs = conninfo.target_session_attrs;
  std::string answer;
  if (const auto query = SessionAttrsQuery(attrs, _parameters);
      !query.empty()) {
    Result result;
    if (!Execute(query, &result)) {
      return Outcome::Stop;
    }
    if (result.Rows() == 0 || result.Columns() == 0 || result.IsNull(0, 0)) {
      ConnectFailed(ServerIdentity(host, _address),
                    "could not determine the server state",
                    ERRCODE_CONNECTION_FAILURE);
      return Outcome::NextHost;
    }
    answer = result.Value(0, 0);
  }
  if (const auto problem = SessionAttrsProblem(attrs, _parameters, answer);
      !problem.empty()) {
    ConnectFailed(ServerIdentity(host, _address), std::string{problem},
                  ERRCODE_CONNECTION_FAILURE);
    return Outcome::NextHost;
  }
  return Outcome::Connected;
}

Outcome Connection::Reach(const ConnInfo& conninfo, const ConnHost& host,
                          Deadline deadline, bool& plain) {
  {
    absl::MutexLock lock{&_socket_mutex};
    _socket = -1;
  }
  _stream.Close();
  if (_interrupted.load(std::memory_order_acquire)) {
    ClientError(ERRCODE_CONNECTION_FAILURE, "connection attempt interrupted");
    return Outcome::Stop;
  }
  _out.Clear();
  _flushed = _out.TotalCommitted();
  _in.Clear();
  _borrowed = 0;
  _copy_left = 0;
  _broken = false;
  _address.clear();
  _backend_key.clear();
  _connect_until = deadline;
  _stream.SetTimeouts(network::Clock::duration::max(), deadline);
  if (!Open(host)) {
    const auto& ec = _stream.ErrorCode();
    if (_stream.TimedOut()) {
      ConnectFailed(ServerIdentity(host, {}), "timeout expired",
                    ERRCODE_CONNECTION_FAILURE);
    } else if (IsResolveError(ec)) {
      _error = {};
      ClientError(ERRCODE_CONNECTION_FAILURE,
                  absl::StrCat("could not translate host name \"", host.host,
                               "\" to address: ", ec.message()));
    } else if (ec == asio_ns::error::name_too_long) {
      _error = {};
      ClientError(ERRCODE_CONNECTION_FAILURE,
                  absl::StrCat("Unix-domain socket path \"", SocketPath(host),
                               "\" is too long (maximum ",
                               sizeof(sockaddr_un::sun_path) - 1, " bytes)"));
    } else {
      ConnectFailed(
        ServerIdentity(host, {}),
        absl::StrCat(ec.message(),
                     host.IsUnixSocket()
                       ? "\n\tIs the server running locally and accepting "
                         "connections on that socket?"
                       : "\n\tIs the server running on that host and "
                         "accepting TCP/IP connections?"),
        ERRCODE_CONNECTION_FAILURE);
    }
    return Outcome::NextHost;
  }
  {
    absl::MutexLock lock{&_socket_mutex};
    _socket = _stream.Lowest().native_handle();
    if (_interrupted.load(std::memory_order_acquire)) {
      ::shutdown(_socket, SHUT_RDWR);
    }
  }
  _address = RemoteAddress(_stream.Lowest());
  if (!host.IsUnixSocket()) {
    Configure(conninfo);
  } else if (!conninfo.requirepeer.empty()) {
    const auto uid = PeerUid(_stream.Lowest());
    const auto peer = uid ? UserName(*uid) : std::string{};
    if (peer != conninfo.requirepeer) {
      ConnectFailed(
        ServerIdentity(host, {}),
        uid ? absl::StrCat("requirepeer specifies \"", conninfo.requirepeer,
                           "\", but actual peer user name is \"", peer, "\"")
            : std::string{"could not get peer credentials"},
        ERRCODE_CONNECTION_FAILURE);
      return Outcome::Stop;
    }
  }
  return plain || NegotiateTls(conninfo, host, plain) ? Outcome::Connected
                                                      : Outcome::NextEncryption;
}

Outcome Connection::Attempt(const ConnInfo& conninfo, const ConnHost& host,
                            Encryption encryption) {
  const auto deadline = conninfo.connect_timeout.count() > 0
                          ? network::Clock::now() + conninfo.connect_timeout
                          : kForever;
  bool plain = encryption == Encryption::Plain;
  if (const auto reached = Reach(conninfo, host, deadline, plain);
      reached != Outcome::Connected) {
    return reached;
  }
  auto outcome = RunHandshake(conninfo, host, !plain);
  if (outcome == Outcome::NextEncryption && encryption == Encryption::Tls &&
      plain) {
    outcome = Outcome::Stop;
  }
  if (outcome == Outcome::Connected) {
    _stream.SetTimeouts(network::Clock::duration::max());
    _connect_until = kForever;
    _host = host;
  }
  return outcome;
}

bool Connection::Connect(const ConnInfo& conninfo,
                         const StartupOptions& options) {
  Close();
  ResetError();
  _conninfo = conninfo;
  _options = options;
  if (_conninfo->user.empty()) {
    _conninfo->user = UserName(::geteuid());
  }
  if (const auto problem = CheckConnInfo(*_conninfo); !problem.empty()) {
    ClientError(ERRCODE_CONNECTION_FAILURE, std::string{problem});
    return false;
  }
  const auto account = _watched ? _watched->GetSchedulerAccount() : nullptr;
  if (account) {
    account->interrupts.Listen(*this);
  }
  const absl::Cleanup unlisten = [&] {
    if (account) {
      account->interrupts.Unlisten(*this);
    }
  };
  const bool connected = ConnectHosts(
    *_conninfo, absl::Uniform<uint64_t>(absl::BitGen{}),
    [&](const ConnInfo& arranged, const ConnHost& host, Encryption encryption) {
      return Attempt(arranged, host, encryption);
    });
  if (!connected) {
    {
      absl::MutexLock lock{&_socket_mutex};
      _socket = -1;
    }
    _stream.Close();
    _broken = false;
    return false;
  }
  return true;
}

bool Connection::Reset() {
  if (!_conninfo) {
    return false;
  }
  const auto conninfo = std::move(*_conninfo);
  const auto options = std::move(_options);
  return Connect(conninfo, options);
}

bool Connection::Begin() {
  ResetError();
  _give_up = kForever;
  if (!IsOpen()) {
    ClientError(ERRCODE_CONNECTION_FAILURE, std::string{kNoConnection});
    return false;
  }
  if (_copy == PQ_MSG_COPY_IN_RESPONSE) {
    WriteCopyFail(_out, "COPY aborted by the client");
  } else if (_copy == PQ_MSG_COPY_BOTH_RESPONSE) {
    WriteCopyDone(_out);
  }
  if (_copy != 0 && !Flush()) {
    return false;
  }
  if (_copy != 0 && !Collect({}, nullptr, nullptr, nullptr) && !IsOpen()) {
    return false;
  }
  ResetError();
  return true;
}

bool Connection::Collect(std::string_view query, Result* result,
                         std::vector<Result>* results, char* copy) {
  bool statement_rows = false;
  for (;;) {
    char type = 0;
    std::string_view payload;
    if (!ReadFrame(type, payload)) {
      return false;
    }
    switch (type) {
      case PQ_MSG_ROW_DESCRIPTION:
        if (results) {
          result = &results->emplace_back();
        }
        if (result) {
          result->Describe(payload);
        }
        statement_rows = true;
        break;
      case PQ_MSG_DATA_ROW:
        if (result && !result->AddRow(payload)) {
          _broken = true;
          ClientError(ERRCODE_PROTOCOL_VIOLATION,
                      "unexpected field count in \"D\" message");
          return false;
        }
        break;
      case PQ_MSG_COMMAND_COMPLETE:
        if (result && (statement_rows || !results)) {
          if (!statement_rows) {
            result->ClearRows();
          }
          result->_tag = payload.substr(0, payload.find('\0'));
        }
        statement_rows = false;
        break;
      case PQ_MSG_PARAMETER_DESCRIPTION:
        if (result && payload.size() >= 2) {
          const auto count = absl::big_endian::Load16(payload.data());
          result->_parameter_types.clear();
          for (size_t i = 0; i != count && 2 + (i + 1) * 4 <= payload.size();
               ++i) {
            result->_parameter_types.push_back(
              absl::big_endian::Load32(payload.data() + 2 + i * 4));
          }
        }
        break;
      case PQ_MSG_NO_DATA:
        if (result) {
          result->ClearRows();
        }
        break;
      case PQ_MSG_ERROR_RESPONSE:
        ServerError(payload, query);
        break;
      case PQ_MSG_COPY_IN_RESPONSE:
      case PQ_MSG_COPY_OUT_RESPONSE:
      case PQ_MSG_COPY_BOTH_RESPONSE:
        if (copy) {
          *copy = type;
          return true;
        }
        if (type == PQ_MSG_COPY_IN_RESPONSE) {
          WriteCopyFail(_out, "COPY FROM STDIN is not supported here");
          if (!Flush()) {
            return false;
          }
        }
        break;
      case PQ_MSG_PARAMETER_STATUS:
        StoreParameter(_parameters, payload);
        break;
      case PQ_MSG_READY_FOR_QUERY:
        _transaction = payload.empty() ? 'I' : payload.front();
        _copy = 0;
        return _error.errmsg.empty();
      default:
        break;
    }
  }
}

bool Connection::Execute(std::string_view sql, Result* result) {
  if (!Begin()) {
    return false;
  }
  WriteQuery(_out, sql);
  if (!Flush()) {
    return false;
  }
  if (result) {
    result->Clear();
  }
  return Collect(sql, result, nullptr, nullptr);
}

bool Connection::Execute(std::string_view sql, std::vector<Result>& results) {
  if (!Begin()) {
    return false;
  }
  WriteQuery(_out, sql);
  if (!Flush()) {
    return false;
  }
  results.clear();
  return Collect(sql, nullptr, &results, nullptr);
}

bool Connection::Execute(std::string_view sql, const Parameters& parameters,
                         int16_t result_format, Result& result) {
  if (!Begin()) {
    return false;
  }
  WriteParse(_out, {}, sql, parameters.types);
  WriteBind(_out, {}, {},
            {.values = parameters.values,
             .formats = parameters.formats,
             .result_formats = {&result_format, 1}});
  WriteDescribe(_out, 'P', {});
  WriteExecute(_out, {}, 0);
  WriteEmptyFrame(_out, PQ_MSG_SYNC);
  if (!Flush()) {
    return false;
  }
  result.Clear();
  return Collect(sql, &result, nullptr, nullptr);
}

bool Connection::Describe(std::string_view sql, Result& result) {
  if (!Begin()) {
    return false;
  }
  WriteParse(_out, {}, sql, {});
  WriteDescribe(_out, 'S', {});
  WriteEmptyFrame(_out, PQ_MSG_SYNC);
  if (!Flush()) {
    return false;
  }
  result.Clear();
  return Collect(sql, &result, nullptr, nullptr);
}

bool Connection::StartCopy(std::string_view sql, char expected,
                           const CopyCheck& check) {
  if (!Begin()) {
    return false;
  }
  if (!check.before.empty()) {
    WriteQuery(_out, check.before);
  }
  if (check.described) {
    WriteParse(_out, {}, check.select, {});
    WriteDescribe(_out, 'S', {});
    WriteEmptyFrame(_out, PQ_MSG_SYNC);
    check.described->Clear();
  }
  WriteQuery(_out, sql);
  if (!Flush()) {
    return false;
  }
  if (!check.before.empty() &&
      !Collect(check.before, nullptr, nullptr, nullptr) && _broken) {
    return false;
  }
  if (check.described &&
      !Collect(check.select, check.described, nullptr, nullptr) && _broken) {
    return false;
  }
  _query = sql;
  char copy = 0;
  if (!Collect(sql, nullptr, nullptr, &copy)) {
    return false;
  }
  if (copy != expected) {
    _broken = copy != 0;
    ClientError(ERRCODE_PROTOCOL_VIOLATION,
                copy != 0 ? "unexpected COPY response"
                : expected == PQ_MSG_COPY_IN_RESPONSE
                  ? "query did not start a COPY FROM STDIN"
                  : "query did not start a COPY TO STDOUT");
    return false;
  }
  _copy = expected;
  return _error.errmsg.empty();
}

bool Connection::StartCopyOut(std::string_view sql, const CopyCheck& check) {
  return StartCopy(sql, PQ_MSG_COPY_OUT_RESPONSE, check);
}

bool Connection::StartCopyBoth(std::string_view sql) {
  return StartCopy(sql, PQ_MSG_COPY_BOTH_RESPONSE);
}

bool Connection::StartCopyIn(std::string_view sql, const CopyCheck& check) {
  return StartCopy(sql, PQ_MSG_COPY_IN_RESPONSE, check);
}

CopyStatus Connection::NextCopyData(std::string_view& data, Deadline until) {
  for (;;) {
    char type = 0;
    std::string_view payload;
    if (!TakeFrame(type, payload)) {
      if (_broken) {
        _copy = 0;
        return CopyStatus::Failed;
      }
      if (const auto filled = FillUntil(until); filled != CopyStatus::Data) {
        return filled;
      }
      continue;
    }
    if (type == PQ_MSG_COPY_DATA) {
      data = payload;
      return CopyStatus::Data;
    }
    if (const auto status = CopyMessage(type, payload)) {
      return *status;
    }
  }
}

CopyStatus Connection::NextCopyPiece(std::string_view& piece, Deadline until,
                                     size_t rows) {
  for (;;) {
    Release();
    if (_copy_left != 0) {
      if (const auto front = _in.Front(); !front.empty()) {
        const auto take = std::min<uint64_t>(_copy_left, front.size());
        piece = front.substr(0, take);
        _copy_left -= take;
        _borrowed = take;
        return CopyStatus::Data;
      }
    } else if (const auto front = _in.Front();
               const auto payload = CopyPayload(front)) {
      const auto take =
        std::min<uint64_t>(payload, front.size() - kFrameHeader);
      piece = front.substr(kFrameHeader, take);
      _copy_left = payload - take;
      _borrowed = kFrameHeader + take;
      return CopyStatus::Data;
    } else if (const auto head = _frames.Peek(FrameKind::Typed);
               head && head->type == PQ_MSG_COPY_DATA &&
               head->length >= kInt32 && head->length <= kMaxMessage) {
      _in.Consume(kFrameHeader);
      _copy_left = head->length - kInt32;
      continue;
    } else {
      char type = 0;
      std::string_view payload;
      if (TakeFrame(type, payload)) {
        if (const auto status = CopyMessage(type, payload)) {
          return *status;
        }
        continue;
      }
      if (_broken) {
        _copy = 0;
        return CopyStatus::Failed;
      }
    }
    if (const auto filled = FillUntil(until, rows);
        filled != CopyStatus::Data) {
      return filled;
    }
  }
}

size_t Connection::TakeCopyRows(absl::FunctionRef<bool(std::string_view)> row) {
  if (_copy_left != 0) {
    return 0;
  }
  Release();
  const auto front = _in.Front();
  size_t taken = 0;
  size_t rows = 0;
  for (;;) {
    const auto rest = front.substr(taken);
    const auto payload = CopyPayload(rest);
    if (payload == 0 || rest.size() - kFrameHeader < payload) {
      break;
    }
    taken += kFrameHeader + payload;
    ++rows;
    if (!row(rest.substr(kFrameHeader, payload))) {
      break;
    }
  }
  _borrowed = taken;
  return rows;
}

std::optional<CopyStatus> Connection::CopyMessage(char type,
                                                  std::string_view payload) {
  switch (type) {
    case PQ_MSG_COPY_DONE:
      if (_copy == PQ_MSG_COPY_BOTH_RESPONSE) {
        _copy = 0;
        _broken = true;
        return CopyStatus::Done;
      }
      break;
    case PQ_MSG_ERROR_RESPONSE:
      ServerError(payload, _query);
      break;
    case PQ_MSG_PARAMETER_STATUS:
      StoreParameter(_parameters, payload);
      break;
    case PQ_MSG_READY_FOR_QUERY:
      _transaction = payload.empty() ? 'I' : payload.front();
      _copy = 0;
      return _error.errmsg.empty() ? CopyStatus::Done : CopyStatus::Failed;
    default:
      break;
  }
  return std::nullopt;
}

bool Connection::FlushBacklog() {
  return _out.TotalCommitted() - _flushed < kFlushBacklog || Flush();
}

bool Connection::PutCopyData(std::string_view data) {
  if (data.size() < kDirectWrite) {
    WriteCopyData(_out, data);
    return FlushBacklog();
  }
  if (!Flush()) {
    return false;
  }
  uint8_t header[kFrameHeader];
  header[0] = PQ_MSG_COPY_DATA;
  absl::big_endian::Store32(header + kFrameTag,
                            static_cast<uint32_t>(data.size() + kInt32));
  auto& pieces = _stream.Outgoing();
  pieces.clear();
  pieces.emplace_back(header, sizeof(header));
  pieces.emplace_back(data.data(), data.size());
  return Send();
}

bool Connection::EndCopyIn(Result* result) {
  WriteCopyDone(_out);
  if (!Flush()) {
    return false;
  }
  if (result) {
    result->Clear();
  }
  const auto query = std::move(_query);
  return Collect(query, result, nullptr, nullptr);
}

}  // namespace irs::pg
