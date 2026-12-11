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

#include "replication/publisher_session.h"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/random/random.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <chrono>
#include <exception>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/network/asio_awaitable.hpp>
#include <iresearch/network/io_thread_pool.hpp>
#include <iresearch/network/stream.hpp>
#include <iresearch/pg/protocol.hpp>
#include <iresearch/pg/wire.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <utility>
#include <yaclib/async/contract.hpp>

#include "network/tls_context.h"

namespace sdb::replication {
namespace {

using irs::pg::Encryption;
using irs::pg::FrameKind;
using irs::pg::FrameStatus;
using irs::pg::Outcome;

bool IsIpAddress(std::string_view host) {
  asio_ns::error_code ec;
  asio_ns::ip::make_address(host, ec);
  return !ec;
}

int OnCertificateRequest(SSL*, void* requested) {
  *static_cast<bool*>(requested) = true;
  return 1;
}

}  // namespace

PublisherTls::PublisherTls(const irs::pg::ConnInfo& conninfo,
                           size_t host_index) {
  if (!absl::c_contains(
        irs::pg::EncryptionOrder(conninfo, conninfo.hosts.at(host_index)),
        Encryption::Tls)) {
    return;
  }
  try {
    auto settings = irs::pg::MakeTlsSettings(conninfo);
    tls = network::BuildClientTlsContext({
      .verify_peer = settings.verify_peer,
      .root_cert = std::move(settings.root_cert),
      .cert_file = std::move(settings.cert_file),
      .key_file = std::move(settings.key_file),
      .key_password = std::move(settings.key_password),
      .crl_file = std::move(settings.crl_file),
      .crl_dir = std::move(settings.crl_dir),
    });
    SSL_CTX_set_cert_cb(tls.native_handle(), &OnCertificateRequest,
                        &certificate_requested);
  } catch (const std::exception& ex) {
    tls_error = ex.what();
  }
}

PublisherSession::PublisherSession(irs::network::IoExecutor& exec,
                                   irs::pg::ConnInfo conninfo,
                                   size_t host_index, size_t encryption,
                                   std::string application_name,
                                   bool require_password)
  : PublisherTls{conninfo, host_index},
    PgWireSession{exec, PublisherTls::tls, ClientTag{}},
    _conninfo{std::move(conninfo)},
    _host{_conninfo.hosts.at(host_index)},
    _host_index{host_index},
    _encryption{encryption},
    _options{
      .application_name = std::move(application_name),
      .replication = "database",
      .options =
        "-c datestyle=ISO -c intervalstyle=postgres -c extra_float_digits=3",
      .client_encoding = "UTF8",
      .require_password = require_password,
    } {}

yaclib::Task<bool> PublisherSession::Guarded(yaclib::Task<bool> task) {
  try {
    co_return co_await std::move(task);
  } catch (const std::exception& ex) {
    Fail(irs::pg::ToSqlError(ex));
  }
  co_return false;
}

void PublisherSession::Fail(irs::pg::SqlErrorData error) {
  if (_error.errmsg.empty()) {
    _error = std::move(error);
  }
}

void PublisherSession::Fail(int errcode, std::string message) {
  irs::pg::SqlErrorData error;
  error.errcode = errcode;
  error.errmsg = std::move(message);
  Fail(std::move(error));
}

void PublisherSession::Failed(Outcome failure, std::string message) {
  _failure = failure;
  Fail(ERRCODE_CONNECTION_FAILURE,
       absl::StrCat(irs::pg::ServerIdentity(_host, {}), ": ", message));
}

yaclib::Task<bool> PublisherSession::Connect() {
  if (const auto problem = irs::pg::CheckConnInfo(_conninfo);
      !problem.empty()) {
    Fail(ERRCODE_CONNECTION_FAILURE, std::string{problem});
    co_return false;
  }
  if (!co_await OpenSocket()) {
    co_return false;
  }
  const bool tls =
    irs::pg::EncryptionOrder(_conninfo, _host)[_encryption] == Encryption::Tls;
  bool plain = !tls;
  if (tls && !co_await NegotiateTls(plain)) {
    co_return false;
  }
  if (!co_await Authenticate(!plain)) {
    if (_failure == Outcome::NextEncryption && tls && plain) {
      _failure = Outcome::Stop;
    }
    co_return false;
  }
  co_return co_await CheckSessionAttrs();
}

yaclib::Task<bool> PublisherSession::CheckSessionAttrs() {
  const auto attrs = _conninfo.target_session_attrs;
  std::string answer;
  if (const auto query = irs::pg::SessionAttrsQuery(attrs, _parameters);
      !query.empty()) {
    std::vector<PublisherRow> rows;
    if (!co_await Query(query, &rows)) {
      co_return false;
    }
    if (rows.empty() || rows.front().empty() || !rows.front().front()) {
      Failed(Outcome::NextHost, "could not determine the server state");
      co_return false;
    }
    answer = *rows.front().front();
  }
  if (const auto problem =
        irs::pg::SessionAttrsProblem(attrs, _parameters, answer);
      !problem.empty()) {
    Failed(Outcome::NextHost, std::string{problem});
    co_return false;
  }
  co_return true;
}

yaclib::Task<bool> PublisherSession::OpenSocket() {
  _failure = Outcome::NextHost;
  SDB_IF_FAILURE("publisher_slow_connect") {
    asio_ns::steady_timer delay{this->_io, std::chrono::seconds{3}};
    co_await irs::network::Async<void>([&](auto&& handler) {
      delay.async_wait(std::forward<decltype(handler)>(handler));
    }).NoThrow();
  }
  std::optional<asio_ns::steady_timer> timeout;
  if (_conninfo.connect_timeout.count() > 0) {
    timeout.emplace(this->_io, _conninfo.connect_timeout);
    timeout->async_wait([this](const asio_ns::error_code& ec) {
      if (!ec) {
        this->_socket.Lowest().cancel();
      }
    });
  }
  asio_ns::error_code connect_ec;
  if (_host.IsUnixSocket()) {
    auto path = irs::pg::SocketPath(_host);
    if (path.front() == '@') {
      path.front() = '\0';
    }
    const asio_ns::generic::stream_protocol::endpoint endpoint{
      asio_ns::local::stream_protocol::endpoint{path}};
    connect_ec = co_await irs::network::Async<void>([&](auto&& handler) {
                   this->_socket.Lowest().async_connect(
                     endpoint, std::forward<decltype(handler)>(handler));
                 }).NoThrow();
  } else {
    const std::string& address =
      _host.hostaddr.empty() ? _host.host : _host.hostaddr;
    asio_ns::ip::tcp::resolver resolver{this->_io};
    auto [resolve_ec, endpoints] =
      co_await irs::network::Async<asio_ns::ip::tcp::resolver::results_type>(
        [&](auto&& handler) {
          resolver.async_resolve(address, _host.port,
                                 std::forward<decltype(handler)>(handler));
        })
        .NoThrow();
    if (resolve_ec) {
      if (timeout) {
        timeout->cancel();
      }
      Fail(ERRCODE_CONNECTION_FAILURE,
           absl::StrCat("could not translate host name \"", address,
                        "\" to address: ", resolve_ec.message()));
      co_return false;
    }
    std::vector<asio_ns::generic::stream_protocol::endpoint> targets;
    for (const auto& entry : endpoints) {
      targets.emplace_back(entry.endpoint());
    }
    auto [ec, endpoint] =
      co_await irs::network::Async<asio_ns::generic::stream_protocol::endpoint>(
        [&](auto&& handler) {
          asio_ns::async_connect(this->_socket.Lowest(), targets,
                                 std::forward<decltype(handler)>(handler));
        })
        .NoThrow();
    connect_ec = ec;
    if (!ec) {
      this->_socket.Lowest().set_option(asio_ns::ip::tcp::no_delay{true});
    }
  }
  if (timeout) {
    timeout->cancel();
  }
  if (this->SendBroken()) {
    this->Close();
    co_return false;
  }
  if (connect_ec) {
    Failed(Outcome::NextHost, connect_ec == asio_ns::error::operation_aborted
                                ? std::string{"timeout expired"}
                                : connect_ec.message());
    co_return false;
  }
  co_return true;
}

yaclib::Task<bool> PublisherSession::NegotiateTls(bool& plain) {
  if (!tls_error.empty()) {
    Failed(Outcome::NextEncryption, tls_error);
    co_return false;
  }
  if (_conninfo.sslmode == irs::pg::SslMode::VerifyFull && _host.host.empty()) {
    Failed(Outcome::NextEncryption,
           "host name must be specified for a verified SSL connection");
    co_return false;
  }
  irs::pg::WriteSslRequest(this->_send);
  this->KickSend();
  std::array<uint8_t, 1> answer{};
  auto [ec, n] = co_await this->_socket.ReadSome(answer).NoThrow();
  if (ec || n != 1) {
    Failed(Outcome::NextEncryption, std::string{irs::pg::kServerClosed});
    co_return false;
  }
  std::string error;
  switch (irs::pg::OnSslAnswer(static_cast<char>(answer[0]), _conninfo.sslmode,
                               error)) {
    case irs::pg::SslAnswer::Tls:
      break;
    case irs::pg::SslAnswer::Plain:
      plain = true;
      co_return true;
    case irs::pg::SslAnswer::Fail:
      Failed(Outcome::Stop, std::move(error));
      co_return false;
  }
  auto& stream = this->_socket.TlsStream();
  if (_conninfo.sslsni && !_host.host.empty() && !IsIpAddress(_host.host)) {
    SSL_set_tlsext_host_name(stream.native_handle(), _host.host.c_str());
  }
  if (_conninfo.sslmode == irs::pg::SslMode::VerifyFull) {
    stream.set_verify_callback(
      asio_ns::ssl::host_name_verification(_host.host));
  }
  const auto handshake_ec =
    co_await this->_socket.Handshake(asio_ns::ssl::stream_base::client)
      .NoThrow();
  if (handshake_ec) {
    Failed(Outcome::NextEncryption,
           absl::StrCat("SSL error: ", handshake_ec.message()));
    co_return false;
  }
  this->_socket.MarkTls();
  co_return true;
}

yaclib::Task<bool> PublisherSession::Authenticate(bool tls) {
  irs::pg::Handshake shake{
    _conninfo,
    _host,
    _options,
    tls,
    tls ? irs::network::EndPointBinding(SSL_get0_peer_certificate(
            this->_socket.TlsStream().native_handle()))
        : std::string{},
    certificate_requested};
  shake.Start(this->_send);
  this->KickSend();
  for (;;) {
    auto frame = co_await NextFrame(FrameKind::Typed, this->_max_message);
    irs::pg::Handshake::Step step;
    if (frame.status != FrameStatus::Ok) {
      step = shake.Lost();
    } else {
      step = shake.On(frame.type, frame.payload, this->_send);
      this->_frames.Consume(frame);
      this->KickSend();
    }
    if (step == irs::pg::Handshake::Step::Ready) {
      _parameters = shake.Parameters();
      _server_version = shake.ServerVersion();
      co_return true;
    }
    if (step == irs::pg::Handshake::Step::Failed) {
      _failure = shake.Failure();
      auto error = shake.Error();
      error.errmsg =
        absl::StrCat(irs::pg::ServerIdentity(_host, {}), ": ", error.errmsg);
      Fail(std::move(error));
      co_return false;
    }
  }
}

void PublisherSession::SendQuery(std::string_view sql) {
  irs::pg::WriteQuery(this->_send, sql);
  this->KickSend();
}

yaclib::Task<bool> PublisherSession::Query(std::string_view sql,
                                           std::vector<PublisherRow>* rows) {
  SendQuery(sql);
  co_return co_await ReadUntilReady(rows);
}

yaclib::Task<bool> PublisherSession::ReadUntilReady(
  std::vector<PublisherRow>* rows) {
  bool ok = true;
  for (;;) {
    auto frame = co_await NextFrame(FrameKind::Typed, this->_max_message);
    if (frame.status != FrameStatus::Ok) {
      Fail(ERRCODE_CONNECTION_FAILURE,
           "server closed the connection unexpectedly");
      co_return false;
    }
    const char type = frame.type;
    const std::string_view payload = frame.payload;
    if (type == PQ_MSG_DATA_ROW && rows && payload.size() >= 2) {
      const auto columns = absl::big_endian::Load16(payload.data());
      auto& row = rows->emplace_back();
      row.reserve(columns);
      size_t pos = 2;
      for (uint16_t i = 0; i < columns && pos + 4 <= payload.size(); ++i) {
        const auto size =
          static_cast<int32_t>(absl::big_endian::Load32(payload.data() + pos));
        pos += 4;
        if (size < 0) {
          row.emplace_back(std::nullopt);
          continue;
        }
        row.emplace_back(std::string{payload.substr(pos, size)});
        pos += static_cast<size_t>(size);
      }
    } else if (type == PQ_MSG_ERROR_RESPONSE) {
      Fail(irs::pg::ParseErrorResponse(payload));
      ok = false;
    }
    this->_frames.Consume(frame);
    if (type == PQ_MSG_READY_FOR_QUERY) {
      co_return ok;
    }
  }
}

void PublisherCall::Start(Body body, yaclib::Promise<PublisherResult> promise) {
  Run(std::move(body), std::move(promise)).Detach();
}

yaclib::Task<> PublisherCall::Run(Body body,
                                  yaclib::Promise<PublisherResult> promise) {
  auto self = this->shared_from_this();
  auto writer = this->SendWriter();
  PublisherResult result;
  result.connected = co_await Guarded(Connect());
  if (result.connected) {
    result.server_version = ServerVersion();
    result.ok = co_await Guarded(body(*this));
  }
  result.failure = Failure();
  result.error = Error();
  this->Stop();
  co_await std::move(writer);
  std::move(promise).Set(std::move(result));
  co_return {};
}

PublisherResult CallPublisher(const irs::pg::ConnInfo& conninfo,
                              std::string_view application_name,
                              bool require_password, PublisherCall::Body body) {
  auto* pool = &irs::Runtime::Get().IoPool();
  PublisherResult result;
  irs::pg::ConnectHosts(
    conninfo, absl::Uniform<uint64_t>(absl::BitGen{}),
    [&](const irs::pg::ConnInfo& arranged, const irs::pg::ConnHost& host,
        Encryption encryption) {
      const auto order = irs::pg::EncryptionOrder(arranged, host);
      auto& exec = pool->Next();
      auto call = duckdb::make_shared_ptr<PublisherCall>(
        exec, arranged, static_cast<size_t>(&host - arranged.hosts.data()),
        static_cast<size_t>(absl::c_find(order, encryption) - order.begin()),
        std::string{application_name}, require_password);
      auto [future, promise] = yaclib::MakeContract<PublisherResult>();
      asio_ns::post(exec.Context(),
                    [call, body, promise = std::move(promise)]() mutable {
                      call->Start(std::move(body), std::move(promise));
                    });
      result = std::move(future).Get().Ok();
      return result.connected ? Outcome::Connected : result.failure;
    });
  return result;
}

}  // namespace sdb::replication
