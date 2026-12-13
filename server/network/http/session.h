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
#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iresearch/catalog/catalog_search_path.hpp>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/prepared_statement.hpp>
#include <iresearch/main/query_parameters.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>
#include <yaclib/algo/wait_group.hpp>
#include <yaclib/async/future.hpp>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/coro.hpp>
#include <yaclib/coro/future.hpp>
#include <yaclib/coro/task.hpp>

#include "catalog/transaction.h"
#include "network/cancel_registry.h"
#include "network/connection.h"
#include "network/cpu_resumer.h"
#include "network/credentials.h"
#include "network/gate.h"
#include "network/http/auth.h"
#include "network/http/common.h"
#include "network/http/h1_codec.h"
#include "network/http/handler.h"
#include "network/http/response_writer.h"
#include "network/http/router.h"
#include "network/io_executor.h"
#include "network/pg/hba.h"
#include "network/pg/ldap_client.h"
#include "network/pg/radius_client.h"
#include "network/socket.h"
#include "pg/connection_context.h"
#include "server/utils/asio_ns.h"
#include "server/utils/message_buffer.h"
#include "server/utils/metrics.h"

namespace sdb::network {

struct HttpServerContext {
  HttpRouter& router;
  asio_ns::ssl::context* ssl = nullptr;
  // Same credential store as the pg endpoint (one user database for both
  // protocols); null => trust, matching the pg session.
  const CredentialProvider* credentials = nullptr;
  bool login = true;
  bool run_as = false;
  // Shared live-connection counter + the cap this listener enforces (0 =
  // unlimited). Over-cap connections get a 503 then close.
  std::atomic<uint32_t>* active = nullptr;
  uint32_t max_connections = 0;
  uint64_t max_body_bytes = H1Limits{}.max_body_bytes;
  // Same cancel registry as the pg endpoint: http sessions register the same
  // tokens, so SQL pg_cancel/terminate_backend and server shutdown reach them.
  CancelRegistry* cancel = nullptr;
  // Session Run() futures land here (slot taken by the acceptor at spawn) so
  // Server::stop() can wait for every session to complete.
  yaclib::WaitGroup<>* sessions = nullptr;
  // CORS allow-origin list (comma-separated, or "*"); empty disables CORS.
  std::string_view cors_origins;
  // The database sessions connect to; empty means the default database.
  std::string database;
  std::string schema;
  std::string anonymous_role;
  // HAProxy PROXY-protocol preface policy (off / optional / require).
  ProxyMode proxy = ProxyMode::Off;
  std::vector<pg::hba::Subnet> proxy_from;
  std::chrono::milliseconds auth_timeout{0};
};

// The v2 session model (the pg-wire shape): RecvLoop and SendWriter are
// io-pinned byte pumps; SessionMain -- parsing, routing, HANDLERS -- runs as
// a duckdb task (TaskRunner), so handlers drive queries inline and block
// on backpressure without ever occupying an io thread. _recv is the io->duck
// byte channel (watermark-published), _send runs write-behind (committed
// bytes auto-flush at kSendFlushSize; the callback arms the writer).
template<SocketKind Kind>
class HttpSession final
  : public Transport<Kind, HttpSession<Kind>>,
    public duckdb::enable_shared_from_this<HttpSession<Kind>>,
    public http::ResponseSink,
    public RequestContext {
 public:
  using Deps = HttpServerContext;
  static constexpr SocketKind kSocketKind = Kind;

  HttpSession(HttpServerContext& ctx, IoExecutor& exec)
    requires(Kind != SocketKind::Ssl)
    : Transport<Kind, HttpSession<Kind>>{exec},
      _io{exec.Context()},
      _deadline{exec.Context()},
      _router{ctx.router},
      _credentials{ctx.credentials},
      _login{ctx.login},
      _run_as_header{ctx.run_as},
      _active{ctx.active},
      _cancel{ctx.cancel},
      _sessions{ctx.sessions},
      _max_conn{ctx.max_connections},
      _cors_origins{ctx.cors_origins},
      _database{ctx.database},
      _schema{ctx.schema},
      _anonymous_role{ctx.anonymous_role},
      _proxy{ctx.proxy},
      _proxy_from{ctx.proxy_from},
      _auth_timeout{ctx.auth_timeout},
      _codec{H1Limits{.max_body_bytes = ctx.max_body_bytes}} {}

  HttpSession(HttpServerContext& ctx, IoExecutor& exec)
    requires(Kind == SocketKind::Ssl)
    : Transport<Kind, HttpSession<Kind>>{exec, *ctx.ssl},
      _io{exec.Context()},
      _deadline{exec.Context()},
      _router{ctx.router},
      _credentials{ctx.credentials},
      _login{ctx.login},
      _run_as_header{ctx.run_as},
      _active{ctx.active},
      _cancel{ctx.cancel},
      _sessions{ctx.sessions},
      _max_conn{ctx.max_connections},
      _cors_origins{ctx.cors_origins},
      _database{ctx.database},
      _schema{ctx.schema},
      _anonymous_role{ctx.anonymous_role},
      _proxy{ctx.proxy},
      _proxy_from{ctx.proxy_from},
      _auth_timeout{ctx.auth_timeout},
      _codec{H1Limits{.max_body_bytes = ctx.max_body_bytes}} {}

  // Run is the session's sole owner: it grabs the one shared_from_this, starts
  // the writer + cpu futures on a raw `this`, and joins both before it returns.
  void Start() {
    _cancel_token = std::make_shared<CancelToken>();
    _cancel_token->session = this->shared_from_this();
    if (_cancel) {
      _cancel_key = _cancel->Register(_cancel_token);
    }
    _sessions->Consume<false>(Run().ToFuture());
  }

  void OnStop() {
    if (_cancel_token) {
      _cancel_token->Cancel();
    }
  }

  // --- http::ResponseSink (handler-side backpressure) ----------------------
  yaclib::Task<> Drain() final { return AwaitSendBelowHighWater(); }
  bool Broken() const noexcept final { return SendBroken(); }

  // --- RequestContext -------------------------------------------------------
  duckdb::Connection& Connection() final {
    if (_conn && !_conn_checked) {
      absl::Cleanup release = [this] { ReleaseConnection(); };
      RequireLogin();
      if (!_run_as.empty()) {
        auto& context = *_conn->context;
        context.security.Refresh(context);
        context.RunFunctionInTransaction([&] { RunAs(); });
      }
      std::move(release).Cancel();
      _conn_checked = true;
    }
    if (!_conn) {
      if (!_login) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
          ERR_MSG("a request to an endpoint without logins runs no SQL"));
      }
      const auto dbname = DatabaseName();
      const std::string_view user = LoginUser();
      SDB_PARK_ONCE_ON_FAILURE("pause_http_connection");
      const auto login = RequireLogin();
      const auto& role = login.role;
      const auto database_id = login.database;

      _conn =
        MakeConnection(irs::DuckDBEngine::Instance().instance(),
                       {.user = user,
                        .system_user = _identity.system_user,
                        .claims = _identity.claims,
                        .role = role,
                        .database = dbname,
                        .database_id = database_id,
                        .send_gate = &this->_send_gate,
                        .backend_pid = static_cast<int32_t>(_cancel_key >> 32),
                        .cancel_registry = _cancel,
                        .client_backend = true});
      absl::Cleanup release = [this] { ReleaseConnection(); };
      _conn->context->SetSchedulerAccount(_task->Account());
      _connection_ctx = &ConnectionContext::Get(*_conn->context);
      _cancel_token->role.store(role, std::memory_order_relaxed);
      {
        absl::MutexLock lock{&_cancel_token->mu};
        _cancel_token->ctx = _conn->context.get();
      }
      _connection_ctx->ProgressSource()->network = this->Network(_host.name);
      _progress =
        sdb::pg::ProgressRegistration{_connection_ctx->ProgressSource()};
      sdb::pg::CheckConnectionLimits(login, dbname);
      _conn->context->RunFunctionInTransaction([&] {
        _connection_ctx->ApplyRoleSettings();
        if (!_run_as.empty()) {
          RunAs();
        }
      });
      _conn_run_as = _run_as;
      _conn_checked = true;
      std::move(release).Cancel();
    }
    return *_conn;
  }

  // Cooperative query drive -- the pg-wire DriveQuery pattern (see
  // PgWireSession::DriveQuery): run executor slices inline up to a budget,
  // then Yield the worker back to the scheduler; Park on NO_TASKS/BLOCKED
  // until the executor's on_reschedule wake re-runs us. A blocking
  // Connection().Query() would instead pin this scheduler worker for the
  // whole query and starve the pool under concurrent requests.
  yaclib::Task<duckdb::unique_ptr<duckdb::QueryResult>> RunQuery(
    std::string_view sql, bool /*writes*/) final {
    // Connection::Query() captures execution exceptions into the result's
    // ErrorData; the manual drive must do the same (table functions
    // THROW_SQL_ERROR), preserving the typed exception so the handlers'
    // sqlstate->ES-error mapping still works. Connection() itself can throw
    // (unknown / NOLOGIN role) -- keep it under the same guard so that surfaces
    // as an ErrorData result too, not an escaped exception.
    try {
      auto& conn = Connection();
      co_return co_await Drive(conn.Submit(sql, MaterializedQuery()));
    } catch (const std::exception& ex) {
      co_return duckdb::make_uniq<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
  }

  yaclib::Task<duckdb::unique_ptr<duckdb::QueryResult>> RunPrepared(
    duckdb::PreparedStatement& statement) final {
    try {
      duckdb::vector<duckdb::Value> params;
      co_return co_await Drive(statement.Submit(params, MaterializedQuery()));
    } catch (const std::exception& ex) {
      co_return duckdb::make_uniq<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
  }
  yaclib::Task<duckdb::unique_ptr<duckdb::QueryResult>> RunStatement(
    duckdb::unique_ptr<duckdb::SQLStatement> statement) final {
    try {
      auto& conn = Connection();
      co_return co_await Drive(
        conn.Submit(std::move(statement), MaterializedQuery()));
    } catch (const std::exception& ex) {
      co_return duckdb::make_uniq<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
  }
  PreparedCache& PreparedSlot(PreparedSlotId slot) final {
    const auto index = static_cast<size_t>(slot);
    SDB_ASSERT(index < _prepared.size());
    return _prepared[index];
  }

  yaclib::Task<std::string> Ldap(const pg::hba::LdapOptions& options,
                                 std::string_view user,
                                 std::string_view password) {
    return this->RunOnIo(
      pg::LdapLogin(_io, options, user, password, _auth_timeout));
  }

  yaclib::Task<bool> Radius(const pg::hba::RadiusOptions& options,
                            std::string_view user, std::string_view password) {
    return this->RunOnIo(pg::RadiusLogin(_io, options, user, password));
  }

  yaclib::Task<std::string> Ident() {
    return this->RunOnIo(this->QueryClientIdent(_auth_timeout));
  }

  template<typename Func>
  yaclib::Task<std::invoke_result_t<Func>> Offload(Func func) {
    return this->OffTask(std::move(func));
  }

  std::string_view Schema() const final {
    return _schema.empty() ? std::string_view{"public"} : _schema;
  }

 private:
  static duckdb::QueryParameters MaterializedQuery() {
    duckdb::QueryParameters parameters;
    parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
    parameters.caller_drives = true;
    return parameters;
  }

  yaclib::Task<duckdb::unique_ptr<duckdb::QueryResult>> Drive(
    duckdb::unique_ptr<duckdb::QueryResult> pending) {
    try {
      if (!pending->HasError()) {
        for (;;) {
          this->ReleaseWriters();
          const auto status =
            pending->ExecuteTask([this] { _task->RequestRun(); });
          if (duckdb::IsObservable(status)) {
            break;
          }
          if (status == duckdb::QueryResultState::NOT_READY) {
            if (duckdb::TaskScheduler::ShouldYield()) {
              co_await _task->Yield();
            }
          } else {
            co_await _task->Park();
          }
        }
      }
      auto result = pending->TakeCollectorResult();
      if (!result) {
        pending->Complete();
        result = std::move(pending);
      }
      co_return result;
    } catch (const std::exception& ex) {
      co_return duckdb::make_uniq<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
  }

  using Transport<Kind, HttpSession<Kind>>::_socket;
  using Transport<Kind, HttpSession<Kind>>::_ioexec;
  using Transport<Kind, HttpSession<Kind>>::_recv;
  using Transport<Kind, HttpSession<Kind>>::_send;
  using Transport<Kind, HttpSession<Kind>>::_write_gate;
  using Transport<Kind, HttpSession<Kind>>::_write_view;
  using Transport<Kind, HttpSession<Kind>>::_write_armed;
  using Transport<Kind, HttpSession<Kind>>::_send_written;
  using Transport<Kind, HttpSession<Kind>>::_send_waiter;
  using Transport<Kind, HttpSession<Kind>>::_stopping;
  using Transport<Kind, HttpSession<Kind>>::_producer_gate;
  using Transport<Kind, HttpSession<Kind>>::_task;
  using Transport<Kind, HttpSession<Kind>>::_handed_off;
  using Transport<Kind, HttpSession<Kind>>::KickSend;
  using Transport<Kind, HttpSession<Kind>>::HasUnsentBytes;
  using Transport<Kind, HttpSession<Kind>>::SendBroken;
  using Transport<Kind, HttpSession<Kind>>::OnSendViewReady;
  using Transport<Kind, HttpSession<Kind>>::ArmSendWaiter;
  using Transport<Kind, HttpSession<Kind>>::DisarmSendWaiter;
  using Transport<Kind, HttpSession<Kind>>::AwaitSendBelowHighWater;
  using Transport<Kind, HttpSession<Kind>>::DrainSendOnTask;
  using Transport<Kind, HttpSession<Kind>>::AwaitMoreBytes;
  using Transport<Kind, HttpSession<Kind>>::SendWriter;

  // The session owner. Starts the writer, negotiates the connection, hands off
  // to the cpu task, pumps recv, then stops everything and joins the cpu +
  // writer futures before its frame (and the session) is destroyed.
  yaclib::Task<> Run();
  // Proxy preface + TLS handshake, lifted out of Run for a single bool exit.
  yaclib::Task<bool> Negotiate();
  // duck-side: the request loop. Parse -> body -> auth -> route -> handler.
  yaclib::Future<> SessionMain();

  enum class ReadPhase : uint8_t {
    Idle,
    Request,
    Handling,
  };

  void WaitReadDeadline();
  void OnReadDeadline();

  void ReleaseConnection() {
    {
      absl::MutexLock lock{&_cancel_token->mu};
      _cancel_token->ctx = nullptr;
    }
    _prepared = {};
    _progress = {};
    _connection_ctx = nullptr;
    _conn.reset();
  }

  std::string_view LoginUser() const {
    return _identity.user.empty() ? irs::StaticStrings::kDefaultUser
                                  : std::string_view{_identity.user};
  }

  sdb::pg::LoginCheck RequireLogin() {
    auto login = sdb::pg::RequireLoginRole(LoginUser(), DatabaseName());
    if (!login.role) {
      THROW_SQL_ERROR_FROM_DATA(std::move(login.error));
    }
    if (_identity.role && login.role != _identity.role) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
        ERR_MSG("role with OID ", _identity.role, " does not exist"));
    }
    return login;
  }

  void RunAs() {
    try {
      _connection_ctx->SetSettingChecked("role", _run_as);
    } catch (const std::exception& e) {
      if (irs::pg::ToSqlError(e).errcode != ERRCODE_UNDEFINED_OBJECT) {
        throw;
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
        ERR_MSG("permission denied to set role \"", _run_as, "\""));
    }
  }

  const http::Negotiation& NegotiateCoding(std::string_view accept_encoding) {
    if (!_negotiated || accept_encoding != _accept_encoding) {
      _negotiation = http::NegotiateContentCoding(accept_encoding);
      _accept_encoding.assign(accept_encoding);
      _negotiated = true;
    }
    return _negotiation;
  }

  std::string_view CorsHeaders(std::string_view origin) {
    if (origin == _cors_origin) {
      return _cors_headers;
    }
    _cors_origin.assign(origin);
    _cors_headers.clear();
    if (_cors_origins == "*") {
      _cors_headers = "Access-Control-Allow-Origin: *\r\n";
      return _cors_headers;
    }
    for (const std::string_view allowed :
         absl::StrSplit(_cors_origins, ',', absl::SkipEmpty())) {
      if (absl::StripAsciiWhitespace(allowed) == origin) {
        absl::StrAppend(&_cors_headers, "Access-Control-Allow-Origin: ", origin,
                        "\r\nAccess-Control-Allow-Credentials: "
                        "true\r\nVary: Origin\r\n");
        break;
      }
    }
    return _cors_headers;
  }

  std::string_view DatabaseName() const {
    return _database.empty() ? irs::StaticStrings::kDefaultDatabase : _database;
  }

  void BindUser(SessionScope scope, const HttpRequest& request) {
    if (_run_as_header) {
      if (const auto run_as = request.Header(HttpHeader::RunAsUser);
          run_as != _run_as) {
        _run_as.assign(run_as);
      }
    }
    if (_conn && (scope == SessionScope::Request || _conn_run_as != _run_as)) {
      ReleaseConnection();
    }
  }

  bool KnownLogin(const Sha256Digest& digest) const {
    return _identity.role && ConstantTimeEqual(digest, _authorization_digest) &&
           _login_cluster_version ==
             catalog::Transactions::Get().ClusterVersion() &&
           _login_auth_version == pg::AuthConfigVersion() &&
           (_login_valid_until == std::numeric_limits<int64_t>::max() ||
            duckdb::Timestamp::GetCurrentTimestamp().value <
              _login_valid_until);
  }

  // Incremental llhttp feed over the recv channel. Returns the head event or
  // nullopt when the connection died mid-parse.
  yaclib::Task<std::optional<H1Event>> ReadHead();
  // Assembles the request body (chunked into _dechunk, otherwise a pinned
  // view over _recv). Returns false when the connection died / parse failed.
  yaclib::Task<bool> ReadBody(HttpRequest& request, size_t& pinned);

  struct BodyDecoding {
    http::HttpStatus status = http::HttpStatus::None;
    std::string_view error;
  };
  BodyDecoding DecodeRequestBody(HttpRequest& request);

  asio_ns::io_context& _io;
  asio_ns::steady_timer _deadline;
  HttpRouter& _router;
  RouteScratch _route;
  const CredentialProvider* _credentials = nullptr;
  bool _login = true;
  bool _run_as_header = false;
  std::atomic<uint32_t>* _active = nullptr;
  CancelRegistry* _cancel = nullptr;
  std::shared_ptr<CancelToken> _cancel_token;
  uint64_t _cancel_key = 0;
  yaclib::WaitGroup<>* _sessions = nullptr;
  uint32_t _max_conn = 0;
  std::string_view _cors_origins;
  std::string _cors_origin;
  std::string _cors_headers;
  std::string _accept_encoding;
  http::Negotiation _negotiation;
  bool _negotiated = false;
  std::string_view _database;
  std::string_view _schema;
  std::string_view _anonymous_role;
  ProxyMode _proxy = ProxyMode::Off;
  std::span<const pg::hba::Subnet> _proxy_from;
  std::chrono::milliseconds _auth_timeout;
  H1Codec _codec;

  message::Buffer _dechunk{kReadBlock, kWireChunkMax};
  message::Buffer _decoded{kReadBlock, kWireChunkMax};

  std::atomic<ReadPhase> _read_phase{ReadPhase::Idle};
  std::chrono::steady_clock::time_point _last_read;
  std::chrono::steady_clock::time_point _busy_at;
  size_t _written_seen = 0;
  pg::LoginPeer _peer;
  pg::hba::HostLookup _host;
  // Lazily created on first handler use; lives (and dies) on the session
  // task like the pg session's connection.
  duckdb::unique_ptr<duckdb::Connection> _conn;
  ConnectionContext* _connection_ctx = nullptr;
  sdb::pg::ProgressRegistration _progress;
  // Statements prepared on _conn; declared after it so they are destroyed
  // first.
  std::array<PreparedCache, kPreparedSlots> _prepared;
  http::AuthContext _identity;
  std::string _run_as;
  std::string _conn_run_as;
  bool _conn_checked = false;
  Sha256Digest _authorization_digest{};
  uint64_t _login_cluster_version = 0;
  uint64_t _login_auth_version = 0;
  int64_t _login_valid_until = 0;
};

template<SocketKind Kind>
yaclib::Task<bool> HttpSession<Kind>::Negotiate() {
  if (!co_await this->ReadProxyPreface(_proxy, _proxy_from)) {
    co_return false;
  }
  if constexpr (Kind == SocketKind::Ssl) {
    std::string received;
    if (_recv.Readable()) {
      received = _recv.Front();
      _recv.Consume(received.size());
    }
    // Header timeout for the handshake; cancelled on exit, the handler holds a
    // self so a fire racing teardown is harmless.
    absl::Cleanup deadline_guard = [this] { _deadline.cancel(); };
    _deadline.expires_after(gHttpHeaderTimeout);
    _deadline.async_wait(
      [self = this->shared_from_this()](const asio_ns::error_code& ec) {
        if (!ec) {
          self->_socket.Close();
        }
      });
    if (co_await _socket.Handshake(asio_ns::ssl::stream_base::server, received)
          .NoThrow()) {
      co_return false;
    }
  }
  co_return true;
}

template<SocketKind Kind>
yaclib::Task<> HttpSession<Kind>::Run() {
  auto self = this->shared_from_this();
  if (_active) {
    _active->fetch_add(1, std::memory_order_relaxed);
  }
  metrics::Add(metrics::Gauge::HttpConnections);
  absl::Cleanup conn_guard = [this] {
    if (_active) {
      _active->fetch_sub(1, std::memory_order_relaxed);
    }
    metrics::Sub(metrics::Gauge::HttpConnections);
  };
  // Detach-then-Unregister on every exit path, while _conn is still alive, so
  // a racing Cancel/Terminate can never touch a torn-down context or session.
  absl::Cleanup cancel_guard = [this] {
    _cancel_token->Detach();
    if (_cancel && _cancel_key) {
      _cancel->Unregister(_cancel_key);
    }
  };
  // The writer drains committed bytes on a raw `this`, concurrently with the
  // recv loop below; joined before this frame ends.
  auto writer = this->SendWriter();
  yaclib::Future<> cpu;
  if (co_await Negotiate()) {
    _peer = this->Peer();
    this->CaptureNetwork();
    cpu = SessionMain();
    _handed_off = true;
    _task->Start();

    for (;;) {
      _last_read = std::chrono::steady_clock::now();
      _deadline.expires_at(
        _last_read +
        (_read_phase.load(std::memory_order_acquire) == ReadPhase::Request
           ? gHttpBodyTimeout
           : gHttpKeepAliveTimeout));
      WaitReadDeadline();
      auto [ec, n] =
        co_await _socket.ReadSome(_recv.Reserve(kReadBlock)).NoThrow();
      _deadline.cancel();
      if (ec || n == 0) {
        break;
      }
      _recv.CommitWrite(n);
      _task->RequestRun();
    }
  }
  this->Stop();
  if (cpu.Valid()) {
    co_await std::move(cpu);
  }
  co_await std::move(writer);
  co_return {};
}

template<SocketKind Kind>
void HttpSession<Kind>::WaitReadDeadline() {
  _deadline.async_wait(
    [self = this->shared_from_this()](const asio_ns::error_code& ec) {
      if (!ec) {
        self->OnReadDeadline();
      }
    });
}

template<SocketKind Kind>
void HttpSession<Kind>::OnReadDeadline() {
  const auto now = std::chrono::steady_clock::now();
  if (_deadline.expiry() > now) {
    return;
  }
  const auto phase = _read_phase.load(std::memory_order_acquire);
  const auto written = _send_written.load(std::memory_order_acquire);
  const bool sent = std::exchange(_written_seen, written) != written;
  if (sent || phase == ReadPhase::Handling || HasUnsentBytes()) {
    _busy_at = now;
  }
  const auto at = phase == ReadPhase::Request
                    ? _last_read + gHttpBodyTimeout
                    : std::max(_last_read, _busy_at) + gHttpKeepAliveTimeout;
  if (at <= now || SendBroken()) {
    _socket.Close();
    return;
  }
  _deadline.expires_at(at);
  WaitReadDeadline();
}

template<SocketKind Kind>
yaclib::Task<std::optional<H1Event>> HttpSession<Kind>::ReadHead() {
  for (;;) {
    // One view decides whether to parse and is the AwaitMoreBytes threshold:
    // taking the threshold later would race RecvLoop, so bytes committed in
    // between would never wake the park and the buffered request would never
    // be reparsed.
    auto unparsed = _recv.ReadableView();
    const auto seen = unparsed.end().Position();
    unparsed.RemovePrefix(_codec.HeadSize());
    if (!unparsed.Empty()) {
      _read_phase.store(ReadPhase::Request, std::memory_order_release);
      const auto fed = _codec.ParseHead(message::AsChars(*unparsed.begin()));
      if (fed.event != H1Event::NeedMore) {
        co_return fed.event;
      }
      if (fed.consumed != 0) {
        continue;
      }
    }
    if (!co_await AwaitMoreBytes(seen)) {
      co_return std::nullopt;
    }
  }
}

template<SocketKind Kind>
yaclib::Task<bool> HttpSession<Kind>::ReadBody(HttpRequest& request,
                                               size_t& pinned) {
  if (_codec.IsChunked()) {
    _recv.Consume(_codec.HeadSize());
    _dechunk.Clear();
    message::Writer writer{_dechunk};
    for (;;) {
      // The park threshold is taken before the decode (see ReadHead), or a
      // body chunk that arrives between the decode and the park is skipped.
      const auto seen = _recv.ReadableEnd();
      if (_recv.Readable()) {
        const auto body = _codec.DecodeBody(_recv.Front(), writer);
        _recv.Consume(body.consumed);
        if (body.error) {
          co_return false;
        }
        if (body.done) {
          break;
        }
        if (body.consumed != 0) {
          continue;
        }
      }
      if (!co_await AwaitMoreBytes(seen)) {
        co_return false;
      }
    }
    writer.Commit(false);
    request.body = _dechunk.Written();
    co_return true;
  }
  const size_t head = _codec.HeadSize();
  const auto length = static_cast<size_t>(_codec.ContentLength());
  pinned = head + length;
  message::ReadCursor cursor;
  for (;;) {
    const auto seen = _recv.ReadableEnd();
    request.body = _recv.ReadableView(pinned, cursor);
    if (!request.body.Empty()) {
      break;
    }
    if (!co_await AwaitMoreBytes(seen)) {
      co_return false;
    }
  }
  request.body.RemovePrefix(head);
  co_return true;
}

template<SocketKind Kind>
auto HttpSession<Kind>::DecodeRequestBody(HttpRequest& request)
  -> BodyDecoding {
  const auto field = request.Header(HttpHeader::ContentEncoding);
  if (field.empty()) {
    return {};
  }
  const auto codings = http::ParseContentEncoding(field);
  if (!codings) {
    return {http::HttpStatus::UnsupportedMediaType,
            "unsupported_content_encoding"};
  }
  if (codings->empty() || request.body.Empty()) {
    return {};
  }
  try {
    _decoded.Clear();
    message::Writer out{_decoded};
    http::DecodeContent(
      request.body, *codings, [&](std::string_view part) { out.Write(part); },
      _codec.MaxBodyBytes());
    out.Commit(false);
    request.body = _decoded.Written();
    return {};
  } catch (const irs::SqlException& error) {
    switch (error.error().errcode) {
      case ERRCODE_PROGRAM_LIMIT_EXCEEDED:
        return {http::HttpStatus::ContentTooLarge, "decoded_body_too_large"};
      case ERRCODE_DATA_EXCEPTION:
        return {http::HttpStatus::BadRequest, "bad_content_encoding"};
      default:
        return {http::HttpStatus::InternalError, "internal"};
    }
  }
}

template<SocketKind Kind>
yaclib::Future<> HttpSession<Kind>::SessionMain() {
  co_await _task->Park();
  absl::Cleanup finish_guard = [this] { _task->Finish(); };
  try {
    for (;;) {
      const auto event = co_await ReadHead();
      if (!event) {
        break;
      }
      HttpRequest request;
      if (*event == H1Event::Head) {
        request = _codec.TakeHead(_recv.ReadableView(_codec.HeadSize()));
      }
      if (_codec.Failed()) {
        http::HttpResponseWriter error_writer{_send, *this,
                                              /*keep_alive=*/false,
                                              /*head_only=*/false};
        error_writer.Error(_codec.ErrorStatus(), "bad_request");
        co_await DrainSendOnTask();
        break;
      }
      if (_codec.ExpectsContinue()) {
        message::Writer writer{_send};
        writer.Write("HTTP/1.1 100 Continue\r\n\r\n");
        writer.Commit(true);
      }

      size_t pinned = 0;
      if (!co_await ReadBody(request, pinned)) {
        if (!SendBroken()) {
          http::HttpResponseWriter error_writer{_send, *this, false, false};
          error_writer.Error(_codec.ErrorStatus(), "bad_request");
          co_await DrainSendOnTask();
        }
        break;
      }
      _read_phase.store(ReadPhase::Handling, std::memory_order_release);

      const bool keep_alive = request.keep_alive;
      const bool head_only = request.method == HttpMethod::Head;
      http::HttpResponseWriter writer{_send, *this, keep_alive, head_only};
      bool close = false;
      do {
        const auto& negotiated =
          NegotiateCoding(request.Header(HttpHeader::AcceptEncoding));
        if (negotiated.acceptance == http::Acceptance::Malformed) {
          writer.Error(http::HttpStatus::BadRequest, "bad_accept_encoding");
          co_await DrainSendOnTask();
          break;
        }
        if (negotiated.acceptance == http::Acceptance::UnsupportedLevel) {
          writer.Error(http::HttpStatus::BadRequest,
                       "unsupported_compression_level");
          co_await DrainSendOnTask();
          break;
        }
        if (negotiated.acceptance == http::Acceptance::NotAcceptable) {
          writer.Error(http::HttpStatus::NotAcceptable,
                       "no_acceptable_content_coding");
          co_await DrainSendOnTask();
          break;
        }
        writer.SetContentCoding(negotiated.coding, negotiated.level);
        if (_max_conn != 0 && _active &&
            _active->load(std::memory_order_relaxed) > _max_conn) {
          writer.Fixed(http::HttpStatus::ServiceUnavailable,
                       http::kJsonContentType,
                       R"({"error":"too_many_connections"})", "");
          co_await DrainSendOnTask();
          close = true;
          break;
        }

        if (const std::string_view origin = request.Header(HttpHeader::Origin);
            !origin.empty() && !_cors_origins.empty()) {
          if (const auto cors_headers = CorsHeaders(origin);
              !cors_headers.empty()) {
            if (request.method == HttpMethod::Options) {
              writer.Fixed(
                http::HttpStatus::NoContent, "text/plain", "",
                absl::StrCat(
                  cors_headers,
                  "Access-Control-Allow-Methods: GET, POST, PUT, DELETE, HEAD, "
                  "OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type, "
                  "Authorization\r\nAccess-Control-Max-Age: 86400\r\n"));
              co_await DrainSendOnTask();
              break;
            }
            writer.SetExtraHeaders(cors_headers);
          }
        }

        auto refused = http::HttpStatus::None;
        if (_login) {
          const auto authorization = request.Header(HttpHeader::Authorization);
          const auto digest = Sha256(authorization);
          if (!KnownLogin(digest)) {
            const auto cluster_version =
              catalog::Transactions::Get().ClusterVersion();
            const auto auth_version = pg::AuthConfigVersion();
            auto login = co_await http::Authenticate(
              _credentials, authorization, _anonymous_role, _peer,
              DatabaseName(), _host, *this);
            refused = login.status;
            if (refused == http::HttpStatus::None) {
              if (_conn && login.context == _identity) {
                _conn_checked = false;
              } else if (_conn) {
                ReleaseConnection();
              }
              _authorization_digest = digest;
              _identity = std::move(login.context);
              _login_cluster_version = cluster_version;
              _login_auth_version = auth_version;
              _login_valid_until = login.valid_until;
            }
          }
        }
        if (refused != http::HttpStatus::None) {
          std::shared_ptr<const pg::hba::Ruleset> ruleset;
          const pg::hba::Rule* token_rule = nullptr;
          if (pg::hba::HasTokenRules()) {
            ruleset = pg::hba::GetHbaRuleset();
            const auto find = [&] {
              return pg::TokenRule(*ruleset, _peer, DatabaseName(), _host);
            };
            token_rule = ruleset->resolves_host && !_peer.is_local
                           ? co_await this->Offload(find)
                           : find();
          }
          if (token_rule) {
            const auto refusal =
              http::Refuse(*token_rule, request, Kind == SocketKind::Ssl);
            writer.Fixed(refusal.status, http::kJsonContentType, refusal.body,
                         refusal.headers);
          } else {
            writer.Fixed(refused, http::kJsonContentType,
                         http::kUnauthorizedBody, http::kBasicChallenge);
          }
        } else if (const auto decoding = DecodeRequestBody(request);
                   decoding.status != http::HttpStatus::None) {
          writer.Error(decoding.status, decoding.error);
        } else if (const auto route = _router.Match(request, _route);
                   route.handler) {
          BindUser(route.session, request);
          try {
            co_await route.handler->Handle(*this, request, writer);
          } catch (const std::exception& e) {
            SDB_ERROR(HTTP, "request handler failed: ",
                      duckdb::ErrorData{e}.RawMessage());
            if (!writer.HeadWritten()) {
              writer.Error(http::HttpStatus::InternalError, "internal");
            }
          }
          if (_connection_ctx) {
            _connection_ctx->ConsumeNotices(
              [](const irs::pg::SqlErrorData&) {});
            _connection_ctx->ReportIdle();
          }
          if (writer.HeadWritten() && !writer.Finished()) {
            // The head promised a body that never fully materialized; a clean
            // HTTP error is no longer possible -- drop the connection so the
            // client sees truncation, not a corrupt next response.
            this->Stop();
            break;
          }
          if (!writer.HeadWritten()) {
            writer.Error(http::HttpStatus::InternalError, "internal");
          }
          if (_connection_ctx && route.session == SessionScope::Request) {
            ReleaseConnection();
          }
        } else {
          writer.Error(http::HttpStatus::NotFound, "not_found");
        }
      } while (false);
      if (close) {
        break;
      }
      KickSend();

      if (pinned != 0) {
        _recv.Consume(pinned);
      }
      if (!keep_alive || SendBroken()) {
        break;
      }
      _codec.Reset();
      _read_phase.store(ReadPhase::Idle, std::memory_order_release);
    }
  } catch (const std::exception& e) {
    SDB_ERROR(HTTP, "http session terminated by exception: ",
              duckdb::ErrorData{e}.RawMessage());
  }
  co_await DrainSendOnTask();
  this->Stop();
  co_return {};
}

}  // namespace sdb::network
