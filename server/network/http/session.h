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
#include <iresearch/network/asio_ns.hpp>
#include <iresearch/network/io_executor.hpp>
#include <iresearch/runtime/runtime.hpp>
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
#include "network/cpu_resumer.h"
#include "network/credentials.h"
#include "network/http/auth.h"
#include "network/http/common.h"
#include "network/http/h1_codec.h"
#include "network/http/handler.h"
#include "network/http/response_writer.h"
#include "network/http/router.h"
#include "network/pg/hba.h"
#include "network/pg/ldap_client.h"
#include "network/pg/radius_client.h"
#include "network/stream_transport.h"
#include "network/tls_context.h"
#include "pg/connection_context.h"
#include "server/utils/message_buffer.h"
#include "server/utils/metrics.h"

namespace sdb::network {

struct HttpServerContext {
  HttpRouter& router;
  const ListenerTls* tls = nullptr;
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

class HttpSession final : public StreamTransport<HttpSession>,
                          public std::enable_shared_from_this<HttpSession>,
                          public http::ResponseSink,
                          public RequestContext {
 public:
  using Deps = HttpServerContext;

  HttpSession(HttpServerContext& ctx, irs::network::IoExecutor& exec)
    : StreamTransport<HttpSession>{exec},
      _tls{ctx.tls},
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

  // Run is the session's sole owner: Start hands it the acceptor's reference,
  // and it joins the writer + cpu futures it starts on a raw `this`.
  static void Start(std::shared_ptr<HttpSession> session) {
    auto& self = *session;
    self._cancel_token = std::make_shared<CancelToken>();
    self._cancel_token->session = session;
    if (self._cancel) {
      self._cancel_key = self._cancel->Register(self._cancel_token);
    }
    self._sessions->Consume<false>(self.Run(std::move(session)));
    self._task->Start();
  }

  void OnStop() {
    if (_cancel_token) {
      _cancel_token->Cancel();
    }
  }

  void OnDeadline();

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
        MakeConnection(irs::Runtime::Get().Db(),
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
  yaclib::Task<std::unique_ptr<duckdb::QueryResult>> RunQuery(
    std::string_view sql, bool /*writes*/) final {
    // Connection::Query() captures execution exceptions into the result's
    // ErrorData; the manual drive must do the same (table functions
    // THROW_SQL_ERROR), preserving the typed exception so the handlers'
    // sqlstate->ES-error mapping still works. Connection() itself can throw
    // (unknown / NOLOGIN role) -- keep it under the same guard so that surfaces
    // as an ErrorData result too, not an escaped exception.
    try {
      KickSend();
      auto& conn = Connection();
      co_return co_await Drive(conn.Submit(sql, MaterializedQuery()));
    } catch (const std::exception& ex) {
      co_return std::make_unique<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
  }

  yaclib::Task<std::unique_ptr<duckdb::QueryResult>> RunPrepared(
    duckdb::PreparedStatement& statement) final {
    try {
      KickSend();
      std::vector<duckdb::Value> params;
      co_return co_await Drive(statement.Submit(params, MaterializedQuery()));
    } catch (const std::exception& ex) {
      co_return std::make_unique<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
  }
  yaclib::Task<std::unique_ptr<duckdb::QueryResult>> RunStatement(
    std::unique_ptr<duckdb::SQLStatement> statement) final {
    try {
      KickSend();
      auto& conn = Connection();
      co_return co_await Drive(
        conn.Submit(std::move(statement), MaterializedQuery()));
    } catch (const std::exception& ex) {
      co_return std::make_unique<duckdb::QueryResult>(duckdb::ErrorData{ex});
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
    co_return pg::LdapLogin(this->_stream.Executor(), options, user, password,
                            _auth_timeout);
  }

  yaclib::Task<bool> Radius(const pg::hba::RadiusOptions& options,
                            std::string_view user, std::string_view password) {
    co_return pg::RadiusLogin(this->_stream.Executor(), options, user,
                              password);
  }

  yaclib::Task<std::string> Ident() {
    return this->QueryClientIdent(_auth_timeout);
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

  yaclib::Task<std::unique_ptr<duckdb::QueryResult>> Drive(
    std::unique_ptr<duckdb::QueryResult> pending) {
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
              co_await this->Yield();
            }
          } else {
            co_await this->Park();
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
      co_return std::make_unique<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
  }

  yaclib::Future<> Run(std::shared_ptr<HttpSession> session);
  yaclib::Task<bool> Negotiate();
  yaclib::Task<> Serve();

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
    return _identity.role &&
           irs::pg::ConstantTimeEqual(digest, _authorization_digest) &&
           _login_auth_epoch == catalog::Transactions::Get().AuthEpoch() &&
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

  const ListenerTls* _tls = nullptr;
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

  pg::LoginPeer _peer;
  pg::hba::HostLookup _host;
  // Lazily created on first handler use; lives (and dies) on the session
  // task like the pg session's connection.
  std::unique_ptr<duckdb::Connection> _conn;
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
  uint64_t _login_auth_epoch = 0;
  int64_t _login_valid_until = 0;
};

}  // namespace sdb::network
