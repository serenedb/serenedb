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

#include "network/cancel_registry.h"
#include "network/connection.h"
#include "network/cpu_resumer.h"
#include "network/http/auth.h"
#include "network/http/common.h"
#include "network/http/h1_codec.h"
#include "network/http/handler.h"
#include "network/http/response_writer.h"
#include "network/http/router.h"
#include "network/pg/hba.h"
#include "network/stream_transport.h"
#include "pg/connection_context.h"
#include "server/utils/message_buffer.h"
#include "server/utils/metrics.h"

namespace sdb::network {

struct HttpServerContext {
  HttpRouter& router;
  asio_ns::ssl::context* ssl = nullptr;
  // Same credential store as the pg endpoint (one user database for both
  // protocols); null => trust, matching the pg session.
  const CredentialProvider* credentials = nullptr;
  const http::ApiKeyValidator* api_keys = nullptr;
  const http::BearerValidator* bearer = nullptr;
  bool login = true;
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
  // HAProxy PROXY-protocol preface policy (off / optional / require); never
  // set on an https listener (the header precedes the TLS handshake).
  ProxyMode proxy = ProxyMode::Off;
  std::vector<pg::hba::Subnet> proxy_from;
};

class HttpSession final : public StreamTransport<HttpSession>,
                          public duckdb::enable_shared_from_this<HttpSession>,
                          public http::ResponseSink,
                          public RequestContext {
 public:
  using Deps = HttpServerContext;

  HttpSession(HttpServerContext& ctx, irs::network::IoExecutor& exec)
    : StreamTransport<HttpSession>{exec},
      _tls_context{ctx.ssl != nullptr ? ctx.ssl->native_handle() : nullptr},
      _router{ctx.router},
      _auth{ctx.credentials, ctx.api_keys, ctx.bearer},
      _login{ctx.login},
      _active{ctx.active},
      _cancel{ctx.cancel},
      _sessions{ctx.sessions},
      _max_conn{ctx.max_connections},
      _cors_origins{ctx.cors_origins},
      _database{ctx.database},
      _schema{ctx.schema},
      _proxy{ctx.proxy},
      _proxy_from{ctx.proxy_from},
      _codec{H1Limits{.max_body_bytes = ctx.max_body_bytes}} {}

  // Run is the session's sole owner: it grabs the one shared_from_this, starts
  // the writer + cpu futures on a raw `this`, and joins both before it returns.
  void Start() {
    _cancel_token = std::make_shared<CancelToken>();
    _cancel_token->session = this->shared_from_this();
    if (_cancel) {
      _cancel_key = _cancel->Register(_cancel_token);
    }
    _sessions->Consume<false>(Run());
    _task->Start();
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
    if (!_conn) {
      if (!_login) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
          ERR_MSG("a request to an endpoint without logins runs no SQL"));
      }
      const std::string_view dbname =
        _database.empty() ? irs::StaticStrings::kDefaultDatabase : _database;
      const std::string_view user =
        _user.empty() ? irs::StaticStrings::kDefaultUser : _user;
      auto login = sdb::pg::RequireLoginRole(user, dbname);
      if (!login.role) {
        THROW_SQL_ERROR_FROM_DATA(std::move(login.error));
      }
      const auto& role = login.role;
      const auto database_id = login.database;

      _conn =
        MakeConnection(irs::Runtime::Get().Db(),
                       {.user = user,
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
      _conn->context->RunFunctionInTransaction(
        [&] { _connection_ctx->ApplyRoleSettings(); });
      _conn_user = _user;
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
      KickSend();
      auto& conn = Connection();
      co_return co_await Drive(conn.Submit(sql, MaterializedQuery()));
    } catch (const std::exception& ex) {
      co_return duckdb::make_uniq<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
  }

  yaclib::Task<duckdb::unique_ptr<duckdb::QueryResult>> RunPrepared(
    duckdb::PreparedStatement& statement) final {
    try {
      KickSend();
      duckdb::vector<duckdb::Value> params;
      co_return co_await Drive(statement.Submit(params, MaterializedQuery()));
    } catch (const std::exception& ex) {
      co_return duckdb::make_uniq<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
  }
  yaclib::Task<duckdb::unique_ptr<duckdb::QueryResult>> RunStatement(
    duckdb::unique_ptr<duckdb::SQLStatement> statement) final {
    try {
      KickSend();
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

  std::string_view User() const final { return _user; }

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
      co_return duckdb::make_uniq<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
  }

  yaclib::Future<> Run();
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

  void BindUser(std::string user, SessionScope scope) {
    if (_conn && (scope == SessionScope::Request || _conn_user != user)) {
      ReleaseConnection();
    }
    _user = std::move(user);
  }

  // Incremental llhttp feed over the recv channel. Returns the head event or
  // nullopt when the connection died mid-parse.
  yaclib::Task<std::optional<H1Event>> ReadHead();
  // Assembles the request body (chunked into _dechunk, otherwise a pinned
  // view over _recv). Returns false when the connection died / parse failed.
  yaclib::Task<bool> ReadBody(HttpRequest& request, size_t& pinned_body);

  struct BodyDecoding {
    http::HttpStatus status = http::HttpStatus::None;
    std::string_view error;
  };
  BodyDecoding DecodeRequestBody(HttpRequest& request);

  SSL_CTX* _tls_context = nullptr;
  HttpRouter& _router;
  http::HttpAuthenticator _auth;
  bool _login = true;
  std::atomic<uint32_t>* _active = nullptr;
  CancelRegistry* _cancel = nullptr;
  std::shared_ptr<CancelToken> _cancel_token;
  uint64_t _cancel_key = 0;
  yaclib::WaitGroup<>* _sessions = nullptr;
  uint32_t _max_conn = 0;
  std::string_view _cors_origins;
  std::string_view _database;
  std::string_view _schema;
  ProxyMode _proxy = ProxyMode::Off;
  std::span<const pg::hba::Subnet> _proxy_from;
  H1Codec _codec;

  message::Buffer _dechunk{kReadBlock, kWireChunkMax};
  message::Buffer _decoded{kReadBlock, kWireChunkMax};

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
  std::string _user;
  std::string _conn_user;
};

}  // namespace sdb::network
