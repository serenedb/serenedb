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

#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iresearch/catalog/catalog_search_path.hpp>
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/prepared_statement.hpp>
#include <iresearch/main/prepared_statement_data.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/main/valid_checker.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/parsed_data/copy_info.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/statement/copy_statement.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/transaction/meta_transaction.hpp>
#include <iresearch/transaction/transaction_context.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <memory>
#include <optional>
#include <source_location>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yaclib/algo/wait_group.hpp>
#include <yaclib/async/future.hpp>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/coro.hpp>
#include <yaclib/coro/future.hpp>
#include <yaclib/coro/on.hpp>
#include <yaclib/coro/task.hpp>
#include <yaclib/util/helper.hpp>

#include "catalog/catalog.h"
#include "connector/duckdb_copy_filesystem.h"
#include "connector/duckdb_pg_text_copy.h"
#include "network/cancel_registry.h"
#include "network/connection.h"
#include "network/cpu_resumer.h"
#include "network/credentials.h"
#include "network/gate.h"
#include "network/io_executor.h"
#include "network/pg/frame_reader.h"
#include "network/pg/hba.h"
#include "network/pg/pg_frame_codec.h"
#include "network/pg/protocol_state.h"
#include "network/pg/startup_request.h"
#include "network/pg/wire_collector.h"
#include "network/pg/wire_frames.h"
#include "network/socket.h"
#include "pg/command_tag.h"
#include "pg/connection_context.h"
#include "pg/copy_in_batches.h"
#include "pg/deserialize.h"
#include "pg/protocol.h"
#include "pg/serialize.h"
#include "pg/types/mapping.h"
#include "server/utils/asio_ns.h"
#include "server/utils/message_buffer.h"

namespace sdb::network::pg {

// `ssl` is non-null when TLS is configured; then the pg endpoint runs as
// SocketKind::MaybeTls and answers SSLRequest with 'S' + an in-band upgrade.
struct PgServerContext {
  asio_ns::ssl::context* ssl = nullptr;
  const CredentialProvider* credentials = nullptr;
  bool allow_cleartext_without_tls = false;
  // sslmode=require/verify-ca/verify-full: reject a plaintext startup.
  bool require_tls = false;
  CancelRegistry* cancel = nullptr;
  uint32_t max_message_bytes = kDefaultMaxMessageBytes;
  // Shared live-connection counter + the cap this listener enforces (0 =
  // unlimited). Over-cap connections get 53300 then close.
  std::atomic<uint32_t>* active = nullptr;
  uint32_t max_connections = 0;
  // Session Run() futures land here (slot taken by the acceptor at spawn) so
  // Server::stop() can wait for every session to complete.
  yaclib::WaitGroup<>* sessions = nullptr;
  // Deadline for TLS handshake + startup + auth (0 = off); slowloris guard.
  std::chrono::milliseconds auth_timeout{0};
  // HAProxy PROXY-protocol preface policy (off / optional / require).
  ProxyMode proxy = ProxyMode::Off;
  std::vector<hba::Subnet> proxy_from;
};

// COPY wire format, from info->format (the lowercased copy-function name).
enum class CopyFormat : uint8_t {
  Other,
  Text,
  Csv,
  Binary,
  Parquet,
  Arrow,
  Arrows,
  Avro,
};

// COPY direction over a stdin/stdout pipe. The patched parser rewrites STDIN /
// STDOUT to /dev/stdin / /dev/stdout; a COPY to/from a real file classifies as
// None (it runs through the normal Prepare/Execute path).
enum class CopyDir : uint8_t {
  None,
  FromStdin,
  ToStdout,
};

struct CopyKind {
  CopyDir dir = CopyDir::None;
  CopyFormat format = CopyFormat::Other;
};

// Portal / PageCursor / PortalState live in protocol_state.h (with the stores
// that own them).

template<SocketKind Kind>
class PgWireSession
  : public Transport<Kind, PgWireSession<Kind>>,
    public duckdb::enable_shared_from_this<PgWireSession<Kind>>,
    public LoginSecrets,
    public LoginServices {
 public:
  using Deps = PgServerContext;
  static constexpr SocketKind kSocketKind = Kind;

  PgWireSession(PgServerContext& ctx, IoExecutor& exec)
    requires(Kind == SocketKind::Tcp)
    : Transport<Kind, PgWireSession<Kind>>{exec},
      _io{exec.Context()},
      _deadline{exec.Context()},
      _credentials{ctx.credentials},
      _allow_cleartext{ctx.allow_cleartext_without_tls},
      _require_tls{ctx.require_tls},
      _cancel{ctx.cancel},
      _max_message{ctx.max_message_bytes},
      _active{ctx.active},
      _sessions{ctx.sessions},
      _max_conn{ctx.max_connections},
      _auth_timeout{ctx.auth_timeout},
      _proxy{ctx.proxy},
      _proxy_from{ctx.proxy_from},
      _frames{this->_recv} {}

  PgWireSession(PgServerContext& ctx, IoExecutor& exec)
    requires(Kind == SocketKind::MaybeTls)
    : Transport<Kind, PgWireSession<Kind>>{exec, *ctx.ssl},
      _io{exec.Context()},
      _deadline{exec.Context()},
      _credentials{ctx.credentials},
      _allow_cleartext{ctx.allow_cleartext_without_tls},
      _require_tls{ctx.require_tls},
      _cancel{ctx.cancel},
      _max_message{ctx.max_message_bytes},
      _active{ctx.active},
      _sessions{ctx.sessions},
      _max_conn{ctx.max_connections},
      _auth_timeout{ctx.auth_timeout},
      _proxy{ctx.proxy},
      _proxy_from{ctx.proxy_from},
      _frames{this->_recv} {}

  PgWireSession(PgServerContext& ctx, IoExecutor& exec)
    requires(Kind == SocketKind::Unix)
    : Transport<Kind, PgWireSession<Kind>>{exec},
      _io{exec.Context()},
      _deadline{exec.Context()},
      _credentials{ctx.credentials},
      _allow_cleartext{true},
      _require_tls{false},
      _cancel{ctx.cancel},
      _max_message{ctx.max_message_bytes},
      _active{ctx.active},
      _sessions{ctx.sessions},
      _max_conn{ctx.max_connections},
      _auth_timeout{ctx.auth_timeout},
      _proxy{ctx.proxy},
      _proxy_from{ctx.proxy_from},
      _frames{this->_recv} {}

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

  // Stop hook: wake the COPY feeder and interrupt any running query.
  void OnStop() {
    _copy_gate.Kick();
    _copy_room.Kick();
    if (_cancel_token) {
      _cancel_token->Cancel();
    }
  }

 protected:
  class CopyDataOutput final : public connector::CopyOutput {
   public:
    explicit CopyDataOutput(PgWireSession& session) : _session{session} {}

    size_t Write(std::string_view bytes) final {
      if (!_session.SendBroken()) {
        WriteCopyData(_session._send, bytes);
      }
      return _session._send.TotalCommitted();
    }

   private:
    PgWireSession& _session;
  };

  struct ClientTag {};
  PgWireSession(IoExecutor& exec, asio_ns::ssl::context& ssl, ClientTag)
    requires(Kind == SocketKind::Client)
    : Transport<Kind, PgWireSession<Kind>>{exec, ssl},
      _io{exec.Context()},
      _deadline{exec.Context()},
      _frames{this->_recv},
      _client{true} {}

  // The session owner. Starts the writer, negotiates startup+auth, hands off to
  // the cpu task, pumps recv, then stops everything and joins the cpu + writer
  // futures before its frame (and the session) is destroyed.
  yaclib::Task<> Run();
  // Proxy preface + TLS handshake + startup negotiation + auth, lifted out of
  // Run so it has a single bool exit (proceed / terminal). Sends any fatal
  // reply itself; the caller tears down regardless.
  yaclib::Task<bool> Negotiate();
  // Whether the startup negotiation produced a session to proceed with, or a
  // terminal outcome (frame error / SSL or GSS reply / CancelRequest / bad
  // version / replication) where Run just closes the socket.
  enum class StartupOutcome : bool {
    Proceed,
    Close,
  };
  // The SSL/GSS/Cancel/version/_pq_ negotiation loop, lifted out of Run so the
  // pure decode (ParseStartup) and the co_await IO read as one sequence. Fills
  // `startup` and returns Proceed on a real StartupMessage.
  yaclib::Task<StartupOutcome> NegotiateStartup(StartupRequest& startup);
  // Register the cancel token, emplace the task, and start the cpu coroutine on
  // a duck worker. Returns its future for Run to join.
  yaclib::Future<> SpawnSession() noexcept;
  // The steady recv pump: socket read -> _recv -> wake the worker (or the
  // copy-gate while a COPY FROM STDIN feeder owns the consumer role).
  yaclib::Task<> PumpRecv();
  // Each wraps the shared frame assembler (_frames) with its own wait:
  // NextFrame (RecvLoop startup phase: socket reads), AwaitFrame (SessionTask:
  // park).
  yaclib::Task<Frame> NextFrame(FrameKind kind, uint32_t max_len);
  yaclib::Task<Frame> AwaitFrame(FrameKind kind, uint32_t max_len);
  void DrainNotices();
  void ReportChangedParameters();
  void ReportParameter(std::string_view name, std::string_view value);
  // At a sync point (client Sync, or the self-sync after a simple query):
  // commit our implicit block if we own it, then emit ReadyForQuery + kick the
  // writer. Shared so the two sync points cannot drift apart.
  void CommitAndReportReady();

  // Commit the implicit block if we own it (drops its portals); returns the
  // commit error, if any, for the caller to order against the CommandComplete.
  std::optional<irs::pg::SqlErrorData> CommitImplicitBlock();
  // After an explicit BEGIN/COMMIT/ROLLBACK ran: track ownership, and if it
  // closed the transaction drop the portals it owned.
  void AfterTxnStatement();

  yaclib::Task<bool> Authenticate();
  bool AuthFailed(hba::Method method);
  yaclib::Task<bool> ReadAuthMessage(uint32_t max_length, std::string_view what,
                                     std::string& out);
  yaclib::Task<std::optional<bool>> AuthenticateMd5(std::string stored_md5);
  yaclib::Task<std::optional<bool>> AuthenticateScram(ScramVerifier verifier,
                                                      bool doomed);
  yaclib::Task<std::optional<std::string>> Password() final;
  yaclib::Task<std::optional<bool>> Prove(hba::Method method,
                                          bool doomed) final;
  yaclib::Task<std::optional<std::string>> Token() final;
  yaclib::Task<bool> RefuseToken(const hba::OauthOptions& options) final;
  yaclib::Task<std::string> Ldap(const hba::LdapOptions& options,
                                 std::string_view user,
                                 std::string_view password) final;
  yaclib::Task<bool> Radius(const hba::RadiusOptions& options,
                            std::string_view user,
                            std::string_view password) final;
  yaclib::Task<std::string> Ident() final;
  yaclib::Task<std::string> PeerName() final;
  yaclib::Task<std::string> Oauth(const hba::OauthOptions& options,
                                  std::string_view token) final;

  // The duck-side half of the session: an endless coroutine hosted by _task
  // on the DuckDB scheduler. Prologue (SetupConnection + startup burst) ->
  // command loop -> teardown. Never runs on an io thread.
  yaclib::Future<> SessionMain();
  // The post-bring-up command loop: assemble one frame, dispatch it, resolve
  // sync points. Runs until Terminate / EOF / a fatal frame.
  yaclib::Task<> RunCommandLoop();
  // Drives one query as inline ExecuteTask slices on the SessionTask's
  // worker: yields between productive slices, parks on NO_TASKS/BLOCKED until
  // the executor's on_reschedule wake. With a wire context, every wake also
  // drains the collector (splice chains, reschedule blocked sinks).
  yaclib::Task<duckdb::QueryResultState> DriveQuery(
    duckdb::QueryResult& pending, WireSinkContext* wire = nullptr,
    bool own_waiter = true);
  // The drive sequence the simple, extended and COPY flows share: plan, drive
  // to a ready status, then materialize. The error boundaries fire in postgres
  // order -- pending plan error, then mid-stream drive error, then result
  // error. The caller owns `pending` storage (a portal retains it to keep a
  // paged StreamQueryResult's executor state alive). A wire context routes rows
  // to the socket during the drive and is fully drained before Execute.
  yaclib::Task<duckdb::unique_ptr<duckdb::QueryResult>> DriveToResult(
    duckdb::PreparedStatement& prepared, duckdb::vector<duckdb::Value>& values,
    ClosingPending& pending, std::shared_ptr<WireSinkContext> wire);
  yaclib::Task<> RunSimpleQuery(std::string_view query);
  yaclib::Task<> RunCopy(duckdb::unique_ptr<duckdb::SQLStatement> statement,
                         CopyKind copy);
  yaclib::Task<> RunCopyFromStdin(
    duckdb::unique_ptr<duckdb::SQLStatement> statement);
  yaclib::Task<> RunCopyToStdout(
    duckdb::unique_ptr<duckdb::SQLStatement> statement, CopyFormat format);
  // COPY ... TO STDOUT for DuckDB-native formats (csv/json/parquet/...): DuckDB
  // writes the bytes, the session frames them.
  yaclib::Task<> RunCopyToStdoutViaFormat(
    duckdb::unique_ptr<duckdb::SQLStatement> statement, CopyFormat format);
  yaclib::Task<> RunCopyInFeeder(sdb::pg::CopyInBatches& batches,
                                 CopyFormat format);
  yaclib::Task<> WaitCopyInput();
  void HandleParse(std::string_view payload);
  void HandleBind(std::string_view payload);
  void HandleDescribe(std::string_view payload);
  yaclib::Task<> HandleExecute(std::string_view payload);
  void PlanPortal(Portal& portal);
  // Run a bound Prepared portal: arm the block, then plan/drive once and emit
  // rows (full-drain wire path or cursor paging), or resume a paged portal.
  yaclib::Task<> ExecutePrepared(Portal& portal, uint64_t max_rows);
  // Run the leading statements of a command the parser expanded into several
  // (TRUNCATE of several tables, ALTER ... ADD COLUMN ... DEFAULT <volatile>)
  // in the session's implicit block, and plan the last one into the portal for
  // ExecutePrepared, which reports the command's one CommandComplete.
  yaclib::Task<> ExecuteCompound(Portal& portal);
  void HandleClose(std::string_view payload);
  // Re-plan a cached statement whose catalog view has moved on (PG's
  // RevalidateCachedQuery at Bind). A no-op -- one shared_ptr compare -- while
  // the view is unchanged, which is every execution that is not racing DDL.
  // Throws whatever a fresh Parse of the same text would throw, so a relation
  // the session has since dropped surfaces as 42P01 instead of stale rows.
  void RevalidatePlan(Statement& stmt);
  void DropDeallocated(std::string_view name);
  void ReleaseDeallocated();
  StatementPtr& FindStatement(std::string_view name);
  void RegisterUnprepared(
    Statement& statement, std::string_view name, std::string_view query,
    const duckdb::vector<duckdb::unique_ptr<duckdb::SQLStatement>>& body);
  void DescribeStatement(Statement& stmt);
  void DescribePortal(Portal& portal);
  PlanPtr ResolvePlan(Statement& stmt, const PlanPtr& plan,
                      std::span<const duckdb::Value> values);
  duckdb::unique_ptr<duckdb::PreparedStatement> PrepareInternal(
    duckdb::unique_ptr<duckdb::SQLStatement> statement,
    duckdb::optional_ptr<
      const duckdb::case_insensitive_map_t<duckdb::LogicalType>>
      hints = nullptr,
    const duckdb::shared_ptr<duckdb::PreparedStatementEntry>& entry = nullptr,
    bool custom = false);
  BindInfo ParseBindVars(std::string_view cursor, const Statement& stmt,
                         std::string_view statement_name,
                         std::string_view portal_name);

  std::string_view DatabaseName() const;
  std::string_view UserName() const;
  bool SetupConnection();
  void SendStartupBurst();
  duckdb::unique_ptr<duckdb::QueryResult> PendingQueryEnsured(
    duckdb::PreparedStatement& prepared, duckdb::vector<duckdb::Value>& values,
    std::shared_ptr<WireSinkContext> wire);
  // Single-lifecycle variant for the simple protocol: bind and execution share
  // one duckdb query (and one transaction), so plan-held catalog references
  // stay valid end-to-end. RowDescription is written by the collector hook
  // (wire->announce_rowdesc), the only post-bind point that precedes task
  // start.
  duckdb::unique_ptr<duckdb::QueryResult> PendingStatementEnsured(
    duckdb::unique_ptr<duckdb::SQLStatement> statement,
    const std::shared_ptr<WireSinkContext>& wire);
  yaclib::Task<duckdb::unique_ptr<duckdb::QueryResult>> DriveStatementToResult(
    duckdb::unique_ptr<duckdb::SQLStatement> statement, ClosingPending& pending,
    std::shared_ptr<WireSinkContext> wire);
  // Builds an armed per-execution wire-sink contract (see wire_collector.h).
  std::shared_ptr<WireSinkContext> MakeWireContext(
    std::span<const sdb::pg::VarFormat> formats);
  // Splices queued chains onto _send (parallel mode), respecting the send
  // high-water, and reschedules blocked sinks. Returns true while the wire
  // path is healthy (false = client gone).
  bool DrainWire(WireSinkContext& wire);
  // After the drive: splice everything left, parking for the writer when the
  // send buffer is over the cap.
  yaclib::Task<> FinishWireDrain(WireSinkContext& wire);
  // Post-error discard mode (postgres.c ignore_till_sync): after an error in an
  // extended-protocol message the backend drops every following frame until the
  // next Sync. Simple Query is self-syncing, so it never enters
  // DiscardUntilSync.
  enum class PostError : bool {
    Resync = false,
    DiscardUntilSync = true,
  };
  // The one per-command error funnel: convert any thrown exception to the wire
  // (one ErrorResponse), then apply the transaction transition (implicit ->
  // roll back inline; explicit -> invalidate so the next statement surfaces
  // 25P02), returning the discard mode the command loop must enter.
  PostError FunnelError(const std::exception& exception, char type);
  void WriteCommandTag(const sdb::pg::CommandTag& tag,
                       duckdb::QueryResult& result,
                       duckdb::StatementReturnType return_type);

  asio_ns::io_context& _io;
  asio_ns::steady_timer _deadline;
  const CredentialProvider* _credentials = nullptr;
  bool _allow_cleartext = false;
  bool _require_tls = false;
  CancelRegistry* _cancel = nullptr;
  std::shared_ptr<CancelToken> _cancel_token;
  uint64_t _cancel_key = 0;
  uint32_t _max_message = kDefaultMaxMessageBytes;
  std::atomic<uint32_t>* _active = nullptr;
  yaclib::WaitGroup<>* _sessions = nullptr;
  uint32_t _max_conn = 0;
  std::chrono::milliseconds _auth_timeout{0};
  ProxyMode _proxy = ProxyMode::Off;
  std::span<const hba::Subnet> _proxy_from;
  hba::HostLookup _host;
  std::string _system_user;
  FrameReader _frames;
  // The current command frame's pending _recv consume. Normally the command
  // loop applies it after the handler; COPY FROM STDIN consumes it early (so
  // the feeder reads past it) and zeroes this.
  size_t _dispatch_consume = 0;
  irs::containers::FlatHashMap<std::string, std::string> _params;
  irs::containers::FlatHashMap<std::string, std::string> _reported_params;
  // Connection settings version last reflected into _reported_params; gates the
  // per-command ParameterStatus poll in ReportChangedParameters.
  uint64_t _reported_settings_version = 0;
  duckdb::unique_ptr<duckdb::Connection> _conn;
  ConnectionContext* _connection_ctx = nullptr;
  sdb::pg::ProgressRegistration _progress;
  // Reused across queries (Reset per query); see MakeWireContext.
  std::shared_ptr<WireSinkContext> _wire_ctx;
  // True while a COPY FROM STDIN feeder owns the recv consumer role: RecvLoop
  // then kicks _copy_gate instead of RequestRun.
  std::atomic_bool _copy_route = false;
  Gate _copy_gate;
  Gate _copy_room;
  std::atomic_bool _feeder_done = false;
  const bool _client = false;
  // Prepared-statement + portal stores (named + anon slots) and the cross-store
  // close cascade; see ProtocolState.
  ProtocolState _proto;
  // Implicit-transaction state (see ImplicitTxnState): one deferred transaction
  // per Sync-delimited batch, committed at Sync, rolled back inline on error.
  // Optional because it borrows the connection's TransactionContext, which only
  // exists after SetupConnection creates _conn; emplaced there.
  std::optional<ImplicitTxnState> _txn_state;
};

}  // namespace sdb::network::pg
