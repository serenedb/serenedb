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
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/prepared_statement.hpp>
#include <iresearch/main/prepared_statement_data.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/network/asio_ns.hpp>
#include <iresearch/network/io_executor.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/parsed_data/copy_info.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/statement/copy_statement.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/pg/copy_in_batches.hpp>
#include <iresearch/pg/deserialize.hpp>
#include <iresearch/pg/frame_reader.hpp>
#include <iresearch/pg/protocol.hpp>
#include <iresearch/pg/serialize.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/pg/wire.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <limits>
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

#include "catalog/session.h"
#include "connector/duckdb_copy_filesystem.h"
#include "connector/duckdb_pg_text_copy.h"
#include "network/cancel_registry.h"
#include "network/cpu_resumer.h"
#include "network/io_resumer.h"
#include "network/pg/hba.h"
#include "network/pg/protocol_state.h"
#include "network/pg/startup_request.h"
#include "network/pg/wire_collector.h"
#include "network/pg/wire_frames.h"
#include "network/stream_transport.h"
#include "network/tls_context.h"
#include "pg/command_tag.h"
#include "pg/connection_context.h"
#include "server/utils/message_buffer.h"

namespace sdb::network::pg {

// `tls` is non-null when TLS is configured; then the pg endpoint answers
// SSLRequest with 'S' + an in-band upgrade.
struct PgServerContext {
  const ListenerTls* tls = nullptr;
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

class PgWireSession final : public StreamTransport<PgWireSession>,
                            public std::enable_shared_from_this<PgWireSession> {
 public:
  using Deps = PgServerContext;

  PgWireSession(PgServerContext& ctx, irs::network::IoExecutor& exec)
    : StreamTransport<PgWireSession>{exec, ctx.cancel, ctx.sessions},
      _tls{ctx.tls},
      _allow_cleartext{ctx.allow_cleartext_without_tls},
      _require_tls{ctx.require_tls},
      _max_message{ctx.max_message_bytes},
      _active{ctx.active},
      _max_conn{ctx.max_connections},
      _auth_timeout{ctx.auth_timeout},
      _proxy{ctx.proxy},
      _proxy_from{ctx.proxy_from},
      _frames{this->_recv} {}

  void OnDeadline() { Stop(); }
  void Terminate() final { this->TerminateSoon(); }

  yaclib::Task<LoginStatus> Password(std::string& password);
  yaclib::Task<LoginStatus> Prove(hba::Method method, bool doomed);
  yaclib::Task<LoginStatus> Token(std::string& token);
  yaclib::Task<LoginStatus> RefuseToken(const hba::OauthOptions& options);
  yaclib::Task<std::string> Ldap(const hba::LdapOptions& options,
                                 std::string_view user,
                                 std::string_view password);
  yaclib::Task<bool> Radius(const hba::RadiusOptions& options,
                            std::string_view user, std::string_view password);
  yaclib::Task<std::string> Ident();

 protected:
  friend class StreamTransport<PgWireSession>;

  class CopyDataOutput final : public connector::CopyOutput {
   public:
    explicit CopyDataOutput(PgWireSession& session) : _session{session} {}

    size_t Write(std::string_view bytes) final {
      if (!_session.SendBroken()) {
        irs::pg::WriteCopyData(_session._send, bytes);
      }
      return _session._send.TotalCommitted();
    }

   private:
    PgWireSession& _session;
  };

  yaclib::Future<> Run(std::shared_ptr<PgWireSession> session);
  yaclib::Task<bool> Negotiate();
  yaclib::Task<bool> AcceptDirectTls();
  enum class StartupOutcome : bool {
    Proceed,
    Close,
  };
  yaclib::Task<StartupOutcome> NegotiateStartup(StartupRequest& startup);
  yaclib::Task<irs::pg::Frame> NextFrame(irs::pg::FrameKind kind,
                                         uint32_t max_len);
  void DrainNotices();
  void ReportChangedParameters();
  void ReportParameter(std::string_view name, std::string_view value);
  const irs::pg::OutputSettings& CurrentOutputSettings();
  // At a sync point (client Sync, or the self-sync after a simple query):
  // commit our implicit block if we own it, then emit ReadyForQuery + kick the
  // writer. Shared so the two sync points cannot drift apart.
  void CommitAndReportReady();

  // Commit the implicit block (drops its portals once it executed something);
  // returns the commit error, if any, for the caller to order against the
  // CommandComplete.
  std::optional<irs::pg::SqlErrorData> CommitImplicitBlock();
  catalog::Session& Session() const noexcept;
  void OpenBlockFor(const duckdb::SQLStatement* statement);
  void RequireNotAborted(const duckdb::SQLStatement* statement) const;
  sdb::pg::CommandTag TagOf(const duckdb::SQLStatement& statement) const;

  yaclib::Task<bool> Authenticate();
  bool AuthFailed(hba::Method method);
  yaclib::Task<bool> ReadAuthMessage(uint32_t max_length, std::string_view what,
                                     std::string& out);
  yaclib::Task<LoginStatus> AuthenticateMd5(std::string stored_md5);
  yaclib::Task<LoginStatus> AuthenticateScram(irs::pg::ScramVerifier verifier,
                                              bool doomed);

  yaclib::Task<> Serve();
  // The post-bring-up command loop: assemble one frame, dispatch it, resolve
  // sync points. Runs until Terminate / EOF / a fatal frame.
  yaclib::Task<> RunCommandLoop();
  // Drives one query as inline ExecuteTask slices on the SessionTask's
  // worker: yields between productive slices, parks on NO_TASKS/BLOCKED until
  // the executor's on_reschedule wake. With a wire context, every wake also
  // drains the collector (splice chains, reschedule blocked sinks).
  yaclib::Task<duckdb::QueryResultState> DriveQuery(
    duckdb::QueryResult& pending, WireSinkContext* wire = nullptr);
  // The drive sequence the simple, extended and COPY flows share: plan, drive
  // to a ready status, then materialize. The error boundaries fire in postgres
  // order -- pending plan error, then mid-stream drive error, then result
  // error. The caller owns `pending` storage (a portal retains it to keep a
  // paged StreamQueryResult's executor state alive). A wire context routes rows
  // to the socket during the drive and is fully drained before Execute.
  yaclib::Task<std::unique_ptr<duckdb::QueryResult>> DriveToResult(
    duckdb::PreparedStatement& prepared, std::vector<duckdb::Value>& values,
    ClosingPending& pending, std::shared_ptr<WireSinkContext> wire);
  yaclib::Task<> RunSimpleQuery(std::string_view query);
  yaclib::Task<> RunCopy(std::unique_ptr<duckdb::SQLStatement> statement,
                         CopyKind copy);
  yaclib::Task<> RunCopyFromStdin(
    std::unique_ptr<duckdb::SQLStatement> statement);
  yaclib::Task<> RunCopyToStdout(
    std::unique_ptr<duckdb::SQLStatement> statement, CopyFormat format);
  // COPY ... TO STDOUT for DuckDB-native formats (csv/json/parquet/...): DuckDB
  // writes the bytes, the session frames them.
  yaclib::Task<> RunCopyToStdoutViaFormat(
    std::unique_ptr<duckdb::SQLStatement> statement, CopyFormat format);
  yaclib::Future<> RunCopyInFeeder(irs::pg::CopyInBatches& batches,
                                   CopyFormat format);
  void HandleParse(std::string_view payload);
  void HandleBind(std::string_view payload);
  void HandleDescribe(std::string_view payload);
  yaclib::Task<> HandleExecute(std::string_view payload);
  void PlanPortal(Portal& portal);
  // Run a bound Prepared portal: arm the block, then plan/drive once and emit
  // rows (full-drain wire path or cursor paging), or resume a paged portal.
  yaclib::Task<> ExecutePrepared(Portal& portal, uint64_t max_rows);
  void HandleClose(std::string_view payload);
  // Re-plan a statement whose plan is out of date (PG's RevalidateCachedQuery).
  // Throws whatever a fresh Parse of the same text would throw, so a relation
  // the session has since dropped surfaces as 42P01 instead of stale rows.
  void RevalidatePlan(Statement& stmt);
  bool IsForgotten(std::string_view name, const Statement& stmt) const;
  void DropForgotten(std::string_view name);
  void ReleaseForgotten();
  StatementPtr& FindStatement(std::string_view name);
  void DescribeStatement(Statement& stmt);
  void DescribePortal(Portal& portal);
  PlanPtr ResolvePlan(Statement& stmt, const PlanPtr& plan,
                      std::span<const duckdb::Value> values);
  std::unique_ptr<duckdb::PreparedStatement> PrepareInternal(
    std::unique_ptr<duckdb::SQLStatement> statement);
  BindInfo ParseBindVars(std::string_view cursor, const Statement& stmt,
                         std::string_view statement_name,
                         std::string_view portal_name);

  std::string_view DatabaseName() const;
  std::string_view UserName() const;
  bool SetupConnection();
  void SendStartupBurst();
  std::unique_ptr<duckdb::QueryResult> Submit(
    duckdb::PreparedStatement& prepared,
    const std::vector<duckdb::Value>& values,
    std::shared_ptr<WireSinkContext> wire);
  // The simple protocol binds and executes in one query. RowDescription is
  // written by the collector hook (wire->announce_rowdesc), the only post-bind
  // point that precedes task start.
  std::unique_ptr<duckdb::QueryResult> Submit(
    std::unique_ptr<duckdb::SQLStatement> statement,
    const std::shared_ptr<WireSinkContext>& wire);
  yaclib::Task<std::unique_ptr<duckdb::QueryResult>> DriveStatementToResult(
    std::unique_ptr<duckdb::SQLStatement> statement, ClosingPending& pending,
    std::shared_ptr<WireSinkContext> wire);
  // Builds an armed per-execution wire-sink contract (see wire_collector.h).
  std::shared_ptr<WireSinkContext> MakeWireContext(
    std::span<const irs::pg::VarFormat> formats);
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

  const ListenerTls* const _tls;
  bool _allow_cleartext = false;
  bool _require_tls = false;
  uint32_t _max_message = kDefaultMaxMessageBytes;
  std::atomic<uint32_t>* _active = nullptr;
  uint32_t _max_conn = 0;
  std::chrono::milliseconds _auth_timeout{0};
  ProxyMode _proxy = ProxyMode::Off;
  std::span<const hba::Subnet> _proxy_from;
  hba::HostLookup _host;
  std::string _system_user;
  std::string _claims;
  irs::pg::FrameReader _frames;
  // The current command frame's pending _recv consume. Normally the command
  // loop applies it after the handler; COPY FROM STDIN consumes it early (so
  // the feeder reads past it) and zeroes this.
  size_t _dispatch_consume = 0;
  irs::containers::FlatHashMap<std::string, std::string> _params;
  irs::containers::FlatHashMap<std::string, std::string> _reported_params;
  // Connection settings version last reflected into _reported_params; gates the
  // per-command ParameterStatus poll in ReportChangedParameters.
  uint64_t _reported_settings_version = 0;
  irs::pg::OutputSettings _output_settings;
  uint64_t _output_version = std::numeric_limits<uint64_t>::max();
  uint64_t _output_epoch = 0;
  std::unique_ptr<duckdb::Connection> _conn;
  ConnectionContext* _connection_ctx = nullptr;
  sdb::pg::ProgressRegistration _progress;
  // Reused across queries (Reset per query); see MakeWireContext.
  std::shared_ptr<WireSinkContext> _wire_ctx;
  std::shared_ptr<IoResumer> _feeder_task;
  std::atomic<bool> _feeder_done{true};
  // Prepared-statement + portal stores (named + anon slots) and the cross-store
  // close cascade; see ProtocolState.
  ProtocolState _proto;
};

}  // namespace sdb::network::pg
