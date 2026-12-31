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

#include "server/network/pg/wire_session.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>
#include <simdutf.h>
#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/app/lifecycle.hpp"
#include "server/app/metrics.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/system/types.hpp"
#include "server/formats/copy/batch_builder.hpp"
#include "server/formats/copy/in_stream.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/csv/fields.hpp"
#include "server/formats/rows/stream.hpp"
#include "server/formats/values/codecs.hpp"
#include "server/formats/values/input_error.hpp"
#include "server/formats/values/serialize.hpp"
#include "server/function/builtin/types.hpp"
#include "server/network/auth/hba.hpp"
#include "server/network/auth/ident_map.hpp"
#include "server/network/auth/ldap_client.hpp"
#include "server/network/auth/login.hpp"
#include "server/network/auth/oauth.hpp"
#include "server/network/auth/radius_client.hpp"
#include "server/network/auth/tls_peer.hpp"
#include "server/network/pg/bind_decoder.hpp"
#include "server/network/pg/scram_messages.hpp"
#include "server/network/pg/startup_request.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/statement/copy.hpp"
#include "server/parser/statement/create.hpp"
#include "server/parser/statement/select.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/parse_iterator.hpp"
#include "server/session/settings/config.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::network::pg {

using irs::pg::BuildMd5Response;
using irs::pg::ConstantTimeEqual;
using irs::pg::Frame;
using irs::pg::FrameKind;
using irs::pg::FrameStatus;
using irs::pg::RandomBytes;
using irs::pg::StartupCode;
using irs::pg::WriteCopyDone;
using irs::pg::WriteEmptyFrame;

namespace {

// PG caps password/GSS auth tokens at PG_MAX_AUTH_TOKEN_LENGTH; a password
// message has no business being as large as a normal query frame (_max_message,
// 64 MiB), so cap auth frames here to bound the buffering an unauthenticated
// client can force.
inline constexpr uint32_t kMaxAuthToken = 65535;
// SCRAM exchange messages are tighter: PG caps each at
// PG_MAX_SASL_MESSAGE_LENGTH (real client-first/client-final are well under 1
// KiB).
inline constexpr uint32_t kMaxSaslMessage = 1024;

inline constexpr char kTlsHandshakeRecord = 0x16;

inline constexpr size_t kCopyReadBlock = 64 << 10;
inline constexpr size_t kCopyChunkBytes = 1 << 20;
inline constexpr sdb::pg::CommandTag kCopyTag{
  .tag = "COPY",
  .effective_type = duckdb::StatementType::COPY_STATEMENT,
  .rowcount = true,
};

inline constexpr sdb::pg::CommandTag kDeclareTag{
  .tag = "DECLARE CURSOR",
  .effective_type = duckdb::StatementType::DECLARE_CURSOR_STATEMENT,
};

inline constexpr sdb::pg::CommandTag kSelectTag{
  .tag = "SELECT",
  .effective_type = duckdb::StatementType::SELECT_STATEMENT,
  .rowcount = true,
};

inline bool PlannedParamType(const duckdb::PreparedStatement& prepared,
                             size_t id, duckdb::LogicalType& type) {
  return prepared.TryGetParameterType(absl::AlphaNum(id + 1).Piece(), type) &&
         type.id() != duckdb::LogicalTypeId::UNKNOWN &&
         type.id() != duckdb::LogicalTypeId::INVALID;
}

inline duckdb::LogicalType ResolveExpectedType(
  const duckdb::PreparedStatement& prepared, const TypesByName& hints,
  size_t id) {
  duckdb::LogicalType type;
  if (PlannedParamType(prepared, id, type)) {
    return type;
  }
  if (const auto hint = hints.find(absl::AlphaNum(id + 1).Piece());
      hint != hints.end()) {
    return hint->second;
  }
  return duckdb::LogicalTypeId::VARCHAR;
}

inline bool IsNumericOid(uint64_t oid) {
  return oid == irs::pg::kNumeric || oid == irs::pg::kNumericArray;
}

inline bool IsDeclaredNumeric(const Statement& stmt, size_t id) {
  const auto& oids = stmt.ParamOids();
  return id < oids.size() && IsNumericOid(oids[id]);
}

bool IsNumeric(const duckdb::LogicalType& type) {
  return type.id() == duckdb::LogicalTypeId::LIST
           ? IsNumeric(duckdb::ListType::GetChildType(type))
           : type.id() == duckdb::LogicalTypeId::DECIMAL;
}

duckdb::LogicalType DeclaredNumericParamType(
  const duckdb::PreparedStatement& prepared, const Statement& stmt, size_t id,
  std::span<const duckdb::Value> values) {
  if (id < values.size() && !values[id].IsNull()) {
    return values[id].type();
  }
  duckdb::LogicalType type;
  if (PlannedParamType(prepared, id, type) && IsNumeric(type)) {
    return type;
  }
  type = duckdb::DefaultNumericType();
  return stmt.ParamOids()[id] == irs::pg::kNumericArray
           ? duckdb::LogicalType::LIST(type)
           : type;
}

bool DeclaredNumericRetyped(const duckdb::PreparedStatement& prepared,
                            const Statement& stmt,
                            std::span<const duckdb::Value> values) {
  for (size_t id = 0; id < stmt.ParamOids().size(); ++id) {
    duckdb::LogicalType type;
    if (IsDeclaredNumeric(stmt, id) &&
        (!PlannedParamType(prepared, id, type) ||
         type != DeclaredNumericParamType(prepared, stmt, id, values))) {
      return true;
    }
  }
  return false;
}

// Rethrow a driven pending query's error iff the drive failed -- the executor
// signaled EXECUTION_ERROR, or the result captured one. The single
// post-DriveQuery error boundary shared by the simple, extended, and COPY
// handlers.
inline void ThrowIfDriveFailed(duckdb::QueryResult& pending,
                               duckdb::QueryResultState status) {
  if (status == duckdb::QueryResultState::EXECUTION_ERROR ||
      pending.HasError()) {
    irs::ThrowSqlError(pending.GetErrorObject());
  }
}

inline duckdb::QueryParameters DrivenQuery() {
  duckdb::QueryParameters parameters;
  parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
  parameters.caller_drives = true;
  return parameters;
}

inline std::unique_ptr<duckdb::QueryResult> FinishDrive(
  ClosingPending& pending) {
  auto result = pending->TakeCollectorResult();
  if (!result) {
    pending->Complete();
    result = pending.Release();
  }
  result->ThrowIfError();
  return result;
}

// Parse/Bind/Describe/Execute/Close/Flush. An error in one of these arms
// ignore-till-Sync; an error in simple Query (self-syncing) does not.
inline bool IsExtended(char type) {
  switch (type) {
    case PQ_MSG_PARSE:
    case PQ_MSG_BIND:
    case PQ_MSG_DESCRIBE:
    case PQ_MSG_EXECUTE:
    case PQ_MSG_CLOSE:
    case PQ_MSG_FLUSH:
      return true;
    default:
      return false;
  }
}

bool MovesCursor(const duckdb::SQLStatement& statement) {
  return statement.type == duckdb::StatementType::FETCH_STATEMENT ||
         statement.type == duckdb::StatementType::CLOSE_CURSOR_STATEMENT;
}

CursorDeclaration TakeDeclaration(
  std::unique_ptr<duckdb::SQLStatement>& statement) {
  auto& declare =
    irs::utils::downCast<duckdb::DeclareCursorStatement>(*statement);
  CursorDeclaration declares{
    .name = declare.name.GetIdentifierName(),
    .scroll = declare.scroll,
    .binary = declare.binary,
    .hold = declare.hold,
  };
  auto select = std::move(declare.select);
  select->has_anonymous_parameters = declare.has_anonymous_parameters;
  select->stmt_location = declare.stmt_location;
  select->named_param_map = std::move(declare.named_param_map);
  select->query = std::move(declare.query);
  statement = std::move(select);
  return declares;
}

bool ForgetsStatements(duckdb::StatementType type) {
  return type == duckdb::StatementType::DEALLOCATE_STATEMENT ||
         type == duckdb::StatementType::DISCARD_STATEMENT;
}

// Classified from the parsed statement BEFORE Prepare -- the CSV sniff opens
// /dev/stdin during Prepare, so the bridge must already be live by then.
CopyKind ClassifyCopy(const duckdb::SQLStatement& statement) {
  if (statement.type != duckdb::StatementType::COPY_STATEMENT) {
    return {};
  }
  const auto& info =
    *irs::utils::downCast<duckdb::CopyStatement>(statement).info;
  CopyFormat format = CopyFormat::Other;
  if (info.format == "binary") {
    format = CopyFormat::Binary;
  } else if (info.format == "text" || info.format == "csv") {
    if (info.is_from || sdb::connector::WritesToWire(info)) {
      format = info.format == "text" ? CopyFormat::Text : CopyFormat::Csv;
    }
  } else if (info.format == "parquet") {
    format = CopyFormat::Parquet;
  } else if (info.format == "arrow") {
    format = CopyFormat::Arrow;
  } else if (info.format == "arrows") {
    format = CopyFormat::Arrows;
  } else if (info.format == "avro") {
    format = CopyFormat::Avro;
  }
  // The CSV header default is not decided here: this runs before binding, so it
  // cannot see the format of a target that only resolves later (COPY TO $1).
  if (info.is_from) {
    return {info.file_path == "/dev/stdin" ? CopyDir::FromStdin : CopyDir::None,
            format};
  }
  return {info.file_path == "/dev/stdout" ? CopyDir::ToStdout : CopyDir::None,
          format};
}

struct CopiedTable {
  catalog::Oid oid = 0;
  size_t columns = 0;
};

CopiedTable FindCopiedTable(ConnectionContext& context,
                            const duckdb::CopyInfo& info) {
  CopiedTable found;
  if (info.table.name.empty()) {
    return found;
  }
  context.RunFunctionInTransaction([&] {
    const auto relation = catalog::SessionLookup(context).FindRelation(
      {.name = info.table, .any_case = true});
    if (!relation) {
      return;
    }
    if (const auto* remote = std::get_if<catalog::RemoteRelation>(&*relation)) {
      found.columns =
        absl::c_count_if(remote->object->columns,
                         [](const auto& column) { return !column.generated; });
      return;
    }
    const auto* local = std::get_if<catalog::LocalRelation>(&*relation);
    if (!local || local->object->header.kind != catalog::Kind::Table) {
      return;
    }
    found.oid = local->object->header.oid;
    found.columns = absl::c_count_if(
      local->object->As<catalog::TableDefinition>().columns,
      [](const catalog::Column& column) { return !column.IsGenerated(); });
  });
  return found;
}

// Staged (not written to the metrics) because QueryBegin resets the metrics
// before applying it.
void StagePendingCopyProgress(ConnectionContext& context,
                              const duckdb::SQLStatement& statement) {
  if (statement.type == duckdb::StatementType::CREATE_STATEMENT) {
    const auto& info =
      *irs::utils::downCast<duckdb::CreateStatement>(statement).info;
    if (info.kind == catalog::Kind::Table &&
        irs::utils::downCast<duckdb::CreateTableInfo>(info).query) {
      context.pending_copy_command = sdb::pg::ProgressCommand::CreateTableAs;
    }
    return;
  }
  if (statement.type != duckdb::StatementType::COPY_STATEMENT) {
    return;
  }
  const auto& info =
    *irs::utils::downCast<duckdb::CopyStatement>(statement).info;
  context.pending_copy_command = info.is_from
                                   ? sdb::pg::ProgressCommand::CopyFrom
                                   : sdb::pg::ProgressCommand::CopyTo;
  context.pending_copy_io =
    info.file_path == "/dev/stdin" || info.file_path == "/dev/stdout"
      ? sdb::pg::ProgressIoType::Pipe
      : sdb::pg::ProgressIoType::File;
  context.pending_copy_relid = FindCopiedTable(context, info).oid;
}

inline bool IsNativeCopyFormat(CopyFormat format) {
  return format == CopyFormat::Binary || format == CopyFormat::Text ||
         format == CopyFormat::Csv;
}

duckdb::CopyFormat NativeCopyFormat(CopyFormat format) {
  SDB_ASSERT(IsNativeCopyFormat(format));
  if (format == CopyFormat::Binary) {
    return duckdb::CopyFormat::BINARY;
  }
  return format == CopyFormat::Csv ? duckdb::CopyFormat::CSV
                                   : duckdb::CopyFormat::TEXT;
}

inline bool IsBinaryWireFormat(CopyFormat format) {
  return format == CopyFormat::Binary || format == CopyFormat::Parquet ||
         format == CopyFormat::Arrow || format == CopyFormat::Arrows ||
         format == CopyFormat::Avro;
}

// The GUCs reported to the client via ParameterStatus: once at startup
// (SendStartupBurst) and again whenever a command changes one
// (ReportChangedParameters), matching postgres's GUC_REPORT set.
inline constexpr auto kReportParams = std::to_array<std::string_view>({
  "application_name",
  "client_encoding",
  "DateStyle",
  "default_transaction_read_only",
  "in_hot_standby",
  "integer_datetimes",
  "IntervalStyle",
  "is_superuser",
  "scram_iterations",
  "search_path",
  "server_encoding",
  "server_version",
  "session_authorization",
  "standard_conforming_strings",
  "TimeZone",
});

}  // namespace

yaclib::Task<Frame> PgWireSession::NextFrame(FrameKind kind, uint32_t max_len) {
  for (;;) {
    const auto seen = this->_recv.ReadableEnd();
    if (auto frame = _frames.TryAssemble(kind, max_len);
        frame.status != FrameStatus::NeedMore) {
      co_return frame;
    }
    if (!co_await this->AwaitMoreBytes(seen)) {
      co_return Frame{.status = FrameStatus::Malformed};
    }
  }
}

std::string_view PgWireSession::DatabaseName() const {
  const auto it = _params.find("database");
  SDB_ASSERT(it != _params.end());
  return it->second;
}

std::string_view PgWireSession::UserName() const {
  const auto it = _params.find("user");
  SDB_ASSERT(it != _params.end());
  return it->second;
}

bool PgWireSession::SetupConnection() {
  SDB_IF_FAILURE("setup_connection_throw") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  if (lifecycle::IsStopping()) {
    WriteFatalResponse(
      this->_send,
      SQL_ERROR_DATA(ERR_CODE(ERRCODE_CANNOT_CONNECT_NOW),
                     ERR_MSG("the database system is shutting down")));
    return false;
  }
  const auto user = UserName();
  auto login = sdb::pg::RequireLoginRole(user, DatabaseName());
  if (login.login.role == 0) {
    WriteFatalResponse(this->_send, login.error);
    return false;
  }
  std::vector<StartupSetting> settings;
  if (const auto options = _params.find("options"); options != _params.end()) {
    if (auto error = ParseStartupOptions(options->second, settings)) {
      WriteFatalResponse(this->_send, *error);
      return false;
    }
  }
  for (const auto& [name, value] : _params) {
    if (name != "user" && name != "database" && name != "replication" &&
        name != "options") {
      settings.emplace_back(name, value);
    }
  }
  std::erase_if(settings, [&](const StartupSetting& setting) {
    if (!absl::EqualsIgnoreCase(setting.name, "search_path")) {
      return false;
    }
    login.login.path = std::make_shared<const catalog::SearchPath>(
      catalog::ParseSearchPath(setting.value));
    return true;
  });
  SDB_PARK_ONCE_ON_FAILURE("pause_login_before_register");
  login.login.process = ProcessOf(_cancel_key);
  _conn.emplace(SessionIdentity{.login = login.login,
                                .system_user = _system_user,
                                .claims = _claims,
                                .send_buffer = &this->_send,
                                .send_gate = &this->_send_gate,
                                .cancel_registry = _cancel,
                                .network = this->Network(_host.name)});
  _conn->context->SetSchedulerAccount(this->_task->Account());
  _connection_ctx = &ConnectionContext::Get(*_conn->context);
  SDB_PARK_ONCE_ON_FAILURE("pause_login_after_register");
  Session().CheckLogin();
  sdb::pg::CheckConnectionLimits(login, user, DatabaseName());
  _connection_ctx->get_result_collector = MakeWireCollector;
  _connection_ctx->plans_ahead = true;
  const auto start_with = [&](std::string_view name, bool on) {
    _connection_ctx->SetSetting(name, duckdb::Value::BOOLEAN(on));
    SessionSettings::KeepAsDefault(*_connection_ctx, name);
  };
  start_with(duckdb::EnableProgressBarSetting::Name, true);
  start_with(duckdb::EnableProgressBarPrintSetting::Name, false);
  // Fires per chunk on every write sink (INSERT/DELETE/UPDATE/MERGE and
  // COPY ... TO), so every write statement reports exact tuple/byte counts.
  _connection_ctx->sink_progress_callback =
    [state = _connection_ctx](duckdb::idx_t rows, duckdb::idx_t bytes) {
      auto& metrics = state->Progress();
      metrics.AddProcessed(static_cast<int64_t>(rows),
                           static_cast<int64_t>(bytes));
      const auto command = static_cast<sdb::pg::ProgressCommand>(
        metrics.command.load(std::memory_order_relaxed));
      SDB_IF_FAILURE("pause_copy_from_mid_stream") {
        static constinit std::atomic_bool gPausing{false};
        if (command == sdb::pg::ProgressCommand::CopyFrom &&
            !gPausing.exchange(true, std::memory_order_relaxed)) {
          SDB_WAIT_ON_FAILURE("pause_copy_from_mid_stream");
          gPausing.store(false, std::memory_order_relaxed);
        }
      }
      SDB_IF_FAILURE("pause_copy_to_mid_stream") {
        if (command == sdb::pg::ProgressCommand::CopyTo) {
          SDB_WAIT_ON_FAILURE("pause_copy_to_mid_stream");
        }
      }
      SDB_IF_FAILURE("pause_ctas_mid_ingest") {
        static constinit std::atomic_bool gPausing{false};
        if (command == sdb::pg::ProgressCommand::CreateTableAs &&
            !gPausing.exchange(true, std::memory_order_relaxed)) {
          SDB_WAIT_ON_FAILURE("pause_ctas_mid_ingest");
          gPausing.store(false, std::memory_order_relaxed);
        }
      }
    };

  _connection_ctx->ApplyLoginSettings();
  if (!settings.empty()) {
    _connection_ctx->RunFunctionInTransaction([&] {
      for (const auto& [name, value] : settings) {
        try {
          _connection_ctx->StartWith(name, value, _connection_ctx->Role());
        } catch (const std::exception&) {
          if (name != "client_encoding") {
            throw;
          }
          _connection_ctx->WarnUserNoThrow(
            SQL_ERROR_DATA(ERR_CODE(ERRCODE_WARNING),
                           ERR_MSG("client_encoding \"", value,
                                   "\" is not supported; using \"UTF8\"")));
        }
      }
    });
  }
  _connection_ctx->ReportIdle();
  return true;
}

void PgWireSession::SendStartupBurst() {
  static constexpr std::array<char, 9> kAuthOk{
    PQ_MSG_AUTHENTICATION_REQUEST, 0, 0, 0, 8, 0, 0, 0, 0};
  {
    message::Writer writer{this->_send};
    writer.Write({kAuthOk.data(), kAuthOk.size()});
    writer.Commit(false);
  }

  for (const auto name : kReportParams) {
    if (const auto value = _connection_ctx->Get(name)) {
      ReportParameter(name, *value);
    }
  }
  _reported_settings_version = Session().SettingsNumber();

  // BackendKeyData carries this session's cancel key (pid = high 32 bits,
  // secret = low 32; both 4 bytes for the 3.0 protocol). A CancelRequest echoes
  // them back so CancelRegistry can find and interrupt this connection.
  {
    message::Writer writer{this->_send};
    auto* backend_key = writer.Alloc(13);
    backend_key[0] = PQ_MSG_BACKEND_KEY_DATA;
    absl::big_endian::Store32(backend_key + 1, 12);
    absl::big_endian::Store32(backend_key + 5,
                              static_cast<uint32_t>(_cancel_key >> 32));
    absl::big_endian::Store32(backend_key + 9,
                              static_cast<uint32_t>(_cancel_key & 0xffffffffu));
    writer.Commit(false);
  }
  DrainNotices();
  WriteReadyForQuery(this->_send, 'I');
}

std::unique_ptr<duckdb::QueryResult> PgWireSession::Submit(
  duckdb::PreparedStatement& prepared, const std::vector<duckdb::Value>& values,
  std::shared_ptr<WireSinkContext> wire) {
  StagePendingCopyProgress(*_connection_ctx, prepared.GetStatement());
  if (!wire) {
    return prepared.Submit(values, DrivenQuery());
  }
  FillContext(*_connection_ctx, wire->proto, CurrentOutputSettings());
  _connection_ctx->wire_sink = std::move(wire);
  absl::Cleanup disarm = [this] { _connection_ctx->wire_sink.reset(); };
  return prepared.Submit(values, DrivenQuery());
}

std::unique_ptr<duckdb::QueryResult> PgWireSession::Submit(
  std::unique_ptr<duckdb::SQLStatement> statement,
  const std::shared_ptr<WireSinkContext>& wire) {
  StagePendingCopyProgress(*_connection_ctx, *statement);
  FillContext(*_connection_ctx, wire->proto, CurrentOutputSettings());
  _connection_ctx->wire_sink = wire;
  absl::Cleanup disarm = [this] { _connection_ctx->wire_sink.reset(); };
  return _conn->Submit(std::move(statement), DrivenQuery());
}

yaclib::Task<std::unique_ptr<duckdb::QueryResult>>
PgWireSession::DriveStatementToResult(
  std::unique_ptr<duckdb::SQLStatement> statement, ClosingPending& pending,
  std::shared_ptr<WireSinkContext> wire) {
  pending = Submit(std::move(statement), wire);
  pending->ThrowIfError();
  // The collector hook engages the context only for QUERY_RESULT plans;
  // everything else drives without the wire drain.
  const bool engaged = wire && wire->engaged;
  const auto status =
    co_await DriveQuery(*pending, engaged ? wire.get() : nullptr);
  ThrowIfDriveFailed(*pending, status);
  if (engaged) {
    co_await FinishWireDrain(*wire);
  }
  co_return FinishDrive(pending);
}

std::shared_ptr<WireSinkContext> PgWireSession::MakeWireContext(
  std::span<const irs::pg::VarFormat> formats) {
  // The collector's gstate co-owns the context, so a previous query torn down
  // late (error paths) may still hold a reference -- allocate fresh then.
  if (_wire_ctx && _wire_ctx.use_count() == 1) {
    _wire_ctx->Reset();
  } else {
    _wire_ctx = std::make_shared<WireSinkContext>();
    _wire_ctx->send = &this->_send;
    _wire_ctx->send_written = &this->_send_written;
    _wire_ctx->task = &*this->_task;
  }
  _wire_ctx->formats.assign(formats.begin(), formats.end());
  _wire_ctx->duckdb_rendering =
    duckdb::Settings::Get<"sdb_rendering", Rendering>(*_connection_ctx) ==
    Rendering::Duckdb;
  return _wire_ctx;
}

bool PgWireSession::DrainWire(WireSinkContext& wire) {
  if (this->SendBroken()) {
    // The client is gone: discard the queue so blocked sinks can finish and the
    // query unwinds instead of wedging on backpressure.
    wire.Discard();
    return false;
  }
  if (wire.mode != WireSinkContext::Mode::Direct) {
    // Parallel: splice queued chains into _send until it hits its own cap, then
    // release the workers once the queue is back under the bound. Workers gate
    // on the chain queue (they encode into their own lstate buffers); the send
    // cap only stops splicing.
    while (!this->OverSendHighWater()) {
      auto chain = wire.PopChain();
      if (!chain) {
        break;
      }
      if (std::exchange(wire.copy_binary_header, false)) {
        WriteCopyBinaryHeader(this->_send, *chain);
      }
      this->_send.SpliceCommitted(std::move(*chain), false);
    }
    wire.UnblockSinks(wire.queued_bytes.load(std::memory_order_relaxed) <=
                      kSendHighWater);
    return true;
  }
  // Direct mode: the sink owns the _send producer role, so judge fullness by
  // its published progress, not the plain producer counter. The writer can be
  // ahead of direct_committed -- between paged Executes the session itself
  // appends (PortalSuspended) and the writer sends it -- so clamp the unsigned
  // delta instead of underflowing.
  this->Poll();
  const auto committed = wire.direct_committed.load(std::memory_order_acquire);
  const auto written = this->_send_written.load(std::memory_order_acquire);
  const auto unsent = committed > written ? committed - written : 0;
  // A paged sink parked at the row budget must stay parked until the next
  // Execute raises it; unblocking it here would just re-suspend (spin).
  const bool budget_ok = !wire.paged || wire.rest ||
                         wire.rows.load(std::memory_order_relaxed) <
                           wire.row_budget.load(std::memory_order_relaxed);
  if (unsent <= kSendHighWater && budget_ok) {
    wire.UnblockSinks(true, true);
  }
  return true;
}

yaclib::Task<> PgWireSession::FinishWireDrain(WireSinkContext& wire) {
  for (;;) {
    if (!DrainWire(wire)) {
      co_return {};
    }
    if (wire.queued_bytes.load(std::memory_order_relaxed) == 0) {
      co_return {};
    }
    // Send buffer over the cap with chains still queued: wait for the writer.
    co_await this->Park();
  }
}

auto PgWireSession::FunnelError(const std::exception& exception, char type)
  -> PostError {
  // Notices accumulated before the failure go out ahead of the error, as PG
  // orders them (the post-dispatch drain would otherwise emit them after).
  DrainNotices();
  auto error = irs::pg::ToSqlError(exception);
  if (error.cursorpos > 0) {
    const auto text =
      _command_statement ? _command_statement->ErrorText() : _command_text;
    const auto before = static_cast<size_t>(error.cursorpos) - 1;
    if (before <= text.size()) {
      error.cursorpos =
        static_cast<int>(simdutf::count_utf8(text.data(), before)) + 1;
    }
  }
  WriteErrorResponse(this->_send, error);
  if (Session().InImplicitBlock()) {
    _proto.DropTxnPortals();
  }
  _conn->context->FailBlock();
  return IsExtended(type) ? PostError::DiscardUntilSync : PostError::Resync;
}

void PgWireSession::DrainNotices() {
  if (!_connection_ctx->HasNotices()) {
    return;
  }
  _connection_ctx->ConsumeNotices([this](const irs::pg::SqlErrorData& notice) {
    WriteNoticeResponse(this->_send, notice);
  });
}

// A command may change a reportable GUC (e.g. SET TimeZone, SET search_path,
// or a transaction rollback reverting one). Postgres echoes such changes with
// ParameterStatus before the next ReadyForQuery; emit one for each value that
// differs from what the client was last told.
void PgWireSession::ReportChangedParameters() {
  // Postgres reports a GUC only when it actually changed. A SET bumps the
  // connection's settings version; if nothing changed since our last report,
  // skip the (locked, per-GUC) poll entirely -- the common SELECT/DML path.
  const auto version = Session().SettingsNumber();
  if (version == _reported_settings_version) {
    return;
  }
  _reported_settings_version = version;
  for (const auto name : kReportParams) {
    const auto value = _connection_ctx->Get(name);
    if (!value) {
      continue;
    }
    const auto it = _reported_params.find(name);
    if (it != _reported_params.end() && it->second == *value) {
      continue;
    }
    ReportParameter(name, *value);
  }
}

const irs::pg::OutputSettings& PgWireSession::CurrentOutputSettings() {
  const auto version = Session().SettingsNumber();
  const auto global = irs::Runtime::Get().Config().user_settings.Version();
  if (version != _output_version || global != _output_global_version) {
    _output_settings = irs::pg::ReadOutputSettings(*_connection_ctx);
    _output_version = version;
    _output_global_version = global;
  }
  return _output_settings;
}

void PgWireSession::ReportParameter(std::string_view name,
                                    std::string_view value) {
  _reported_params.insert_or_assign(name, value);
  WriteParameterStatus(this->_send, name, value);
}

void PgWireSession::RequireNotAborted(
  const duckdb::SQLStatement* statement) const {
  if (Session().Aborted() && !EndsBlock(statement)) {
    ConnectionContext::ThrowAborted();
  }
}

sdb::pg::CommandTag PgWireSession::TagOf(
  const duckdb::SQLStatement& statement) const {
  return Session().Aborted() && IsCommit(&statement)
           ? sdb::pg::CommandTag{"ROLLBACK", statement.type}
           : sdb::pg::BuildCommandTag(statement, *_conn->context);
}

std::optional<irs::pg::SqlErrorData> PgWireSession::CommitImplicitBlock() {
  if (!Session().InImplicitBlock()) {
    return std::nullopt;
  }
  if (Session().InTransactionBlock()) {
    _proto.DropTxnPortals();
  }
  try {
    SDB_IF_FAILURE("implicit_block_commit") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
                      ERR_MSG("injected implicit-block commit failure"));
    }
    _conn->context->CommitImplicitBlock();
  } catch (const std::exception& exception) {
    auto error = irs::pg::ToSqlError(exception);
    _conn->context->ProcessError(error, "COMMIT");
    _conn->context->FailBlock();
    return error;
  }
  return std::nullopt;
}

void PgWireSession::CommitAndReportReady() {
  _connection_ctx->ForgetPlannedAhead();
  if (auto err = CommitImplicitBlock()) {
    WriteErrorResponse(this->_send, *err);
  }
  // Report GUC changes here, after the commit and immediately before
  // ReadyForQuery (PG's timing): the block commit reverts any SET LOCAL
  // overlay, so reporting afterwards tells the client the value it actually
  // keeps (and a set-then-reverted SET LOCAL nets to no message).
  ReportChangedParameters();
  _connection_ctx->ReportIdle();
  const auto status = [&] {
    switch (sdb::pg::IdleState(Session())) {
      case sdb::pg::BackendState::Idle:
        return 'I';
      case sdb::pg::BackendState::IdleInTransactionAborted:
        return 'E';
      default:
        return 'T';
    }
  }();
  WriteReadyForQuery(this->_send, status);
  this->KickSend();
}

// Row-returning results never come through here -- they flow via the wire
// collector or SerializePage; this only extracts the affected-row count and
// writes the tag.
void PgWireSession::WriteCommandTag(const sdb::pg::CommandTag& tag,
                                    duckdb::QueryResult& result) {
  if (result.GetStatementProperties().return_type !=
      duckdb::StatementReturnType::CHANGED_ROWS) {
    WriteCommandComplete(this->_send, tag, 0);
    return;
  }
  const auto chunk = result.FetchRaw();
  const uint64_t rows =
    chunk && chunk->size() > 0
      ? static_cast<uint64_t>(chunk->GetValue(0, 0).GetValue<int64_t>())
      : 0;
  if (tag.effective_type == duckdb::StatementType::CREATE_STATEMENT) {
    WriteCommandComplete(this->_send, {"SELECT", tag.effective_type, true},
                         rows);
  } else {
    WriteCommandComplete(this->_send, tag, rows);
  }
}

yaclib::Task<bool> PgWireSession::Authenticate() {
  SDB_IF_FAILURE("authenticate_throw") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }

  const auto peer = this->Peer();
  auto result =
    co_await Login(peer, UserName(), DatabaseName(), _host, *this, *this);
  switch (result.status) {
    case LoginStatus::kOk:
      _system_user = std::move(result.system_user);
      _claims = std::move(result.claims);
      co_return true;
    case LoginStatus::kNoRule:
    case LoginStatus::kRejected:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
        ERR_MSG(
          result.status == LoginStatus::kRejected
            ? "pg_hba.conf rejects connection for host \""
            : "no pg_hba.conf entry for host \"",
          peer.is_local ? std::string{"[local]"} : peer.address.to_string(),
          "\", user \"", UserName(), "\", database \"", DatabaseName(), "\", ",
          peer.is_ssl ? "SSL encryption" : "no encryption"));
    case LoginStatus::kNoCertificateStore:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
                      ERR_MSG("client certificates can only be checked if a "
                              "root certificate store is available"));
    case LoginStatus::kNoCertificate:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
        ERR_MSG("connection requires a valid client certificate"));
    case LoginStatus::kFailed:
      co_return AuthFailed(result.method);
    case LoginStatus::kAnswered:
      co_return false;
  }
  SDB_UNREACHABLE();
}

bool PgWireSession::AuthFailed(hba::Method method) {
  std::string_view what;
  int code = ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION;
  switch (method) {
    case hba::Method::Trust:
      what = "\"trust\" authentication failed for user \"";
      break;
    case hba::Method::Ident:
      what = "Ident authentication failed for user \"";
      break;
    case hba::Method::Peer:
      what = "Peer authentication failed for user \"";
      break;
    case hba::Method::Password:
    case hba::Method::Md5:
    case hba::Method::Scram:
      what = "password authentication failed for user \"";
      code = ERRCODE_INVALID_PASSWORD;
      break;
    case hba::Method::Ldap:
      what = "LDAP authentication failed for user \"";
      break;
    case hba::Method::Cert:
      what = "certificate authentication failed for user \"";
      break;
    case hba::Method::Radius:
      what = "RADIUS authentication failed for user \"";
      break;
    case hba::Method::Oauth:
      what = "OAuth bearer authentication failed for user \"";
      break;
    case hba::Method::Jwt:
      what = "JWT authentication failed for user \"";
      break;
    case hba::Method::ImplicitReject:
    case hba::Method::Reject:
    case hba::Method::Gss:
    case hba::Method::Sspi:
    case hba::Method::Pam:
    case hba::Method::Bsd:
      what = "authentication failed for user \"";
      break;
  }
  WriteFatalResponse(
    this->_send,
    SQL_ERROR_DATA(ERR_CODE(code), ERR_MSG(what, UserName(), "\"")));
  return false;
}

yaclib::Task<bool> PgWireSession::ReadAuthMessage(uint32_t max_length,
                                                  std::string_view what,
                                                  std::string& out) {
  auto frame = co_await NextFrame(FrameKind::Typed, max_length);
  if (frame.status != FrameStatus::Ok ||
      frame.type != PQ_MSG_PASSWORD_MESSAGE) {
    if (frame.status == FrameStatus::Ok) {
      WriteFatalResponse(
        this->_send,
        SQL_ERROR_DATA(
          ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
          ERR_MSG("expected ", what, " response, got message type ",
                  static_cast<int>(static_cast<unsigned char>(frame.type)))));
    }
    _frames.Consume(frame);
    co_return false;
  }
  out.assign(frame.payload);
  _frames.Consume(frame);
  co_return true;
}

yaclib::Task<LoginStatus> PgWireSession::Password(std::string& password) {
  if (!this->_stream.IsTls() && !_allow_cleartext) {
    WriteFatalResponse(
      this->_send,
      SQL_ERROR_DATA(
        ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
        ERR_MSG("cleartext password authentication requires TLS")));
    co_return LoginStatus::kAnswered;
  }
  WriteAuthRequest(this->_send, 3, "");
  co_await this->Flush();
  if (!co_await ReadAuthMessage(kMaxAuthToken, "password", password)) {
    co_return LoginStatus::kAnswered;
  }
  while (!password.empty() && password.back() == '\0') {
    password.pop_back();
  }
  if (password.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PASSWORD),
                    ERR_MSG("empty password returned by client"));
  }
  co_return LoginStatus::kOk;
}

yaclib::Task<LoginStatus> PgWireSession::Prove(hba::Method method,
                                               bool doomed) {
  const auto credential = CredentialOf(UserName());
  if (method == hba::Method::Password) {
    std::string password;
    if (const auto status = co_await Password(password);
        status != LoginStatus::kOk) {
      co_return status;
    }
    const auto verify = [&](const Credential& stored) {
      return VerifyCleartext(stored, UserName(), password);
    };
    const bool ok = credential ? verify(*credential)
                               : verify({.scram = MockScram(UserName())});
    co_return ok ? LoginStatus::kOk : LoginStatus::kFailed;
  }
  if (method == hba::Method::Md5 && credential && !credential->md5.empty()) {
    co_return co_await AuthenticateMd5(credential->md5);
  }
  if (credential && credential->scram) {
    co_return co_await AuthenticateScram(*credential->scram, doomed);
  }
  co_return co_await AuthenticateScram(MockScram(UserName()), true);
}

yaclib::Task<LoginStatus> PgWireSession::Token(std::string& token) {
  static constexpr std::string_view kMechanism = "OAUTHBEARER";
  WriteAuthRequest(this->_send, 10,
                   std::string_view{"OAUTHBEARER\0", kMechanism.size() + 2});
  co_await this->Flush();
  std::string message;
  if (!co_await ReadAuthMessage(kMaxAuthToken, "SASL", message)) {
    co_return LoginStatus::kAnswered;
  }
  const auto initial = ParseSaslInitialResponse(message);
  if (initial.mechanism.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed SASL initial response"));
  }
  if (initial.mechanism != kMechanism) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("unsupported SASL mechanism: ", initial.mechanism));
  }
  token = BearerToken(ParseOauthBearer(initial.data));
  co_return LoginStatus::kOk;
}

yaclib::Task<LoginStatus> PgWireSession::RefuseToken(
  const hba::OauthOptions& options) {
  WriteAuthRequest(this->_send, 11, OauthErrorChallenge(options));
  co_await this->Flush();
  std::string message;
  if (!co_await ReadAuthMessage(kMaxSaslMessage, "SASL", message)) {
    co_return LoginStatus::kAnswered;
  }
  if (message != "\x01") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed OAUTHBEARER message"),
                    ERR_DETAIL("Client did not send a kvsep response."));
  }
  co_return LoginStatus::kFailed;
}

yaclib::Task<std::string> PgWireSession::Ldap(const hba::LdapOptions& options,
                                              std::string_view user,
                                              std::string_view password) {
  co_return LdapLogin(this->_stream.Executor(), options, user, password,
                      _auth_timeout);
}

yaclib::Task<bool> PgWireSession::Radius(const hba::RadiusOptions& options,
                                         std::string_view user,
                                         std::string_view password) {
  co_return RadiusLogin(this->_stream.Executor(), options, user, password);
}

yaclib::Task<LoginStatus> PgWireSession::AuthenticateMd5(
  std::string stored_md5) {
  uint8_t salt[4];
  if (!RandomBytes(salt)) {
    WriteFatalResponse(this->_send,
                       SQL_ERROR_DATA(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                                      ERR_MSG("could not generate md5 salt")));
    co_return LoginStatus::kAnswered;
  }
  WriteAuthRequest(
    this->_send, 5,
    std::string_view{reinterpret_cast<const char*>(salt), sizeof(salt)});
  co_await this->Flush();
  std::string given;
  if (!co_await ReadAuthMessage(kMaxAuthToken, "password", given)) {
    co_return LoginStatus::kAnswered;
  }
  while (!given.empty() && given.back() == '\0') {
    given.pop_back();
  }
  const std::string want = BuildMd5Response(stored_md5, salt);
  const bool ok = ConstantTimeEqual(
    {reinterpret_cast<const uint8_t*>(given.data()), given.size()},
    {reinterpret_cast<const uint8_t*>(want.data()), want.size()});
  co_return ok ? LoginStatus::kOk : LoginStatus::kFailed;
}

yaclib::Task<LoginStatus> PgWireSession::AuthenticateScram(
  irs::pg::ScramVerifier verifier, bool doomed) {
  irs::pg::ScramServer scram{std::move(verifier), this->_stream.IsTls()};
  WriteAuthRequest(this->_send, 10, scram.Mechanisms());
  co_await this->Flush();

  std::string first;
  if (!co_await ReadAuthMessage(kMaxSaslMessage, "SASL", first)) {
    co_return LoginStatus::kAnswered;
  }
  const auto initial = ParseSaslInitialResponse(first);
  if (initial.mechanism.empty()) {
    WriteFatalResponse(
      this->_send, SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                                  ERR_MSG("malformed SASL initial response")));
    co_return LoginStatus::kAnswered;
  }
  const auto server_first =
    scram.ClientFirst(initial.mechanism, initial.data, [&] {
      return irs::network::EndPointBinding(
        SSL_get_certificate(this->_stream.Tls()));
    });
  if (!server_first) {
    WriteFatalResponse(this->_send, scram.Error());
    co_return LoginStatus::kAnswered;
  }
  WriteAuthRequest(this->_send, 11, *server_first);
  co_await this->Flush();

  std::string client_final;
  if (!co_await ReadAuthMessage(kMaxSaslMessage, "SASL", client_final)) {
    co_return LoginStatus::kAnswered;
  }
  std::string server_final;
  switch (scram.ClientFinal(client_final, server_final)) {
    case irs::pg::ScramServer::Proof::Malformed:
      WriteFatalResponse(this->_send, scram.Error());
      co_return LoginStatus::kAnswered;
    case irs::pg::ScramServer::Proof::Invalid:
      co_return LoginStatus::kFailed;
    case irs::pg::ScramServer::Proof::Valid:
      break;
  }
  if (doomed) {
    co_return LoginStatus::kFailed;
  }
  WriteAuthRequest(this->_send, 12, server_final);
  co_return LoginStatus::kOk;
}

yaclib::Task<> PgWireSession::RunSimpleQuery(std::string_view query) {
  while (!query.empty() && query.back() == '\0') {
    query.remove_suffix(1);
  }
  _command_text = query;
  const auto refusable = [&](auto&& step) {
    try {
      return step();
    } catch (...) {
      _connection_ctx->ReportQuery(query);
      throw;
    }
  };
  auto statements = refusable([&] { return _conn->ExtractStatements(query); });
  if (statements.empty()) {
    WriteEmptyFrame(this->_send, PQ_MSG_EMPTY_QUERY_RESPONSE);
    co_return {};
  }
  if (_proto.portals.Anon().stmt) {
    _proto.portals.Drop({});
  }
  for (auto& statement : statements) {
    if (&statement != &statements.front()) {
      SDB_PARK_ONCE_ON_FAILURE("pause_between_statements");
    }
    refusable([&] { RequireNotAborted(statement.get()); });
    if (_conn->context->HasActiveQuery() && !EndsBlock(statement.get()) &&
        !MovesCursor(*statement)) {
      co_await LeaveSuspended();
    }
    if (statements.size() > 1 && !IsTransaction(statement.get())) {
      Session().OpenImplicitBlock();
      Session().ContinueBlock();
    }
    if (const auto copy = ClassifyCopy(*statement); copy.dir != CopyDir::None) {
      co_await RunCopy(std::move(statement), copy);
      continue;
    }
    if (MovesCursor(*statement) ||
        statement->type == duckdb::StatementType::DECLARE_CURSOR_STATEMENT) {
      Session().OpenImplicitBlock();
      co_await RunCursorStatement(std::move(statement));
      continue;
    }
    std::optional<irs::pg::SqlErrorData> not_held;
    if (IsCommit(statement.get()) && !_connection_ctx->cursors.empty()) {
      not_held = co_await HoldCursors();
    }
    const auto type = statement->type;
    const auto tag = TagOf(*statement);
    const bool ends_block = EndsBlock(statement.get());
    auto wire = MakeWireContext({});
    wire->announce_rowdesc = true;
    ClosingPending pending;
    auto result =
      co_await DriveStatementToResult(std::move(statement), pending, wire);
    if (&statement == &statements.back()) {
      if (Session().InImplicitBlock() && !_connection_ctx->cursors.empty()) {
        not_held = co_await HoldCursors();
      }
      if (auto err = CommitImplicitBlock()) {
        irs::ThrowSqlError(std::move(*err));
      }
    }
    DrainNotices();
    if (ForgetsStatements(type)) {
      ReleaseForgotten();
    }
    if (wire->engaged) {
      WriteCommandComplete(this->_send, tag,
                           wire->rows.load(std::memory_order_relaxed));
      continue;
    }
    if (ends_block || Session().AutoCommit()) {
      _proto.DropTxnPortals();
    }
    if (not_held) {
      irs::ThrowSqlError(std::move(*not_held));
    }
    WriteCommandTag(tag, *result);
  }
  co_return {};
}

yaclib::Task<duckdb::QueryResultState> PgWireSession::DriveQuery(
  duckdb::QueryResult& pending, WireSinkContext* wire) {
  this->DriveWrites(wire != nullptr,
                    wire && wire->mode != WireSinkContext::Mode::Direct);
  absl::Cleanup driven = [this] {
    this->DriveWrites(false, false);
    this->ClearQueryDeadline();
  };
  for (;;) {
    if ((wire && !DrainWire(*wire)) || this->Terminated()) {
      _conn->context->Interrupt();
    }
    this->ReleaseWriters();
    const auto status =
      pending.ExecuteTask([this] { this->_task->RequestRun(); });
    if (duckdb::IsObservable(status)) {
      co_return status;
    }
    // Paged portal: the Direct sink suspended at the row budget. Stop driving
    // (checked here, before any Park, so the sink's block-wake cannot be lost)
    // so the caller emits PortalSuspended; a re-Execute raises the budget and
    // resumes this same pending.
    if (wire && wire->paged && !wire->rest &&
        wire->rows.load(std::memory_order_acquire) >=
          wire->row_budget.load(std::memory_order_relaxed)) {
      co_return status;
    }
    if (status == duckdb::QueryResultState::NOT_READY) {
      if (duckdb::TaskScheduler::ShouldYield()) {
        co_await this->Yield();
      }
    } else {
      // NO_TASKS / BLOCKED: the pool is executing the query (or it is
      // blocked); the executor's on_reschedule wake re-runs us.
      co_await this->ParkQuery(*_conn->context);
    }
  }
}

yaclib::Task<std::unique_ptr<duckdb::QueryResult>> PgWireSession::DriveToResult(
  duckdb::PreparedStatement& prepared, std::vector<duckdb::Value>& values,
  ClosingPending& pending, std::shared_ptr<WireSinkContext> wire) {
  pending = Submit(prepared, values, wire);
  pending->ThrowIfError();
  const auto status = co_await DriveQuery(*pending, wire.get());
  // Partial rows may already be on the wire; the error response after them is
  // exactly postgres's mid-stream error behavior.
  ThrowIfDriveFailed(*pending, status);
  if (wire) {
    co_await FinishWireDrain(*wire);
  }
  co_return FinishDrive(pending);
}

// COPY FROM STDIN binds (sniffs the CSV dialect by reading /dev/stdin) at
// PendingQuery time, so the batch queue + feeder must be live BEFORE binding,
// and CopyInResponse must already be on its way out (the client streams
// CopyData only after seeing it). While the COPY runs, the feeder
// takes over the recv-consumer role; the SessionTask itself is parked in
// DriveQuery for the duration, so the single-consumer invariant holds.
yaclib::Task<> PgWireSession::RunCopyFromStdin(
  std::unique_ptr<duckdb::SQLStatement> statement) {
  const auto format =
    statement ? ClassifyCopy(*statement).format : CopyFormat::Other;
  // Consume the command frame early so the feeder starts past it, and hand
  // the recv-consumer role over BEFORE the client can send CopyData.
  if (_dispatch_consume) {
    _command_text = _kept_command_text.assign(_command_text);
    this->_recv.Consume(_dispatch_consume);
    _dispatch_consume = 0;
  }
  // parquet needs a seekable file (footer at EOF); it cannot be read from a
  // non-seekable STDIN pipe. Reject here -- before CopyInResponse -- so the
  // client gets a clear error instead of a deep filesystem failure mid-COPY.
  if (format == CopyFormat::Parquet) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("COPY FROM STDIN (FORMAT parquet) is not supported: "
              "parquet requires a regular file"));
  }
  if (format == CopyFormat::Arrow) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("COPY FROM STDIN (FORMAT arrow) is not supported: the Arrow "
              "file format requires a regular file; use FORMAT arrows"));
  }
  _connection_ctx->copy_stdin_open_count.store(0, std::memory_order_relaxed);
  // CopyInResponse's column count: the explicit COPY column list, else the
  // target table's column count (PG sends natts + one per-column format code).
  auto& copy = irs::utils::downCast<duckdb::CopyStatement>(*statement);
  auto compression = sdb::connector::BindCopyFromStdin(
    *_connection_ctx, copy,
    IsNativeCopyFormat(format) ? std::optional{NativeCopyFormat(format)}
                               : std::nullopt);
  auto& copy_info = *copy.info;
  const auto copy_columns =
    copy_info.select_list.empty()
      ? FindCopiedTable(*_connection_ctx, copy_info).columns
      : copy_info.select_list.size();
  CheckCopyColumns(copy_columns);
  const auto window = duckdb::TaskScheduler::QueryThreads(*_conn->context) *
                      irs::pg::kCopyStreamBatchesPerThread;
  this->_recv_chunks.Resize(window);
  if (!_feeder_task) {
    _feeder_task = std::make_shared<CpuResumer>(irs::Runtime::Get().Scheduler(),
                                                this->_task->Account());
  }
  irs::pg::CopyInBatches batches{window};
  batches.OnWake([task = _feeder_task] { task->RequestRun(); });
  batches.UsePool(&this->_recv_chunks);
  _connection_ctx->SetSideChannel(&batches);
  std::optional<irs::pg::CopyInStreamOffer> stream;
  stream.emplace(*_connection_ctx, copy_info.file_path, batches, window);
  this->SetReadSize(kCopyReadBlock, kCopyChunkBytes);
  WriteCopyInResponse(this->_send, IsBinaryWireFormat(format), copy_columns);
  co_await this->Flush();
  _feeder_done.store(false, std::memory_order_relaxed);
  this->SetReader(_feeder_task.get());
  auto feeder = RunCopyInFeeder(batches, format, std::move(compression));
  _feeder_task->Start();

  // The feeder join below is an async park (co_await), so the cleanup that must
  // run on every exit cannot live in a destructor (no RAII guard /
  // absl::Cleanup here). Stash any error, run the async join, then re-propagate
  // to the command-loop boundary -- this is the reason for the exception_ptr,
  // not laziness.
  std::exception_ptr error;
  std::unique_ptr<duckdb::QueryResult> result;
  try {
    // COPY prepare now is defer to execution.
    auto wire = MakeWireContext({});
    ClosingPending pending;
    result =
      co_await DriveStatementToResult(std::move(statement), pending, wire);
  } catch (...) {
    error = std::current_exception();
  }
  stream.reset();
  // Always join the feeder before the queue (a local) is destroyed; after
  // Abort it only drains the client's remaining CopyData.
  batches.Abort();
  _feeder_task->RequestRun();
  while (!_feeder_done.load(std::memory_order_acquire)) {
    co_await this->Park();
  }
  this->SetReader(nullptr);
  this->SetReadSize(kReadBlock, 0);
  this->_recv_chunks.Resize(0);
  _connection_ctx->SetSideChannel<irs::pg::CopyInBatches>(nullptr);
  if (error) {
    std::rethrow_exception(error);
  }
  WriteCommandTag(kCopyTag, *result);
  co_return {};
}

// COPY ... TO STDOUT (FORMAT binary|text): runs the COPY's inner query through
// the SAME wire collector SELECT uses (parallel + zero-copy + SELECT ordering),
// but with the collector framing rows as PGCOPY/PG-text CopyData instead of
// DataRow. The session brackets the stream: CopyOutResponse before PendingQuery
// (arming hands the _send producer role to the direct-mode sink, and workers
// may run it inside PendingQuery -- so it must already be committed), the
// trailer (binary only) + CopyDone + the COPY-N tag after the drive.
yaclib::Task<> PgWireSession::RunCopyToStdout(
  std::unique_ptr<duckdb::SQLStatement> statement, CopyFormat format) {
  const bool binary = format == CopyFormat::Binary;
  auto& info = *irs::utils::downCast<duckdb::CopyStatement>(*statement).info;
  const auto bound_info =
    sdb::connector::BindCopyOptions(*_connection_ctx, info);
  const auto options = duckdb::ParseCopyFormatOptions(
    NativeCopyFormat(format), false, bound_info->options);
  duckdb::CheckCopyFormatOptions(options, false);
  auto query = std::make_unique<duckdb::SelectStatement>(info.TakeSource());
  query->query = std::move(statement->query);
  auto prepared = PrepareInternal(std::move(query));
  StagePendingCopyProgress(*_connection_ctx, *statement);

  std::vector<irs::pg::VarFormat> formats{irs::pg::VarFormat::Binary};
  if (!binary) {
    formats = sdb::connector::CopyFieldFormats(options, prepared->GetNames());
  }

  // CopyOutResponse before arming/PendingQuery (see comment above).
  WriteCopyOutResponse(this->_send, binary, prepared->ColumnCount());

  auto wire = MakeWireContext(formats);
  wire->row_encoding = binary ? RowEncoding::CopyBinary : RowEncoding::CopyText;
  wire->copy_binary_header = binary;
  wire->duckdb_rendering =
    !binary && options.rendering == duckdb::ValueRendering::NATIVE;
  if (!binary) {
    sdb::connector::SetCopyFormat(wire->proto, options,
                                  prepared->ColumnCount());
    if (options.header) {
      WriteCopyHeader(this->_send, prepared->GetNames(), wire->proto, options);
    }
  }
  std::vector<duckdb::Value> params;
  ClosingPending pending;
  co_await DriveToResult(*prepared, params, pending, wire);

  // Binary: trailer (int16 -1 CopyData frame). Both: CopyDone closes the
  // stream, then the COPY N tag (postgres reports COPY, not SELECT, for COPY TO
  // STDOUT).
  if (binary) {
    WriteCopyBinaryFooter(this->_send, wire->copy_binary_header);
  }
  WriteCopyDone(this->_send);
  WriteCommandComplete(this->_send, kCopyTag,
                       wire->rows.load(std::memory_order_relaxed));
  co_return {};
}

yaclib::Task<> PgWireSession::RunCopyToStdoutViaFormat(
  std::unique_ptr<duckdb::SQLStatement> statement, CopyFormat format) {
  auto probe = statement->Copy();
  auto prepared = PrepareInternal(std::move(statement));
  const auto query = PrepareInternal(std::make_unique<duckdb::SelectStatement>(
    irs::utils::downCast<duckdb::CopyStatement>(*probe).info->TakeSource()));

  WriteCopyOutResponse(this->_send, IsBinaryWireFormat(format),
                       query->ColumnCount());
  CopyDataOutput output{*this};
  _connection_ctx->SetSideChannel<sdb::connector::CopyOutput>(&output);
  absl::Cleanup detach = [this] {
    _connection_ctx->SetSideChannel<sdb::connector::CopyOutput>(nullptr);
  };
  std::vector<duckdb::Value> params;
  ClosingPending pending;
  auto result = co_await DriveToResult(*prepared, params, pending, nullptr);
  WriteCopyDone(this->_send);
  WriteCommandTag(kCopyTag, *result);
  co_return {};
}

yaclib::Future<> PgWireSession::RunCopyInFeeder(
  irs::pg::CopyInBatches& batches, CopyFormat format,
  duckdb::FileCompressionType compression) {
  const auto pin = this->Pin();
  co_await _feeder_task->Park();
  absl::Cleanup done_guard = [this] {
    _feeder_task->FinishAndWake(_task, _feeder_done);
  };
  // Only the PG text format has the "\." end-of-data marker to scan for; binary
  // and csv stream straight through.
  const bool is_text = format == CopyFormat::Text;
  bool closed = false;
  const auto fail = [&](int code, auto&&... msg) {
    closed = true;
    batches.Fail(irs::MakeSqlError(SQL_ERROR_DATA(
      ERR_CODE(code), ERR_MSG(std::forward<decltype(msg)>(msg)...))));
  };
  absl::Cleanup close_guard = [&] {
    if (!closed) {
      fail(ERRCODE_CONNECTION_EXCEPTION,
           "unexpected EOF during COPY from stdin");
      this->Stop();
    }
  };
  duckdb::CopyEndMarkerScanner scanner;
  irs::pg::CopyBatchBuilder builder{irs::pg::CopyBatchFormat::Raw,
                                    irs::pg::kCopyBatchBytes};
  bool eod = false;
  bool failed = false;
  message::Chain retained;
  if (compression.IsUncompressed()) {
    this->_recv.RetainConsumed(&retained);
  }
  absl::Cleanup release_guard = [&] {
    this->_recv.RetainConsumed(nullptr);
    batches.Release(std::move(retained));
  };
  duckdb::FileStreamDecoder decoder("STDIN");
  const auto feeding = [&] {
    return (!eod || decoder.IsCompressed()) && !failed && !batches.Aborted();
  };
  const auto guarded = [&](auto&& step) {
    try {
      step();
    } catch (...) {
      failed = true;
      closed = true;
      batches.Fail(std::current_exception());
    }
  };
  guarded([&] {
    decoder.Start(compression,
                  duckdb::FileSystem::GetFileSystem(*_connection_ctx));
  });
  const auto publish = [&] -> yaclib::Task<> {
    if (!feeding()) {
      batches.Release(std::exchange(retained, {}));
      co_return {};
    }
    if (!builder.HasRows()) {
      co_return {};
    }
    while (batches.NeedSpace()) {
      co_await _feeder_task->Park();
    }
    batches.Push(builder.Take(), std::exchange(retained, {}));
    co_return {};
  };
  const auto emit = [&](std::string_view bytes, bool stable) {
    if (eod) {
      return;
    }
    if (is_text) {
      const auto scanned = scanner.Scan(bytes);
      builder.Feed(scanned.carry, false);
      builder.Feed(scanned.data, stable);
    } else {
      builder.Feed(bytes, stable);
    }
  };
  const auto decode = [&](std::string_view bytes) -> yaclib::Task<> {
    while (decoder.HasInput(bytes) && feeding()) {
      guarded([&] {
        auto output = builder.Writable();
        const auto count = decoder.Decode(bytes, output);
        if (count && !eod) {
          builder.Advance(count);
          emit({output.data(), count}, true);
        }
      });
      if (builder.Ready()) {
        co_await publish();
      }
      if (duckdb::TaskScheduler::ShouldYield()) {
        co_await _feeder_task->Yield();
      }
    }
    co_return {};
  };
  const auto wait_for = [&](auto ready) -> yaclib::Task<bool> {
    do {
      if (this->Ending()) {
        fail(ERRCODE_CONNECTION_EXCEPTION,
             "unexpected EOF during COPY from stdin");
        co_return false;
      }
      if (!feeding() || batches.Starving()) {
        co_await publish();
      }
      if (!this->PullInput()) {
        co_await _feeder_task->Park();
      }
    } while (!ready());
    co_return true;
  };
  const auto readable = [&] { return this->_recv.Readable(); };
  std::optional<irs::pg::FrameHead> head;
  const auto framed = [&] {
    head = _frames.Peek(FrameKind::Typed);
    return static_cast<bool>(head);
  };
  for (;;) {
    if (!framed() && !co_await wait_for(framed)) {
      co_return {};
    }
    const char type = head->type;
    if (head->length < irs::pg::kInt32) {
      fail(ERRCODE_PROTOCOL_VIOLATION, "invalid COPY message length");
      co_return {};
    }
    this->_recv.Consume(irs::pg::kFrameHeader);
    uint64_t body = head->length - irs::pg::kInt32;

    if (type == PQ_MSG_COPY_DATA) {
      if (body > kExpectMin) {
        this->ExpectMessageEnd(this->_recv.TotalConsumed() + body);
      }
      SDB_IF_FAILURE("copy_feeder_throw") {
        THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
      }
      while (body > 0) {
        if (!readable() && !co_await wait_for(readable)) {
          co_return {};
        }
        const std::string_view chunk = this->_recv.Front();
        const auto take = std::min<uint64_t>(body, chunk.size());
        if (feeding()) {
          auto piece = chunk.substr(0, take);
          guarded([&] {
            if (decoder.Detecting()) {
              auto prefix = decoder.Probe(piece);
              if (!decoder.Detecting() && !decoder.IsCompressed()) {
                this->_recv.RetainConsumed(&retained);
                if (!prefix.empty()) {
                  emit(prefix, false);
                }
              }
            }
            if (!decoder.IsCompressed() && !piece.empty()) {
              emit(piece, true);
            }
          });
          if (decoder.IsCompressed()) {
            co_await decode(piece);
          }
          if (is_text && scanner.Ended() && !eod && feeding()) {
            guarded([&] { builder.Finish(); });
            co_await publish();
            eod = true;
          }
        }
        this->_recv.Consume(take);
        body -= take;
        if (builder.Ready() || !feeding()) {
          co_await publish();
        }
      }
    } else if (type == PQ_MSG_COPY_DONE) {
      if (feeding()) {
        guarded([&] {
          if (auto tail = decoder.Finish(); !tail.empty()) {
            emit(tail, false);
          }
          if (is_text && !eod) {
            builder.Feed(scanner.Finish(), false);
          }
          if (!eod) {
            builder.Finish();
          }
        });
        co_await publish();
      }
      if (!failed && !batches.Aborted()) {
        batches.Finish();
      }
      closed = true;
      co_return {};
    } else if (type == PQ_MSG_COPY_FAIL) {
      std::string detail;
      detail.reserve(body);
      while (detail.size() < body) {
        if (!readable() && !co_await wait_for(readable)) {
          co_return {};
        }
        const std::string_view chunk = this->_recv.Front();
        const auto take =
          std::min<uint64_t>(body - detail.size(), chunk.size());
        detail.append(chunk.data(), take);
        this->_recv.Consume(take);
      }
      fail(ERRCODE_QUERY_CANCELED, "COPY from stdin failed: ",
           std::string_view{detail}.substr(0, detail.find('\0')));
      co_return {};
    } else if (type != PQ_MSG_FLUSH && type != PQ_MSG_SYNC) {
      while (body > 0) {
        if (!readable() && !co_await wait_for(readable)) {
          co_return {};
        }
        const auto take = std::min<uint64_t>(body, this->_recv.Front().size());
        this->_recv.Consume(take);
        body -= take;
      }
      fail(ERRCODE_PROTOCOL_VIOLATION,
           "unexpected message during COPY from stdin");
      co_return {};
    }
  }
}

auto PgWireSession::ReadParse(std::string_view payload) -> ParseRequest {
  const auto name_end = payload.find('\0');
  const auto query_end = name_end == std::string_view::npos
                           ? std::string_view::npos
                           : payload.find('\0', name_end + 1);
  if (query_end == std::string_view::npos ||
      payload.size() - query_end - 1 < sizeof(uint16_t)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed Parse message"));
  }
  ParseRequest request{
    .name = payload.substr(0, name_end),
    .query = payload.substr(name_end + 1, query_end - name_end - 1),
  };
  _command_text = request.query;
  payload.remove_prefix(query_end + 1);
  const auto num_params = absl::big_endian::Load16(payload.data());
  payload.remove_prefix(sizeof(uint16_t));
  if (payload.size() < num_params * sizeof(int32_t)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed Parse message"));
  }

  request.param_oids.reserve(num_params);
  for (uint16_t i = 0; i < num_params; ++i) {
    request.param_oids.push_back(absl::big_endian::Load32(payload.data()));
    payload.remove_prefix(sizeof(uint32_t));
  }

  if (request.name.empty()) {
    // PG drops the prior unnamed statement before parsing, so a failed re-Parse
    // leaves no usable unnamed statement; a portal already bound from the prior
    // one keeps its own plan (it copied the StatementPtr at Bind).
    _proto.statements.Drop({});
  }
  try {
    duckdb::ParseIterator parser{*_conn->context, request.query};
    if (parser.Peek()) {
      request.statement = parser.GetStatement();
      if (parser.Peek()) {
        ConnectionContext::ThrowSeveralStatements();
      }
      RequireNotAborted(request.statement.get());
    }
  } catch (...) {
    _connection_ctx->ReportQuery(request.query);
    throw;
  }
  return request;
}

void PgWireSession::HandleParse(ParseRequest request) {
  const auto statement_name = request.name;
  const auto query = request.query;
  auto& parsed = request.statement;
  auto& param_oids = request.param_oids;
  StatementPtr* slot = &_proto.statements.Anon();
  // Named statements are stored only after a successful parse: a syntax
  // error must win over "already exists" and must not define the name.
  if (!statement_name.empty()) {
    DropForgotten(statement_name);
    if (_conn->context->prepared_statements.contains(statement_name)) {
      _connection_ctx->ReportQuery(query);
      ConnectionContext::ThrowPreparedExists(statement_name);
    }
    slot = &_proto.statements.Create(statement_name);
  }
  Statement& statement = **slot;
  if (!simdutf::validate_ascii(query.data(), query.size())) {
    statement.SetErrorText(query);
  }
  if (!parsed || MovesCursor(*parsed) ||
      ClassifyCopy(*parsed).dir != CopyDir::None) {
    if (!statement_name.empty()) {
      statement.SetEntry(_conn->context->RegisterPreparedStatement(
        duckdb::Identifier{statement_name},
        std::make_unique<ProtocolStatement>(query)));
    }
    if (!parsed) {
      statement.MakeEmpty();
    } else if (MovesCursor(*parsed)) {
      statement.SetCursor(std::move(parsed));
    } else {
      statement.SetCopy(std::move(parsed));
    }
    WriteEmptyFrame(this->_send, PQ_MSG_PARSE_COMPLETE);
    return;
  }
  absl::Cleanup undefine = [&] { _proto.statements.Undefine(statement_name); };
  if (parsed->type == duckdb::StatementType::DECLARE_CURSOR_STATEMENT) {
    statement.SetDeclares(TakeDeclaration(parsed));
  }
  statement.SetTag(sdb::pg::BuildCommandTag(*parsed, *_conn->context));
  Session().OpenImplicitBlock();
  TypesByName type_hints;
  for (size_t i = 0; i < param_oids.size(); ++i) {
    const auto oid = param_oids[i];
    if (oid == 0 || oid == irs::pg::kUnknown) {
      continue;
    }
    const auto number = absl::StrCat(i + 1);
    parsed->named_param_map.try_emplace(number, i + 1);
    if (!IsNumericOid(oid)) {
      type_hints.emplace(number, sdb::pg::Oid2Type(oid, *_connection_ctx));
    }
  }
  const duckdb::Identifier alias{statement_name};
  auto prepared = _conn->Prepare(std::move(parsed),
                                 type_hints.empty() ? nullptr : &type_hints,
                                 statement_name.empty() ? nullptr : &alias);
  prepared->ThrowIfError();
  statement.SetPrepared(std::move(prepared));
  statement.SetTypeHints(std::move(type_hints));
  statement.SetParamOids(std::move(param_oids));
  if (!statement_name.empty()) {
    statement.SetEntry(_conn->context->prepared_statements.at(statement_name));
  }
  std::move(undefine).Cancel();
  WriteEmptyFrame(this->_send, PQ_MSG_PARSE_COMPLETE);
}

BindInfo PgWireSession::ParseBindVars(std::string_view cursor,
                                      const Statement& stmt,
                                      std::string_view statement_name,
                                      std::string_view portal_name) {
  const auto* prepared = stmt.Plan().get();
  const auto input_formats = ParseBindFormats(cursor);
  if (cursor.size() < sizeof(uint16_t)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed Bind message"));
  }
  const auto params = absl::big_endian::Load16(cursor.data());
  cursor.remove_prefix(sizeof(uint16_t));
  // PG rejects a Bind whose parameter count differs from the prepared
  // statement's at Bind time (before BindComplete), not later at Execute.
  if (const auto required =
        prepared ? prepared->GetNamedParameterMap().size() : 0;
      params != required) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("bind message supplies ", params,
                            " parameters, but prepared statement \"",
                            statement_name, "\" requires ", required));
  }
  if (input_formats.size() > 1 && input_formats.size() != params) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("bind message has ", input_formats.size(),
                            " parameter formats but ", params, " parameters"));
  }

  std::vector<duckdb::Value> values;
  values.reserve(params);
  irs::pg::DeserializeContext dctx;
  irs::pg::FillDeserializeContext(*_connection_ctx, dctx);
  for (uint16_t i = 0; i < params; ++i) {
    if (cursor.size() < sizeof(int32_t)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                      ERR_MSG("malformed Bind message"));
    }
    const auto length =
      static_cast<int32_t>(absl::big_endian::Load32(cursor.data()));
    cursor.remove_prefix(sizeof(int32_t));
    if (length == -1) {
      values.emplace_back();
      continue;
    }
    if (length < 0 || cursor.size() < static_cast<size_t>(length)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                      ERR_MSG("invalid parameter length: ", length));
    }
    const auto format = FormatFor(input_formats, i);
    auto type = ResolveExpectedType(*prepared, stmt.TypeHints(), i);
    const auto field = cursor.substr(0, length);
    duckdb::Value out;
    bool decoded = false;
    std::exception_ptr error;
    dctx.failure = {};
    if (format == irs::pg::VarFormat::Text &&
        !simdutf::validate_utf8_text(field.data(), field.size())) {
      error = irs::pg::InvalidUtf8Error(field);
    } else {
      decoded = irs::pg::TryDecodeInput(
        [&] {
          if (IsDeclaredNumeric(stmt, i) &&
              !irs::pg::DeclaredNumericType(
                field, format, stmt.ParamOids()[i] == irs::pg::kNumericArray,
                type)) {
            return false;
          }
          irs::pg::ValueSink sink{type, out};
          return irs::pg::GetDeserialization<irs::pg::ValueSink>(type, format)(
            dctx, field, sink);
        },
        &error);
    }
    if (!decoded && !error) {
      error =
        format == irs::pg::VarFormat::Binary
          ? irs::MakeSqlError(SQL_ERROR_DATA(
              ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
              ERR_MSG("incorrect binary data format in bind parameter ",
                      i + 1)))
          : irs::pg::InputError(*_connection_ctx, type, field, dctx.failure);
    }
    if (error) {
      irs::pg::ThrowInContext(
        error, portal_name.empty()
                 ? absl::StrCat("unnamed portal parameter $", i + 1, " = '...'")
                 : absl::StrCat("portal \"", portal_name, "\" parameter $",
                                i + 1, " = '...'"));
    }
    values.emplace_back(std::move(out));
    cursor.remove_prefix(length);
  }
  auto output_formats = ParseBindFormats(cursor);
  if (const auto columns = prepared ? prepared->GetTypes().size() : 0;
      prepared && output_formats.size() > 1 &&
      output_formats.size() != columns) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
      ERR_MSG("bind message has ", output_formats.size(),
              " result formats but query has ", columns, " columns"));
  }
  return BindInfo{std::move(output_formats), std::move(values)};
}

void PgWireSession::RevalidatePlan(Statement& stmt) {
  if (stmt.GetKind() != Statement::Kind::Prepared) {
    return;
  }
  const auto& entry = stmt.Entry();
  if (entry && stmt.Plan() && stmt.Plan()->Plan() != entry->plan.get()) {
    stmt.SetPrepared(_conn->context->HandleOf(entry));
  }
  if (stmt.Plan() && stmt.Plan()->IsCurrent()) {
    return;
  }
  const auto& source = stmt.Source();
  stmt.ReleaseUnusedPlan();
  auto prepared = [&] {
    const auto internal = _connection_ctx->InternalStatements();
    const auto* hints = stmt.TypeHints().empty() ? nullptr : &stmt.TypeHints();
    return entry ? _conn->context->Replan(entry, source.Copy(), hints)
                 : _conn->Prepare(source.Copy(), hints);
  }();
  prepared->ThrowIfError();
  stmt.SetPrepared(std::move(prepared));
  stmt.SetTag(sdb::pg::BuildCommandTag(source, *_conn->context));
}

void PgWireSession::DropForgotten(std::string_view name) {
  auto& named = _proto.statements.Named();
  if (const auto it = named.find(name);
      it != named.end() && IsForgotten(name, *it->second)) {
    named.erase(it);
  }
}

void PgWireSession::ReleaseForgotten() {
  absl::erase_if(_proto.statements.Named(), [&](const auto& named) {
    return IsForgotten(named.first, *named.second);
  });
  absl::erase_if(_proto.portals.Named(), [](const auto& named) {
    const auto& cursor = named.second.cursor;
    return cursor && cursor->IsForgotten();
  });
}

StatementPtr& PgWireSession::FindStatement(std::string_view name) {
  DropForgotten(name);
  if (auto* known = _proto.statements.Find(name)) {
    return *known;
  }
  const auto& statements = _conn->context->prepared_statements;
  const auto sql = statements.find(name);
  if (sql == statements.end()) {
    return _proto.statements.FindOrThrow(name);
  }
  const auto entry = sql->second;
  auto& slot = _proto.statements.Create(name);
  slot->SetTag(
    sdb::pg::BuildCommandTag(*entry->plan->unbound_statement, *_conn->context));
  slot->SetPrepared(_conn->context->HandleOf(entry));
  slot->SetTypeHints(entry->plan->parameter_type_hints);
  slot->SetEntry(entry);
  return slot;
}

void PgWireSession::HandleBind(std::string_view payload) {
  const auto portal_end = payload.find('\0');
  const auto statement_end = portal_end == std::string_view::npos
                               ? std::string_view::npos
                               : payload.find('\0', portal_end + 1);
  if (statement_end == std::string_view::npos) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed Bind message"));
  }
  const std::string_view portal_name = payload.substr(0, portal_end);
  const std::string_view statement_name =
    payload.substr(portal_end + 1, statement_end - portal_end - 1);
  payload.remove_prefix(statement_end + 1);

  auto& slot = FindStatement(statement_name);
  auto& statement = *slot;
  if (!statement.Bound()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_SQL_STATEMENT_NAME),
                    ERR_MSG("unnamed prepared statement does not exist"));
  }
  _command_statement = &statement;
  try {
    RequireNotAborted(statement.Unbound());

    // The portal this Bind replaces goes first, as in PG (exec_bind_message
    // creates the portal, dropping the one it supersedes, before it plans): the
    // replaced portal is the last holder of the plan a re-plan below wants to
    // release. A Bind that then fails leaves no portal behind.
    Portal& portal = _proto.portals.Create(portal_name);
    bool bound = false;
    absl::Cleanup drop_on_error = [&] {
      if (!bound) {
        _proto.portals.Drop(portal_name);
      }
    };
    portal.stmt = slot;  // co-own the statement
    if (statement.GetKind() == Statement::Kind::Prepared) {
      Session().OpenImplicitBlock();
      RevalidatePlan(statement);
      portal.bind_info =
        ParseBindVars(payload, statement, statement_name, portal_name);
    } else if (statement.GetKind() == Statement::Kind::Cursor) {
      portal.bind_info =
        ParseBindVars(payload, statement, statement_name, portal_name);
    }
    portal.plan = statement.Plan();
    portal.bound_after_abort = Session().Aborted();
    bound = true;
  } catch (...) {
    _connection_ctx->ReportQuery(statement.Text());
    throw;
  }

  WriteEmptyFrame(this->_send, PQ_MSG_BIND_COMPLETE);
}

void PgWireSession::DescribeStatement(Statement& stmt) {
  switch (stmt.GetKind()) {
    case Statement::Kind::Unbound:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_SQL_STATEMENT_NAME),
                      ERR_MSG("unnamed prepared statement does not exist"));
    case Statement::Kind::Empty:
    case Statement::Kind::Copy:
      WriteParameterDescription(this->_send, {});
      WriteEmptyFrame(this->_send, PQ_MSG_NO_DATA);
      return;
    case Statement::Kind::Cursor:
      WriteParameterDescription(this->_send, {});
      DescribeFetch(*stmt.Unbound(), {});
      return;
    case Statement::Kind::Prepared:
      break;
  }
  // Describe what the next Bind would run, not what the last one did.
  Session().OpenImplicitBlock();
  RevalidatePlan(stmt);
  const auto plan = ResolvePlan(stmt, stmt.Plan(), {});
  auto& prepared = *plan;
  const auto return_type = prepared.GetStatementProperties().return_type;
  // A data-returning Describe can't run in an aborted block (RowDescription
  // would touch the catalog); PG rejects it BEFORE sending anything -- no
  // ParameterDescription. A non-data statement stays describable.
  if (return_type == duckdb::StatementReturnType::QUERY_RESULT) {
    RequireNotAborted(nullptr);
    irs::pg::CheckColumnCount(prepared.ColumnCount());
  }
  stmt.MarkDescribed(*prepared.Plan());
  const auto param_count = prepared.GetNamedParameterMap().size();
  const auto& client_oids = stmt.ParamOids();
  std::vector<uint64_t> oids;
  oids.reserve(param_count);
  for (size_t i = 0; i < param_count; ++i) {
    if (i < client_oids.size() && client_oids[i] != 0) {
      oids.emplace_back(client_oids[i]);
      continue;
    }
    oids.emplace_back(
      irs::pg::Type2Oid(ResolveExpectedType(prepared, stmt.TypeHints(), i)));
  }
  WriteParameterDescription(this->_send, oids);

  if (stmt.Declares() ||
      return_type != duckdb::StatementReturnType::QUERY_RESULT) {
    WriteEmptyFrame(this->_send, PQ_MSG_NO_DATA);
    return;
  }
  WriteRowDescription(this->_send, prepared.GetTypes(), prepared.GetNames(),
                      prepared.GetOrigins(), {});
}

void PgWireSession::DescribePortal(Portal& portal) {
  // The empty query and a deferred COPY return no rows; only a Prepared portal
  // has a RowDescription. (HandleDescribe already rejected an unbound portal.)
  if (const auto& cursor = portal.cursor) {
    WriteRowDescription(this->_send, cursor->types, cursor->names,
                        cursor->origins, portal.bind_info.output_formats);
    return;
  }
  if (portal.stmt->GetKind() == Statement::Kind::Cursor) {
    DescribeFetch(*portal.stmt->Unbound(), portal.bind_info.output_formats);
    return;
  }
  if (portal.stmt->GetKind() != Statement::Kind::Prepared ||
      portal.stmt->Declares()) {
    WriteEmptyFrame(this->_send, PQ_MSG_NO_DATA);
    return;
  }
  Session().OpenImplicitBlock();
  auto shape = portal.exec.pending
                 ? _connection_ctx->StatementOf(*portal.exec.pending)
                 : nullptr;
  if (!shape) {
    shape =
      ResolvePlan(*portal.stmt, portal.plan, portal.bind_info.param_values)
        ->Describe(portal.bind_info.param_values);
  }
  if (shape->properties.return_type !=
      duckdb::StatementReturnType::QUERY_RESULT) {
    WriteEmptyFrame(this->_send, PQ_MSG_NO_DATA);
    return;
  }
  RequireNotAborted(nullptr);
  // The client now knows this portal's shape, so rows from this plan are no
  // longer ones it would decode against a descriptor it never saw.
  portal.stmt->MarkDescribed(*shape);
  WriteRowDescription(this->_send, shape->types, shape->names, shape->origins,
                      portal.bind_info.output_formats);
}

PlanPtr PgWireSession::ResolvePlan(Statement& stmt, const PlanPtr& plan,
                                   std::span<const duckdb::Value> values) {
  if (!plan || IsTransaction(stmt.Unbound()) ||
      (plan->GetStatementProperties().bound_all_parameters &&
       !DeclaredNumericRetyped(*plan, stmt, values))) {
    return plan;
  }
  auto hints = stmt.TypeHints();
  const auto param_count = plan->GetNamedParameterMap().size();
  for (size_t i = 0; i < param_count; ++i) {
    hints.try_emplace(absl::AlphaNum(i + 1).Piece(),
                      IsDeclaredNumeric(stmt, i)
                        ? DeclaredNumericParamType(*plan, stmt, i, values)
                        : ResolveExpectedType(*plan, stmt.TypeHints(), i));
  }
  if (auto cached = stmt.Resolution(plan, hints)) {
    return cached;
  }
  auto resolved = [&] {
    const auto internal = _connection_ctx->InternalStatements();
    return _conn->context->PrepareCustomPlan(stmt.Entry(), stmt.Source().Copy(),
                                             &hints);
  }();
  if (resolved->HasError()) {
    if (resolved->GetErrorObject().errcode == ERRCODE_QUERY_CANCELED) {
      resolved->ThrowIfError();
    }
    return plan;
  }
  PlanPtr result{std::move(resolved)};
  if (plan == stmt.Plan()) {
    stmt.SetResolution(std::move(hints), result);
  }
  return result;
}

std::unique_ptr<duckdb::PreparedStatement> PgWireSession::PrepareInternal(
  std::unique_ptr<duckdb::SQLStatement> statement) {
  const auto internal = _connection_ctx->InternalStatements();
  auto prepared = _conn->Prepare(std::move(statement));
  prepared->ThrowIfError();
  return prepared;
}

void PgWireSession::HandleDescribe(std::string_view payload) {
  const auto name_end =
    payload.size() < 2 ? std::string_view::npos : payload.find('\0', 1);
  if (name_end == std::string_view::npos || name_end + 1 != payload.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed Describe message"));
  }
  const char what = payload.front();
  const std::string_view name = payload.substr(1, name_end - 1);
  if (what == 'S') {
    auto& statement = *FindStatement(name);
    _command_statement = &statement;
    DescribeStatement(statement);
  } else if (what == 'P') {
    // Find (not FindOrThrow): the anon slot always exists but an unbound anon
    // portal (no stmt) is "does not exist" too, so both misses share one throw.
    Portal* portal = _proto.portals.Find(name);
    if (!portal || !portal->stmt) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_CURSOR_NAME),
                      ERR_MSG("portal \"", name, "\" does not exist"));
    }
    _command_statement = portal->stmt.get();
    DescribePortal(*portal);
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("invalid Describe target"));
  }
}

yaclib::Task<> PgWireSession::HandleExecute(std::string_view payload) {
  const auto name_end = payload.find('\0');
  if (name_end == std::string_view::npos ||
      payload.size() < name_end + 1 + sizeof(int32_t)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed Execute message"));
  }
  const std::string_view portal_name = payload.substr(0, name_end);
  const auto requested_rows = static_cast<int32_t>(
    absl::big_endian::Load32(payload.data() + name_end + 1));
  // Postgres treats max_rows <= 0 as "fetch all" -> the unpaged fast path.
  const uint64_t max_rows =
    requested_rows > 0 ? static_cast<uint64_t>(requested_rows) : 0;

  auto& portal = _proto.portals.FindOrThrow(portal_name);
  if (!portal.stmt) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_CURSOR_NAME),
                    ERR_MSG("portal \"", portal_name, "\" does not exist"));
  }
  _command_statement = portal.stmt.get();
  const auto kind = portal.stmt->GetKind();
  if (Session().Aborted() && kind != Statement::Kind::Empty &&
      !portal.bound_after_abort) {
    _connection_ctx->ReportQuery(portal.stmt->Text());
    ConnectionContext::ThrowAborted();
  }
  if (portal.exec.state == PortalState::Done) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    ERR_MSG("portal \"", portal_name, "\" cannot be run"));
  }
  if (kind == Statement::Kind::Empty) {
    portal.stmt->CountExecution(false);
    WriteEmptyFrame(this->_send, PQ_MSG_EMPTY_QUERY_RESPONSE);
    co_return {};
  }
  const auto* statement = portal.stmt->Unbound();
  const bool transaction = IsTransaction(statement);
  Session().OpenImplicitBlock();
  std::optional<irs::pg::SqlErrorData> not_held;
  if (IsCommit(statement) && !_connection_ctx->cursors.empty()) {
    not_held = co_await HoldCursors();
  }
  if (kind == Statement::Kind::Cursor || portal.stmt->Declares()) {
    portal.stmt->CountExecution(true);
    co_await ExecuteCursorStatement(portal, max_rows);
  } else if (kind == Statement::Kind::Copy) {
    portal.stmt->CountExecution(true);
    portal.exec.state = PortalState::Done;
    co_await RunCopy(statement->Copy(), ClassifyCopy(*statement));
  } else {
    if (portal.exec.state == PortalState::Unstarted) {
      PlanPortal(portal);
    }
    co_await ExecutePrepared(portal, max_rows);
  }
  if (!transaction) {
    Session().ContinueBlock();
  } else if (EndsBlock(statement)) {
    _proto.DropTxnPortals();
  }
  if (not_held) {
    irs::ThrowSqlError(std::move(*not_held));
  }
  co_return {};
}

yaclib::Task<> PgWireSession::RunCopy(
  std::unique_ptr<duckdb::SQLStatement> statement, CopyKind copy) {
  if (copy.dir == CopyDir::FromStdin) {
    // COPY FROM STDIN: RunCopyFromStdin brings the feeder live before the
    // sniff.
    co_await RunCopyFromStdin(std::move(statement));
  } else if (IsNativeCopyFormat(copy.format)) {
    // Inner query through the wire collector (parallel + PGCOPY/text
    // framing), instead of the single-threaded CopyFunction.
    co_await RunCopyToStdout(std::move(statement), copy.format);
  } else {
    // csv/json/parquet/...: DuckDB writes the bytes, the session frames.
    co_await RunCopyToStdoutViaFormat(std::move(statement), copy.format);
  }
  co_return {};
}

void PgWireSession::PlanPortal(Portal& portal) {
  // A statement can be Bound and Executed either side of a DDL of this
  // session's own, so the portal's plan is revalidated here too, not only at
  // Bind. Nothing to re-plan once the portal is driving: the pipeline is
  // already running against the plan it started with.
  RevalidatePlan(*portal.stmt);
  portal.plan = ResolvePlan(*portal.stmt, portal.stmt->Plan(),
                            portal.bind_info.param_values);
  if (!portal.stmt->DescribedShapeMatches(*portal.plan->Plan())) {
    // PG's plancache guard (fixed_result): a re-plan changed the row type
    // away from the one the client was last told, and it has not asked
    // again -- it would decode these rows against a descriptor that no
    // longer holds.
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cached plan must not change result type"));
  }
}

yaclib::Task<> PgWireSession::ExecutePrepared(Portal& portal,
                                              uint64_t max_rows) {
  auto& exec = portal.exec;
  auto& prepared = *portal.plan;
  const auto type = prepared.GetStatementType();
  const auto tag =
    Session().Aborted() ? TagOf(prepared.GetStatement()) : portal.stmt->Tag();

  // Plan + drive exactly once per portal (planning was deferred from Bind so
  // max_rows can pick the path); a re-Execute resumes the retained pipeline.
  if (exec.state == PortalState::Unstarted) {
    auto wire = MakeWireContext(portal.bind_info.output_formats);
    wire->described = portal.stmt->Described();
    wire->paged = max_rows != 0;
    wire->row_budget.store(max_rows, std::memory_order_relaxed);
    exec.pending = Submit(prepared, portal.bind_info.param_values, wire);
    exec.pending->ThrowIfError();
    if (!wire->engaged) {
      // DDL/DML/SET: materialize, write the command tag (affected-row count),
      // done in this Execute -- these never page.
      ThrowIfDriveFailed(*exec.pending,
                         co_await DriveQuery(*exec.pending, nullptr));
      WriteCommandTag(tag, *FinishDrive(exec.pending));
      exec.state = PortalState::Done;
      if (ForgetsStatements(type)) {
        ReleaseForgotten();
      }
      co_return {};
    }
    if (max_rows == 0) {
      // Full drain: rows flow executor -> _send via the wire collector; the
      // portal completes within this Execute.
      ThrowIfDriveFailed(*exec.pending,
                         co_await DriveQuery(*exec.pending, wire.get()));
      co_await FinishWireDrain(*wire);
      FinishDrive(exec.pending);
      exec.state = PortalState::Exhausted;
      WriteCommandComplete(this->_send, tag,
                           wire->rows.load(std::memory_order_relaxed));
      co_return {};
    }
    // Paged: the single Direct sink encodes into _send and suspends at the row
    // budget. The ctx + pending are retained per portal (exec) so an
    // interleaved portal cannot clobber them; a re-Execute raises the budget.
    exec.wire = std::move(wire);
    exec.state = PortalState::Paging;
  } else if (exec.state == PortalState::Paging) {
    _connection_ctx->ReportQuery(portal.stmt->Text());
    _conn->context->ResumeQuery(/*failure_keeps_block=*/false);
    // Re-Execute of a paged portal: raise the budget (max_rows==0 drains all).
    exec.wire->row_budget.store(
      max_rows == 0
        ? std::numeric_limits<uint64_t>::max()
        : exec.wire->row_budget.load(std::memory_order_relaxed) + max_rows,
      std::memory_order_relaxed);
  }

  // Re-Execute of a portal already drained by a previous Execute: don't fetch
  // -- just complete with 0 rows (postgres's atEnd path).
  if (exec.state == PortalState::Exhausted) {
    WriteCommandComplete(this->_send, tag, 0);
    co_return {};
  }

  const auto rows = co_await DrivePage(exec);
  if (exec.state == PortalState::Paging) {
    WriteEmptyFrame(this->_send, PQ_MSG_PORTAL_SUSPENDED);
  } else {
    WriteCommandComplete(this->_send, tag, rows);
  }
  co_return {};
}

// Drives the shared loop; the Direct sink stops it at the row budget. Bytes are
// already in _send (writer/Flush drains them). Returns the rows of this page
// alone; the portal is exhausted when it drained before the budget.
yaclib::Task<uint64_t> PgWireSession::DrivePage(PortalExecution& exec) {
  auto& wire = *exec.wire;
  const auto rows_before = wire.rows.load(std::memory_order_relaxed);
  const auto page_is_full = [&] {
    return wire.rows.load(std::memory_order_acquire) >=
           wire.row_budget.load(std::memory_order_relaxed);
  };
  if (exec.kept) {
    co_await SendKept(exec);
  } else {
    const auto status = co_await DriveQuery(*exec.pending, &wire);
    if (wire.rest || !page_is_full()) {
      ThrowIfDriveFailed(*exec.pending, status);
      FinishDrive(exec.pending);
      exec.pending.Reset();
    }
    if (wire.rest && page_is_full()) {
      exec.kept = std::make_unique<KeptRows>(*_conn->context, wire);
    }
  }
  if (!page_is_full()) {
    exec.kept.reset();
    exec.state = PortalState::Exhausted;
  }
  co_return wire.rows.load(std::memory_order_relaxed) - rows_before;
}

yaclib::Task<> PgWireSession::SendKept(PortalExecution& exec) {
  auto& wire = *exec.wire;
  const auto budget = wire.row_budget.load(std::memory_order_relaxed);
  auto sent = wire.rows.load(std::memory_order_relaxed);
  while (sent < budget && !this->Ending()) {
    _conn->context->InterruptCheck();
    const auto written = exec.kept->Write(*_conn->context, this->_send, sent,
                                          budget - sent, false);
    if (written == 0) {
      if (exec.pending) {
        exec.pending->ThrowIfError();
      }
      break;
    }
    sent += written;
    if (this->OverSendHighWater()) {
      co_await this->AwaitSendBelowHighWater();
    }
  }
  wire.rows.store(sent, std::memory_order_relaxed);
  co_return {};
}

bool PgWireSession::StartsAnother(char type, std::string_view payload) {
  const auto take = [&] {
    const auto end = std::min(payload.find('\0'), payload.size());
    const auto name = payload.substr(0, end);
    payload.remove_prefix(std::min(end + 1, payload.size()));
    return name;
  };
  const auto is_planned = [](const Statement& statement) {
    return statement.GetKind() == Statement::Kind::Prepared &&
           !IsTransaction(statement.Unbound());
  };
  const auto names_planned = [&](std::string_view name) {
    const auto* statement = _proto.statements.Find(name);
    return !statement || is_planned(**statement);
  };
  const auto unstarted = [&](std::string_view name) -> const Statement* {
    const auto* portal = _proto.portals.Find(name);
    return portal && portal->exec.state == PortalState::Unstarted
             ? portal->stmt.get()
             : nullptr;
  };
  switch (type) {
    case PQ_MSG_BIND:
      take();
      return names_planned(take());
    case PQ_MSG_DESCRIBE: {
      const bool of_portal = payload.starts_with('P');
      payload.remove_prefix(std::min<size_t>(1, payload.size()));
      if (!of_portal) {
        return names_planned(take());
      }
      const auto* statement = unstarted(take());
      return statement && is_planned(*statement);
    }
    case PQ_MSG_EXECUTE: {
      const auto* statement = unstarted(take());
      return statement && statement->GetKind() != Statement::Kind::Empty &&
             statement->GetKind() != Statement::Kind::Cursor &&
             !EndsBlock(statement->Unbound());
    }
    default:
      return false;
  }
}

yaclib::Task<> PgWireSession::LeaveSuspended() {
  if (IsSuspended(_proto.portals.Anon().exec)) {
    _proto.portals.Drop({});
    co_return {};
  }
  auto& named = _proto.portals.Named();
  const auto suspended = absl::c_find_if(
    named, [](const auto& portal) { return IsSuspended(portal.second.exec); });
  if (suspended == named.end()) {
    co_return {};
  }
  co_await KeepRest(suspended->second);
  co_return {};
}

yaclib::Task<> PgWireSession::KeepRest(Portal& portal) {
  auto& exec = portal.exec;
  _connection_ctx->ReportQuery(portal.stmt->Text());
  _conn->context->ResumeQuery(/*failure_keeps_block=*/true);
  exec.wire->rest = std::make_unique<duckdb::ColumnDataCollection>(
    *_conn->context, exec.pending->GetTypes());
  const auto status = co_await DriveQuery(*exec.pending, exec.wire.get());
  if (!exec.pending->HasError()) {
    ThrowIfDriveFailed(*exec.pending, status);
    FinishDrive(exec.pending);
    exec.pending.Reset();
  } else if (exec.pending->GetErrorObject().errcode == ERRCODE_QUERY_CANCELED) {
    exec.pending->ThrowIfError();
  }
  exec.kept = std::make_unique<KeptRows>(*_conn->context, *exec.wire);
  co_return {};
}

Portal& PgWireSession::CursorPortal(const duckdb::Identifier& name) {
  auto* portal = _proto.portals.Find(name);
  if (!portal || !portal->cursor) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_CURSOR_NAME),
                    ERR_MSG("cursor \"", name, "\" does not exist"));
  }
  return *portal;
}

void PgWireSession::OpenCursor(const StatementPtr& statement, PlanPtr plan,
                               std::vector<duckdb::Value> values) {
  const auto& declared = *statement->Declares();
  if (!declared.hold && !Session().InTransactionBlock()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION),
      ERR_MSG("DECLARE CURSOR can only be used in transaction blocks"));
  }
  if (_proto.portals.Find(declared.name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_CURSOR),
                    ERR_MSG("cursor \"", declared.name, "\" already exists"));
  }
  auto& portal = _proto.portals.Create(declared.name);
  absl::Cleanup drop = [&] { _proto.portals.Drop(declared.name); };
  portal.stmt = statement;
  portal.plan = std::move(plan);
  portal.bind_info.param_values = std::move(values);
  if (declared.binary) {
    portal.bind_info.output_formats = {irs::pg::VarFormat::Binary};
  }
  const auto shape = portal.plan->Describe(portal.bind_info.param_values);
  portal.cursor = std::make_unique<Cursor>(*_connection_ctx, declared,
                                           statement->Text(), *shape);
  auto& exec = portal.exec;
  exec.wire = MakeWireContext({});
  exec.wire->paged = true;
  exec.pending = Submit(*portal.plan, portal.bind_info.param_values, exec.wire);
  exec.pending->ThrowIfError();
  exec.state = PortalState::Paging;
  std::move(drop).Cancel();
}

void PgWireSession::CloseCursor(const duckdb::Identifier& name) {
  if (!name.empty()) {
    CursorPortal(name);
    _proto.portals.Drop(name);
    return;
  }
  absl::erase_if(_proto.portals.Named(), [](const auto& named) {
    return named.second.cursor != nullptr;
  });
}

void PgWireSession::DescribeFetch(const duckdb::SQLStatement& statement,
                                  std::span<const irs::pg::VarFormat> formats) {
  if (statement.type == duckdb::StatementType::FETCH_STATEMENT) {
    const auto& fetch = irs::utils::downCast<duckdb::FetchStatement>(statement);
    const auto* portal = _proto.portals.Find(fetch.cursor);
    if (!fetch.moves && portal && portal->cursor) {
      const auto& cursor = *portal->cursor;
      WriteRowDescription(this->_send, cursor.types, cursor.names,
                          cursor.origins, formats);
      return;
    }
  }
  WriteEmptyFrame(this->_send, PQ_MSG_NO_DATA);
}

yaclib::Task<> PgWireSession::RunCursorStatement(
  std::unique_ptr<duckdb::SQLStatement> statement) {
  const auto tag = TagOf(*statement);
  uint64_t rows = 0;
  if (statement->type == duckdb::StatementType::DECLARE_CURSOR_STATEMENT) {
    const auto declared = std::make_shared<Statement>();
    declared->SetDeclares(TakeDeclaration(statement));
    auto prepared = _conn->Prepare(std::move(statement));
    prepared->ThrowIfError();
    declared->SetPrepared(std::move(prepared));
    OpenCursor(declared, declared->Plan(), {});
  } else if (statement->type == duckdb::StatementType::FETCH_STATEMENT) {
    const auto& fetch =
      irs::utils::downCast<duckdb::FetchStatement>(*statement);
    const std::vector<irs::pg::VarFormat> formats =
      CursorPortal(fetch.cursor).bind_info.output_formats;
    rows = co_await Fetch(fetch, formats, true);
  } else {
    CloseCursor(
      irs::utils::downCast<duckdb::CloseCursorStatement>(*statement).cursor);
  }
  WriteCommandComplete(this->_send, tag, rows);
  co_return {};
}

yaclib::Task<> PgWireSession::ExecuteCursorStatement(Portal& portal,
                                                     uint64_t max_rows) {
  if (portal.cursor) {
    duckdb::FetchStatement fetch;
    fetch.cursor = duckdb::Identifier{portal.cursor->Declared().name};
    fetch.query = portal.stmt->Text();
    fetch.target.count = max_rows == 0 ? duckdb::FetchTarget::kAll
                                       : static_cast<int64_t>(max_rows);
    const auto rows =
      co_await Fetch(fetch, portal.bind_info.output_formats, false);
    if (rows == max_rows) {
      WriteEmptyFrame(this->_send, PQ_MSG_PORTAL_SUSPENDED);
    } else {
      WriteCommandComplete(this->_send, kSelectTag, rows);
    }
    co_return {};
  }
  if (portal.stmt->Declares()) {
    PlanPortal(portal);
    OpenCursor(portal.stmt, portal.plan, portal.bind_info.param_values);
    portal.exec.state = PortalState::Done;
    WriteCommandComplete(this->_send, kDeclareTag, 0);
    co_return {};
  }
  const auto& statement = *portal.stmt->Unbound();
  const auto tag = TagOf(statement);
  if (statement.type != duckdb::StatementType::FETCH_STATEMENT) {
    CloseCursor(
      irs::utils::downCast<duckdb::CloseCursorStatement>(statement).cursor);
    portal.exec.state = PortalState::Done;
    WriteCommandComplete(this->_send, tag, 0);
    co_return {};
  }
  const auto& fetch = irs::utils::downCast<duckdb::FetchStatement>(statement);
  const std::span<const irs::pg::VarFormat> formats =
    portal.bind_info.output_formats;
  if (fetch.moves || max_rows == 0 || fetch.target.MostRows() <= max_rows) {
    const auto rows = co_await Fetch(fetch, formats, false);
    portal.exec.state = PortalState::Done;
    WriteCommandComplete(this->_send, tag, rows);
    co_return {};
  }
  co_await StartFetch(fetch);
  if (!portal.fetched) {
    portal.fetched = MoveCursor(fetch);
  }
  const auto& fetched = *portal.fetched;
  const auto page = std::min(max_rows, fetched.count - portal.fetched_sent);
  co_await SendRows(CursorPortal(fetch.cursor).exec,
                    fetched.Part(portal.fetched_sent, page), formats);
  portal.fetched_sent += page;
  if (page == max_rows) {
    WriteEmptyFrame(this->_send, PQ_MSG_PORTAL_SUSPENDED);
    co_return {};
  }
  portal.exec.state = PortalState::Done;
  WriteCommandComplete(this->_send, tag, page);
  co_return {};
}

yaclib::Task<uint64_t> PgWireSession::Fetch(
  const duckdb::FetchStatement& fetch,
  std::span<const irs::pg::VarFormat> formats, bool announces) {
  auto& portal = CursorPortal(fetch.cursor);
  auto& cursor = *portal.cursor;
  auto& exec = portal.exec;
  const auto announce = [&] {
    if (announces && !fetch.moves) {
      WriteRowDescription(this->_send, cursor.types, cursor.names,
                          cursor.origins, formats);
    }
  };
  if (const auto ahead = cursor.RowsAhead(fetch.target);
      ahead != 0 && !fetch.moves && IsSuspended(exec)) {
    auto& wire = *exec.wire;
    const auto sent = wire.rows.load(std::memory_order_relaxed);
    if (sent == 0) {
      wire.formats.assign(formats.begin(), formats.end());
    }
    if (absl::c_equal(wire.formats, formats)) {
      announce();
      _connection_ctx->ReportQuery(fetch.query);
      _conn->context->ResumeQuery(/*failure_keeps_block=*/false);
      wire.row_budget.store(sent + ahead, std::memory_order_relaxed);
      const auto rows = co_await DrivePage(exec);
      cursor.Passed(rows, exec.state == PortalState::Exhausted);
      co_return rows;
    }
  }
  co_await StartFetch(fetch);
  const auto step = MoveCursor(fetch);
  announce();
  if (!fetch.moves) {
    co_await SendRows(exec, step, formats);
  }
  co_return step.count;
}

yaclib::Task<> PgWireSession::StartFetch(const duckdb::FetchStatement& fetch) {
  if (_conn->context->HasActiveQuery()) {
    co_await LeaveSuspended();
  }
  _connection_ctx->ReportQuery(fetch.query);
  _conn->context->ResumeQuery(/*failure_keeps_block=*/false);
  co_return {};
}

CursorStep PgWireSession::MoveCursor(const duckdb::FetchStatement& fetch) {
  auto& portal = CursorPortal(fetch.cursor);
  auto& exec = portal.exec;
  const auto passed = exec.wire->rows.load(std::memory_order_relaxed);
  const auto end = exec.kept ? exec.kept->End() : passed;
  const auto step = portal.cursor->Step(fetch.target, passed, end);
  const bool needs_all =
    step.position > end ||
    (fetch.target.direction == duckdb::FetchDirection::Absolute &&
     fetch.target.count < 0);
  if (needs_all && exec.pending) {
    exec.pending->ThrowIfError();
  }
  return step;
}

yaclib::Task<> PgWireSession::SendRows(
  PortalExecution& exec, const CursorStep& step,
  std::span<const irs::pg::VarFormat> formats) {
  if (step.count == 0) {
    co_return {};
  }
  auto& context = *_conn->context;
  auto& wire = *exec.wire;
  if (!absl::c_equal(wire.formats, formats)) {
    wire.formats.assign(formats.begin(), formats.end());
    exec.kept->SetFormats(context, wire);
  }
  for (uint64_t sent = 0; sent < step.count && !this->Ending();) {
    context.InterruptCheck();
    const auto first = step.first - 1;
    const auto write = [&] {
      sent += exec.kept->Write(context, this->_send,
                               step.backward ? first - sent : first + sent,
                               step.count - sent, step.backward);
    };
    if (Session().HasTransaction()) {
      write();
    } else {
      context.RunFunctionInTransaction(write);
    }
    if (this->OverSendHighWater()) {
      co_await this->AwaitSendBelowHighWater();
    }
  }
  co_return {};
}

yaclib::Task<std::optional<irs::pg::SqlErrorData>>
PgWireSession::HoldCursors() {
  if (Session().Aborted()) {
    co_return std::nullopt;
  }
  try {
    for (auto& [name, portal] : _proto.portals.Named()) {
      auto* cursor = portal.cursor.get();
      if (!cursor || !cursor->Declared().hold || cursor->held) {
        continue;
      }
      if (IsSuspended(portal.exec)) {
        co_await KeepRest(portal);
      }
      if (portal.exec.pending) {
        portal.exec.pending->ThrowIfError();
      }
      cursor->held = true;
    }
  } catch (const std::exception& exception) {
    auto error = irs::pg::ToSqlError(exception);
    _conn->context->FailBlock();
    _proto.DropTxnPortals();
    co_return error;
  }
  co_return std::nullopt;
}

yaclib::Task<> PgWireSession::HoldImplicitly() {
  if (Session().InImplicitBlock()) {
    if (const auto error = co_await HoldCursors()) {
      WriteErrorResponse(this->_send, *error);
    }
  }
  co_return {};
}

void PgWireSession::HandleClose(std::string_view payload) {
  const auto name_end =
    payload.size() < 2 ? std::string_view::npos : payload.find('\0', 1);
  if (name_end == std::string_view::npos || name_end + 1 != payload.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("malformed Close message"));
  }
  const char what = payload.front();
  const std::string_view name = payload.substr(1, name_end - 1);
  if (what == 'P') {
    _proto.portals.Drop(name);
  } else if (what == 'S') {
    // Closing a prepared statement no longer cascades into bound portals: each
    // portal co-owns its plan via the StatementPtr, so it survives until its
    // own Close or the transaction boundary (PG DEALLOCATE semantics).
    _proto.statements.Drop(name);
    if (!name.empty()) {
      _conn->context->RemovePreparedStatement(name);
    }
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("invalid Close target"));
  }
  WriteEmptyFrame(this->_send, PQ_MSG_CLOSE_COMPLETE);
}

yaclib::Future<> PgWireSession::Run(std::shared_ptr<PgWireSession> session) {
  const auto self = std::move(session);
  co_await this->Park();
  absl::Cleanup finish_guard = [this] { _task->Finish(); };
  if (_active) {
    _active->fetch_add(1, std::memory_order_relaxed);
  }
  metrics::Add(metrics::Gauge::PgConnections);
  absl::Cleanup conn_guard = [this] {
    if (_active) {
      _active->fetch_sub(1, std::memory_order_relaxed);
    }
    metrics::Sub(metrics::Gauge::PgConnections);
  };
  const auto cancel_guard = this->CancelGuard();
  if (co_await Negotiate()) {
    this->CaptureNetwork();
    co_await Serve();
  }
  co_await this->Flush();
  co_await this->Quiesce();
  co_return {};
}

yaclib::Task<bool> PgWireSession::Negotiate() {
  absl::Cleanup deadline_guard = [this] { this->ClearDeadline(); };
  try {
    SDB_IF_FAILURE("negotiate_throw") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
    if (_auth_timeout.count() > 0) {
      this->SetDeadline(Clock::now() + _auth_timeout);
    }
    if (!co_await this->ReadProxyPreface(_proxy, _proxy_from) ||
        !co_await AcceptDirectTls()) {
      co_return false;
    }
    StartupRequest startup;
    if (co_await NegotiateStartup(startup) == StartupOutcome::Close) {
      co_return false;
    }
    _params = std::move(startup.params);

    // PG validates the `replication` value during startup: a value that is
    // neither a bool nor "database" is FATAL, not a silent normal connection.
    if (startup.replication_invalid) {
      const auto it = _params.find("replication");
      WriteFatalResponse(
        this->_send,
        SQL_ERROR_DATA(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("invalid value for parameter \"replication\": \"",
                  it != _params.end() ? std::string_view{it->second}
                                      : std::string_view{},
                  "\""),
          ERR_HINT(
            "Valid values are: \"false\", 0, \"true\", 1, \"database\".")));
      co_await this->Flush();
      co_return false;
    }

    // SereneDB has no WAL/walsender, so refuse replication connections with a
    // clear error instead of mishandling the replication sub-protocol.
    if (startup.replication) {
      WriteFatalResponse(
        this->_send,
        SQL_ERROR_DATA(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("replication connections are not supported by SereneDB")));
      co_await this->Flush();
      co_return false;
    }

    const auto user = _params.find("user");
    if (user == _params.end() || user->second.empty()) {
      WriteFatalResponse(
        this->_send,
        SQL_ERROR_DATA(
          ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
          ERR_MSG("no PostgreSQL user name specified in startup packet")));
      co_await this->Flush();
      co_return false;
    }
    // PostgreSQL uses the user name as the database when none is given.
    if (auto& database = _params["database"]; database.empty()) {
      database = UserName();
    }

    if (_max_conn != 0 && _active &&
        _active->load(std::memory_order_relaxed) > _max_conn) {
      WriteFatalResponse(this->_send,
                         SQL_ERROR_DATA(ERR_CODE(ERRCODE_TOO_MANY_CONNECTIONS),
                                        ERR_MSG("too many connections")));
      co_await this->Flush();
      co_return false;
    }

    if (_cancel && _cancel_key == 0) {
      WriteFatalResponse(
        this->_send,
        SQL_ERROR_DATA(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                       ERR_MSG("could not generate random cancel key")));
      co_await this->Flush();
      co_return false;
    }

    // Authenticate before establishing the connection / sending
    // AuthenticationOk (which SendStartupBurst does). TLS is already settled
    // (directly or through SSLRequest), so IsTls() is final.
    if (!co_await Authenticate()) {
      co_await this->Flush();
      co_return false;
    }
  } catch (const std::exception& exception) {
    WriteFatalResponse(this->_send, irs::pg::ToSqlError(exception));
    this->KickSend();
    co_return false;
  }
  co_return true;
}

yaclib::Task<bool> PgWireSession::AcceptDirectTls() {
  while (!this->_recv.Readable()) {
    if (!co_await this->AwaitMoreBytes(this->_recv.ReadableEnd())) {
      co_return false;
    }
  }
  if (this->_recv.Front().front() != kTlsHandshakeRecord) {
    co_return true;
  }
  if (!_tls || !co_await this->Handshake(_tls->Current().get())) {
    co_return false;
  }
  const unsigned char* protocol = nullptr;
  unsigned int length = 0;
  SSL_get0_alpn_selected(this->_stream.Tls(), &protocol, &length);
  if (!protocol) {
    SDB_INFO(GENERAL,
             "received direct SSL connection request without ALPN protocol "
             "negotiation extension");
    co_return false;
  }
  co_return true;
}

auto PgWireSession::NegotiateStartup(StartupRequest& startup)
  -> yaclib::Task<StartupOutcome> {
  // PG accepts at most one SSL and one GSS negotiation request; a duplicate of
  // either is a protocol error that terminates the connection.
  bool ssl_done = false;
  bool gss_done = false;
  for (;;) {
    const auto frame =
      co_await NextFrame(FrameKind::Startup, MAX_STARTUP_PACKET_LENGTH);
    if (frame.status != FrameStatus::Ok) {
      co_return StartupOutcome::Close;
    }
    const uint32_t code = StartupCode(frame.payload);
    if (code == NEGOTIATE_SSL_CODE) {
      _frames.Consume(frame);
      if (ssl_done) {
        WriteFatalResponse(
          this->_send,
          SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                         ERR_MSG("received duplicate SSLRequest")));
        co_await this->Flush();
        co_return StartupOutcome::Close;
      }
      ssl_done = true;
      if (_tls && !this->_stream.IsTls()) {
        // CVE-2021-23214: the client must send nothing between SSLRequest and
        // the TLS ClientHello -- any buffered plaintext here is a bug or a
        // MITM injection, so refuse rather than process it post-TLS.
        if (this->_recv.Readable()) {
          co_return StartupOutcome::Close;
        }
        {
          message::Writer writer{this->_send};
          writer.Write("S");
          writer.Commit(false);
        }
        co_await this->Flush();
        if (!co_await this->Handshake(_tls->Current().get())) {
          co_return StartupOutcome::Close;
        }
        // A completed TLS handshake also rules out a later GSS request.
        gss_done = true;
        continue;
      }
      {
        message::Writer writer{this->_send};
        writer.Write("N");
        writer.Commit(false);
      }
      co_await this->Flush();
      continue;
    }
    if (code == NEGOTIATE_GSS_CODE) {
      _frames.Consume(frame);
      if (gss_done) {
        WriteFatalResponse(
          this->_send,
          SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                         ERR_MSG("received duplicate GSSENCRequest")));
        co_await this->Flush();
        co_return StartupOutcome::Close;
      }
      gss_done = true;
      {
        message::Writer writer{this->_send};
        writer.Write("N");
        writer.Commit(false);
      }
      co_await this->Flush();
      continue;
    }
    if (code == static_cast<uint32_t>(CANCEL_REQUEST_CODE)) {
      // CancelRequest payload: code(4) + backend pid(4) + secret(4). Look the
      // (pid,secret) up in the shared registry and interrupt the target's
      // running query cross-thread. No reply -- just close (per protocol).
      if (_cancel && frame.payload.size() >= 12) {
        const uint32_t pid = absl::big_endian::Load32(frame.payload.data() + 4);
        const uint32_t secret =
          absl::big_endian::Load32(frame.payload.data() + 8);
        _cancel->Cancel((uint64_t{pid} << 32) | secret);
      }
      co_return StartupOutcome::Close;
    }
    startup = ParseStartup(frame.payload);
    _frames.Consume(frame);
    if (_require_tls && !this->_stream.IsTls()) {
      WriteFatalResponse(this->_send,
                         SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                                        ERR_MSG("SSL connection is required")));
      co_await this->Flush();
      co_return StartupOutcome::Close;
    }
    constexpr auto kLatestMajor =
      static_cast<uint32_t>(PG_PROTOCOL_MAJOR(PG_PROTOCOL_LATEST));
    constexpr auto kLatestMinor =
      static_cast<uint32_t>(PG_PROTOCOL_MINOR(PG_PROTOCOL_LATEST));
    if (startup.major != kLatestMajor) {
      WriteFatalResponse(
        this->_send,
        SQL_ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                       ERR_MSG("unsupported frontend protocol ", startup.major,
                               ".", startup.minor, ": server supports ",
                               kLatestMajor, ".", kLatestMinor)));
      co_await this->Flush();
      co_return StartupOutcome::Close;
    }
    // A newer minor version or unrecognized _pq_ options are negotiated down to
    // what we support rather than dropping the connection.
    if (startup.minor > kLatestMinor || !startup.unrecognized_pq.empty()) {
      WriteNegotiateProtocolVersion(this->_send,
                                    static_cast<int32_t>(PG_PROTOCOL_LATEST),
                                    startup.unrecognized_pq);
    }
    co_return StartupOutcome::Proceed;
  }
}

yaclib::Task<> PgWireSession::Serve() {
  bool terminated = false;
  try {
    if (SetupConnection()) {
      _cancel_token->Enter(*_connection_ctx);
      SendStartupBurst();
      this->ReadAhead();
      this->KickSend();
      terminated = co_await RunCommandLoop();
    }
  } catch (const std::exception& exception) {
    WriteFatalResponse(this->_send, irs::pg::ToSqlError(exception));
  }
  if (terminated) {
    WriteFatalResponse(
      this->_send,
      SQL_ERROR_DATA(ERR_CODE(ERRCODE_ADMIN_SHUTDOWN),
                     ERR_MSG("terminating connection due to administrator "
                             "command")));
    this->KickSend();
  }
  _proto.Clear();
  if (_conn) {
    _conn->context->Destroy();
    ConnectionContext::Get(*_conn->context).LeaveRegistry();
  }
  co_await this->DrainSendOnTask();
  SDB_PARK_ONCE_ON_FAILURE("pause_session_end");
  co_return {};
}

yaclib::Task<bool> PgWireSession::RunCommandLoop() {
  // The post-error discard mode (see PostError); a coroutine makes it a plain
  // loop local. Flush/Sync and the post-error skip are handled before dispatch;
  // the switch is the only place a command runs.
  PostError discard = PostError::Resync;
  while (!this->Terminated()) {
    auto frame = co_await NextFrame(FrameKind::Typed, _max_message);
    if (frame.status == FrameStatus::TooLarge) {
      // PG logs an over-cap message server-side only (COMMERROR is
      // LOG_SERVER_ONLY) and drops the connection with no wire reply; we
      // deliberately send a FATAL first so the client learns why it was
      // dropped, then close (no desync risk -- we never read the body).
      WriteFatalResponse(
        this->_send,
        SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                       ERR_MSG("incoming message exceeds maximum size")));
      co_return false;
    }
    if (frame.status != FrameStatus::Ok) {
      co_return this->Terminated();
    }
    const char type = frame.type;
    if (type == PQ_MSG_TERMINATE) {
      co_return false;
    }

    // Crash injection for recovery testing: abort on the first client message
    // after `SET sdb_faults = 'crash_on_packet'`, simulating a mid-stream crash
    // so tests can exercise restart recovery.
    SDB_IF_FAILURE("crash_on_packet") { SDB_IMMEDIATE_ABORT(); }

    // The other half of the same seam: an orderly stop on the first client
    // message after `SET sdb_faults = 'shutdown_on_packet'`. A crash never
    // runs the teardown sequence, so what it leaves behind says nothing about
    // whether a clean exit checkpoints -- and that is a recovery property of
    // its own.
    SDB_IF_FAILURE("shutdown_on_packet") {
      lifecycle::BeginShutdown();
      co_return false;
    }
    SDB_IF_FAILURE("begin_shutdown_on_packet") { lifecycle::BeginShutdown(); }

    if (type == PQ_MSG_FLUSH) {
      _frames.Consume(frame);
      _connection_ctx->ForgetPlannedAhead();
      this->KickSend();
      continue;
    }
    if (type == PQ_MSG_SYNC) {
      discard = PostError::Resync;
      _frames.Consume(frame);
      if (!_connection_ctx->cursors.empty()) {
        co_await HoldImplicitly();
      }
      CommitAndReportReady();
      continue;
    }
    if (discard == PostError::DiscardUntilSync) {
      _frames.Consume(frame);
      continue;
    }

    _dispatch_consume = frame.recv_consume;
    _command_text = {};
    _command_statement = nullptr;
    this->WatchInput();
    try {
      if (_conn->context->HasActiveQuery() &&
          StartsAnother(type, frame.payload)) {
        co_await LeaveSuspended();
      }
      switch (type) {
        case PQ_MSG_QUERY:
          co_await RunSimpleQuery(frame.payload);
          break;
        case PQ_MSG_PARSE: {
          auto request = ReadParse(frame.payload);
          if (const auto* statement = request.statement.get();
              _conn->context->HasActiveQuery() && statement &&
              !IsTransaction(statement) && !MovesCursor(*statement) &&
              ClassifyCopy(*statement).dir == CopyDir::None) {
            co_await LeaveSuspended();
          }
          HandleParse(std::move(request));
          break;
        }
        case PQ_MSG_BIND:
          HandleBind(frame.payload);
          break;
        case PQ_MSG_DESCRIBE:
          HandleDescribe(frame.payload);
          break;
        case PQ_MSG_EXECUTE:
          co_await HandleExecute(frame.payload);
          break;
        case PQ_MSG_CLOSE:
          HandleClose(frame.payload);
          break;
        case PQ_MSG_COPY_DATA:
        case PQ_MSG_COPY_DONE:
        case PQ_MSG_COPY_FAIL:
          // Accept but ignore COPY frames received outside a COPY: a COPY that
          // errored leaves the client still streaming data for a moment. PG
          // discards these rather than raising a protocol error.
          break;
        case PQ_MSG_FUNCTION_CALL:
          // The legacy fast-path function-call sub-protocol (libpq large-object
          // calls). We don't implement it; reject gracefully and keep the
          // connection -- as PG does on a fast-path error -- instead of the
          // FATAL close an unknown message type gets. Self-syncs below like a
          // simple Query (it carries no following Sync).
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("fast-path function calls are not supported"));
        default:
          // An unrecognized frontend message type is a fatal protocol error in
          // PG -- the stream is desynced, so terminate rather than try to
          // resync at the next Sync.
          WriteFatalResponse(
            this->_send,
            SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                           ERR_MSG("invalid frontend message type ",
                                   static_cast<int>(type))));
          co_return false;
      }
    } catch (const std::exception& exception) {
      if (this->Terminated()) {
        co_return true;
      }
      discard = FunnelError(exception, type);
    }
    DrainNotices();
    // GUC ParameterStatus is reported only at ReadyForQuery (in
    // CommitAndReportReady), as PG does -- not after each dispatched message --
    // so a SET LOCAL reverted by the block commit nets to no spurious report.
    if (_dispatch_consume) {
      this->_recv.Consume(_dispatch_consume);
      _dispatch_consume = 0;
    }

    // Simple Query (and the standalone fast-path FunctionCall) is self-syncing:
    // it resolves its own implicit block and emits ReadyForQuery here. Extended
    // replies instead accumulate and go out at the client's Sync (handled
    // above). Neither waits for the socket -- the next frame is consumed while
    // the response drains.
    if (type == PQ_MSG_QUERY || type == PQ_MSG_FUNCTION_CALL) {
      if (!_connection_ctx->cursors.empty()) {
        co_await HoldImplicitly();
      }
      CommitAndReportReady();
    }
  }
  co_return true;
}

}  // namespace sdb::network::pg
