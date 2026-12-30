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

#include "server/catalog/pg_catalog/functions/backup.hpp"

#include <absl/strings/str_cat.h>

#include <string>
#include <string_view>
#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/binder.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/backup/label.hpp"
#include "server/storage/backup/session.hpp"

namespace sdb::connector {
namespace {

constexpr std::string_view kPgBackupStart = "pg_backup_start";
constexpr std::string_view kPgBackupStop = "pg_backup_stop";
constexpr std::string_view kPgWalfileName = "pg_walfile_name";

void PgBackupStartFunction(duckdb::DataChunk& args,
                           duckdb::ExpressionState& state,
                           duckdb::Vector& result) {
  auto& context = state.GetContext();
  auto& conn = ConnectionContext::Get(context);
  if (!conn.GetSendBuffer()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(kPgBackupStart, " requires a PG wire connection"));
  }
  auto out = duckdb::FlatVector::Writer<uint64_t>(result, args.size());
  for (auto label : args.data[0].Values<duckdb::string_t>()) {
    if (!label.IsValid()) {
      out.WriteNull();
      continue;
    }
    if (conn.backup_lease) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        ERR_MSG("a backup is already in progress in this session"));
    }
    const auto& text = label.GetValue();
    auto started = backup::BackupSession::Instance().Begin(
      context, conn.GetBackendPid(), text.AsView(), conn.Progress());
    conn.backup_lease = std::move(started.lease);
    out.WriteValue(started.start_lsn);
  }
}

void PgWalfileNameFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                           duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<uint64_t, duckdb::string_t>(
    args.data[0], result, args.size(), [&](uint64_t lsn) {
      return duckdb::StringVector::AddString(result, backup::WalFileName(lsn));
    });
}

void WriteFinishedBackups(duckdb::Vector& lsn, duckdb::Vector& labelfile,
                          duckdb::Vector& spcmapfile, duckdb::idx_t count,
                          backup::BackupSession::Lease& lease) {
  auto lsn_out = duckdb::FlatVector::Writer<uint64_t>(lsn, count);
  auto label_out =
    duckdb::FlatVector::Writer<duckdb::string_t>(labelfile, count);
  auto map_out =
    duckdb::FlatVector::Writer<duckdb::string_t>(spcmapfile, count);
  for (duckdb::idx_t i = 0; i < count; ++i) {
    const auto finished =
      backup::BackupSession::Instance().Finish(std::move(lease));
    lsn_out.WriteValue(finished.lsn);
    label_out.WriteValue(
      duckdb::string_t{finished.label_file.data(),
                       static_cast<uint32_t>(finished.label_file.size())});
    map_out.WriteValue(duckdb::string_t{"", 0});
  }
}

void PgBackupStopFunction(duckdb::DataChunk& args,
                          duckdb::ExpressionState& state,
                          duckdb::Vector& result) {
  auto& context = state.GetContext();
  auto& entries = duckdb::StructVector::GetEntries(result);
  WriteFinishedBackups(entries[0], entries[1], entries[2], args.size(),
                       ConnectionContext::Get(context).backup_lease);
}

std::unique_ptr<duckdb::FunctionData> PgBackupStopBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  input.binder->GetStatementProperties().parallel_unsafe = true;
  names.emplace_back("lsn");
  return_types.emplace_back(irs::pg::PG_LSN());
  names.emplace_back("labelfile");
  return_types.emplace_back(duckdb::LogicalType::VARCHAR);
  names.emplace_back("spcmapfile");
  return_types.emplace_back(duckdb::LogicalType::VARCHAR);
  return std::make_unique<duckdb::TableFunctionData>();
}

struct PgBackupStopState final : duckdb::GlobalTableFunctionState {
  bool emitted = false;

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext&, duckdb::TableFunctionInitInput&) {
    return std::make_unique<PgBackupStopState>();
  }
};

void PgBackupStopExecute(duckdb::ClientContext& context,
                         duckdb::TableFunctionInput& data,
                         duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<PgBackupStopState>(*data.global_state);
  if (std::exchange(state.emitted, true)) {
    output.SetCardinalityUnsafe(0);
    return;
  }
  WriteFinishedBackups(output.data[0], output.data[1], output.data[2], 1,
                       ConnectionContext::Get(context).backup_lease);
  output.SetCardinalityUnsafe(1);
}

}  // namespace

void RegisterBackupFunctions(duckdb::BuiltinFunctions& loader) {
  duckdb::ScalarFunction start{duckdb::Identifier{kPgBackupStart},
                               {},
                               irs::pg::PG_LSN(),
                               PgBackupStartFunction};
  start.GetSignature()
    .AddParameter("label", duckdb::LogicalType::VARCHAR)
    .AddParameter("fast", duckdb::LogicalType::BOOLEAN,
                  duckdb::Value::BOOLEAN(false));
  start.SetVolatile();
  start.SetParallelUnsafe(true);
  start.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(std::move(start));
  duckdb::TableFunction stop{duckdb::Identifier{kPgBackupStop},
                             {},
                             PgBackupStopExecute,
                             PgBackupStopBind,
                             PgBackupStopState::Init};
  stop.GetSignature().AddParameter("wait_for_archive",
                                   duckdb::LogicalType::BOOLEAN,
                                   duckdb::Value::BOOLEAN(true));
  stop.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(std::move(stop));
  const auto record =
    duckdb::LogicalType::STRUCT({{"lsn", irs::pg::PG_LSN()},
                                 {"labelfile", duckdb::LogicalType::VARCHAR},
                                 {"spcmapfile", duckdb::LogicalType::VARCHAR}});
  duckdb::ScalarFunction stop_record{
    duckdb::Identifier{kPgBackupStop}, {}, record, PgBackupStopFunction};
  stop_record.GetSignature().AddParameter("wait_for_archive",
                                          duckdb::LogicalType::BOOLEAN,
                                          duckdb::Value::BOOLEAN(true));
  stop_record.SetVolatile();
  stop_record.SetParallelUnsafe(true);
  stop_record.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(std::move(stop_record));
  loader.AddFunction(duckdb::ScalarFunction{duckdb::Identifier{kPgWalfileName},
                                            {irs::pg::PG_LSN()},
                                            duckdb::LogicalType::VARCHAR,
                                            PgWalfileNameFunction});
}

}  // namespace sdb::connector
