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

#include "replication/sync_session.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/synchronization/mutex.h>

#include <iresearch/common/message_buffer.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/statement/copy_statement.hpp>
#include <iresearch/pg/copy_batch_builder.hpp>
#include <iresearch/pg/copy_in_batches.hpp>
#include <iresearch/pg/copy_in_stream.hpp>
#include <iresearch/pg/types/pg_lsn.hpp>
#include <iresearch/planner/binder/statement/ddl.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <utility>

#include "catalog/definition.hpp"
#include "catalog/kind.hpp"
#include "catalog/rights.hpp"
#include "catalog/session.hpp"
#include "catalog/statement/table.hpp"
#include "catalog/transaction.hpp"
#include "catalog/view.hpp"
#include "pg/sql_utils.hpp"
#include "replication/repl_source.hpp"

namespace sdb::replication {

void CheckTargetColumns(const catalog::PublishedTable& table,
                        std::span<const std::string> missing,
                        std::span<const std::string> generated) {
  const auto report = [&](std::span<const std::string> columns,
                          std::string_view what) {
    if (columns.empty()) {
      return;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("logical replication target relation \"", table.schema, ".",
              table.name, "\" ", what,
              columns.size() == 1 ? " column: " : " columns: ",
              absl::StrJoin(columns, ", ",
                            [](std::string* out, const std::string& column) {
                              absl::StrAppend(out, "\"", column, "\"");
                            })));
  };
  report(missing, "is missing replicated");
  report(generated, "has incompatible generated");
}

SyncSession::SyncSession(ReplicationTarget target)
  : _target{std::move(target)} {}

SyncSession::~SyncSession() = default;

void SyncSession::Interrupt() noexcept {
  _interrupted.store(true, std::memory_order_release);
  _publisher.Interrupt();
  _token.Terminate();
}

void SyncSession::Fail(const irs::pg::SqlErrorData& error) {
  if (_error.errmsg.empty() && !Interrupted()) {
    _error = error;
  }
}

void SyncSession::Fail(int errcode, std::string message) {
  irs::pg::SqlErrorData error;
  error.errcode = errcode;
  error.errmsg = std::move(message);
  Fail(error);
}

bool SyncSession::Connect() {
  if (ConnectPublisher(_publisher, _target.connection, _target.name,
                       _target.require_password)) {
    return true;
  }
  Fail(_publisher.Error());
  return false;
}

bool SyncSession::Query(std::string_view sql, irs::pg::Result* result) {
  if (_publisher.Execute(sql, result)) {
    return true;
  }
  Fail(_publisher.Error());
  return false;
}

bool SyncSession::SyncOne(SyncTable& table, uint64_t lsn, bool binary) {
  try {
    BeginSync(table);
  } catch (const std::exception& ex) {
    ApplyFailed(irs::pg::ToSqlError(ex));
    RollbackBlock();
    return false;
  }
  if (CopyTable(table, binary) && CommitSync(table, lsn)) {
    return true;
  }
  RollbackBlock();
  return false;
}

bool SyncSession::CommitBlock() {
  try {
    _conn->context->CommitImplicitBlock();
    return true;
  } catch (const std::exception& ex) {
    ApplyFailed(irs::pg::ToSqlError(ex));
    return false;
  }
}

void SyncSession::RollbackBlock() {
  if (InBlock()) {
    _conn->context->FailBlock();
  }
}

void SyncSession::BeginSync(SyncTable& table) {
  OpenBlock();
  auto& context = *_conn->context;
  const auto find = [&] -> const catalog::Object& {
    const auto& local = LookupTable(table.name);
    if (!local) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        ERR_MSG("logical replication target relation \"", table.name.schema,
                ".", table.name.name, "\" does not exist"));
    }
    return *local;
  };
  context.RunFunctionInTransaction([&] {
    const auto& header = find().header;
    table.owner = header.owner;
    table.local = header.oid;
  });
  if (table.local == table.created) {
    Truncate({&table.name, 1}, {}, table.owner);
    if (table.published) {
      context.RunFunctionInTransaction([&] {
        duckdb::AdjustTable(context, _target.subscription, *table.published);
      });
    }
  }
  context.RunFunctionInTransaction([&] {
    const auto& definition = find().As<catalog::TableDefinition>();
    std::vector<std::string> missing;
    std::vector<std::string> generated;
    for (const auto& name : table.columns) {
      const auto* column = catalog::ColumnNamed(definition, name);
      if (!column) {
        missing.push_back(name);
      } else if (column->IsGenerated()) {
        generated.push_back(name);
      }
    }
    CheckTargetColumns(table.name, missing, generated);
  });
}

void SyncSession::Truncate(std::span<const catalog::PublishedTable> tables,
                           const TruncateMessage& message, catalog::Oid owner) {
  UseRole(owner);
  Run(BuildTruncate(tables, message));
}

bool SyncSession::CopyTable(const SyncTable& table, bool binary) {
  const auto is_padded = [&](std::string_view column) {
    return table.published && table.local == table.created &&
           IsPadded(*table.published, column);
  };
  std::string columns = absl::StrJoin(
    table.columns, ", ", [&](std::string* out, const std::string& column) {
      absl::StrAppend(out, pg::QuoteIdentifier(column),
                      is_padded(column) ? "::text" : "");
    });
  const auto name = absl::StrCat(pg::QuoteIdentifier(table.name.schema), ".",
                                 pg::QuoteIdentifier(table.name.name));
  std::string query;
  if (table.row_filter || table.partitioned || table.generated ||
      absl::c_any_of(table.columns, is_padded)) {
    query = absl::StrCat("COPY (SELECT ", columns, " FROM ",
                         table.partitioned ? "" : "ONLY ", name);
    if (table.row_filter) {
      absl::StrAppend(&query, " WHERE ", *table.row_filter);
    }
    query.append(") TO STDOUT");
  } else {
    query = absl::StrCat("COPY ", name, " (", columns, ") TO STDOUT");
  }
  if (binary) {
    query.append(" WITH (FORMAT binary)");
  }
  if (!_publisher.StartCopyOut(query)) {
    Fail(_publisher.Error());
    return false;
  }
  duckdb::message::ChunkPool chunks{irs::pg::kCopyBatchesInFlight};
  irs::pg::CopyInBatches batches;
  batches.UsePool(&chunks);
  _publisher.UsePool(&chunks);
  absl::Cleanup unpool = [&] { _publisher.UsePool(nullptr); };
  _connection_ctx->SetSideChannel(&batches);
  auto statement = BuildCopyFromStdin(table.name, table.columns, binary);
  irs::pg::CopyInStreamOffer offer{
    *_connection_ctx,
    irs::utils::downCast<duckdb::CopyStatement>(*statement).info->file_path,
    batches, irs::pg::kCopyBatchesInFlight};
  absl::Mutex mutex;
  bool woken = false;
  const auto wake = [&] {
    {
      absl::MutexLock lock{&mutex};
      woken = true;
    }
    _publisher.Wake();
  };
  batches.OnWake(wake);
  bool copied = false;
  bool fed = false;
  {
    ScopedJob local{[&] {
      copied = RunLocalCopy(std::move(statement), table);
      if (!copied) {
        batches.Abort();
        wake();
      }
    }};
    fed = FeedCopy(batches, [&] {
      duckdb::TaskScheduler::BlockingScope blocking;
      absl::MutexLock lock{&mutex};
      mutex.Await(absl::Condition(&woken));
      woken = false;
    });
  }
  batches.OnWake(nullptr);
  _connection_ctx->SetSideChannel<irs::pg::CopyInBatches>(nullptr);
  return fed && copied;
}

bool SyncSession::FeedCopy(irs::pg::CopyInBatches& batches,
                           absl::FunctionRef<void()> wait_space) {
  duckdb::message::Chain retained;
  _publisher.RetainConsumed(&retained);
  absl::Cleanup release = [&] {
    _publisher.RetainConsumed(nullptr);
    batches.Release(std::move(retained));
  };
  try {
    irs::pg::CopyBatchBuilder builder{irs::pg::CopyBatchFormat::Raw,
                                      irs::pg::kCopyBatchBytes};
    const auto publish = [&] {
      if (!builder.HasRows()) {
        return;
      }
      while (!batches.Aborted() && batches.NeedSpace()) {
        wait_space();
      }
      if (!batches.Aborted()) {
        batches.Push(builder.Take(), std::exchange(retained, {}));
      }
    };
    for (;;) {
      std::string_view piece;
      auto status = _publisher.NextCopyPiece(piece, irs::pg::kNoWait);
      if (status == irs::pg::CopyStatus::Pending) {
        if (batches.Starving()) {
          publish();
        }
        status = _publisher.NextCopyPiece(piece, irs::pg::kForever);
      }
      if (batches.Aborted()) {
        return false;
      }
      switch (status) {
        case irs::pg::CopyStatus::Pending:
          continue;
        case irs::pg::CopyStatus::Data:
          builder.Feed(piece, true);
          if (builder.Ready()) {
            publish();
          }
          continue;
        case irs::pg::CopyStatus::Done:
          builder.Finish();
          publish();
          batches.Finish();
          return true;
        case irs::pg::CopyStatus::Failed:
          break;
      }
      Fail(_publisher.Error());
      batches.Fail(std::make_exception_ptr(
        irs::SqlException{irs::pg::SqlErrorData{_publisher.Error()},
                          std::source_location::current()}));
      return false;
    }
  } catch (...) {
    batches.Fail(std::current_exception());
  }
  return false;
}

bool SyncSession::RunLocalCopy(std::unique_ptr<duckdb::SQLStatement> statement,
                               const SyncTable& table) {
  try {
    _connection_ctx->copy_stdin_open_count = 0;
    UseRole(table.owner);
    auto prepared = _conn->Prepare(std::move(statement));
    if (prepared->HasError()) {
      prepared->GetErrorObject().Throw();
    }
    _connection_ctx->pending_copy_command = sdb::pg::ProgressCommand::CopyFrom;
    _connection_ctx->pending_copy_io = sdb::pg::ProgressIoType::Pipe;
    _connection_ctx->pending_copy_relid = table.local;
    RunPrepared(*prepared);
    return true;
  } catch (const std::exception& ex) {
    ApplyFailed(irs::pg::ToSqlError(ex));
  }
  return false;
}

bool SyncSession::CommitSync(const SyncTable& table, uint64_t lsn) {
  try {
    Advance({.tables = {{
               .table = table.name,
               .position = lsn,
               .state = 'r',
               .created = table.created,
               .source = table.source,
               .indexes = table.indexes,
             }}});
  } catch (const std::exception& ex) {
    ApplyFailed(irs::pg::ToSqlError(ex));
    return false;
  }
  if (!CommitBlock()) {
    return false;
  }
  SDB_INFO(REPLICATION, "subscription '", _target.name,
           "' synchronized table \"", table.name.schema, ".", table.name.name,
           "\" at ", irs::pg::FormatLsn(lsn));
  return true;
}

bool SyncSession::SetupApplyConnection() {
  if (_target.owner_name.empty()) {
    return false;
  }
  try {
    _conn.emplace(SessionIdentity{
      .login = LoginAs(_target.owner, _target.database),
      .work = absl::StrCat("subscription \"", _target.name, "\""),
    });
    _connection_ctx = &ConnectionContext::Get(*_conn->context);
    _token.Enter(*_connection_ctx);
    _connection_ctx->ApplyLoginSettings();
    _connection_ctx->WorkForServer();
    _connection_ctx->SetSetting("session_replication_role",
                                duckdb::Value{"replica"});
    return true;
  } catch (const std::exception& ex) {
    ApplyFailed(irs::pg::ToSqlError(ex));
  }
  return false;
}

void SyncSession::ApplyFailed(irs::pg::SqlErrorData error) {
  if (!_apply_error.errmsg.empty() || Interrupted()) {
    return;
  }
  if (error.errcode == ERRCODE_T_R_SERIALIZATION_FAILURE) {
    _transient.store(true, std::memory_order_release);
  } else if (_target.disable_on_error) {
    _disable_requested.store(true, std::memory_order_release);
  }
  _apply_error = std::move(error);
}

void SyncSession::Advance(catalog::ProgressChange change) const {
  auto& context = *_conn->context;
  const auto& subscription = context.View().Find(_target.subscription);
  if (!subscription) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("subscription \"", _target.name, "\" does not exist"));
  }
  context.Transaction().Advance(*subscription, std::move(change), false);
}

const catalog::ObjectPtr& SyncSession::LookupRelation(
  const catalog::PublishedTable& name) const {
  using catalog::NameSet;
  const auto& stored = _conn->context->View().Stored();
  const auto schema =
    stored.Find({_target.database, NameSet::Schemas, name.schema});
  return stored.Find(stored.Find({schema, NameSet::Relations, name.name}));
}

const catalog::ObjectPtr& SyncSession::LookupTable(
  const catalog::PublishedTable& name) const {
  static const catalog::ObjectPtr kNone;
  const auto& table = LookupRelation(name);
  return table && table->header.kind == catalog::Kind::Table ? table : kNone;
}

int64_t SyncSession::RunPrepared(duckdb::PreparedStatement& prepared) {
  const duckdb::TaskScheduler::InterruptScope interrupts{
    _connection_ctx->GetSchedulerAccount()};
  std::vector<duckdb::Value> values;
  auto result = prepared.Execute(values);
  if (result->HasError()) {
    result->ThrowError();
  }
  auto chunk = result->Fetch();
  if (!chunk || chunk->size() == 0 || chunk->ColumnCount() == 0) {
    return 0;
  }
  return chunk->GetValue(0, 0).GetValue<int64_t>();
}

void SyncSession::Run(std::unique_ptr<duckdb::SQLStatement> statement) {
  auto prepared = _conn->Prepare(std::move(statement));
  if (prepared->HasError()) {
    prepared->GetErrorObject().Throw();
  }
  RunPrepared(*prepared);
}

void SyncSession::UseRole(catalog::Oid table_owner) {
  auto role = _target.owner;
  if (!_target.run_as_owner && table_owner != role && table_owner != 0) {
    auto& context = *_conn->context;
    context.RunFunctionInTransaction([&] {
      const auto& view = context.View();
      const auto& owner = view.Find(table_owner);
      if (!owner ||
          !Check(view, context.Role(role), *owner, catalog::AclMode::SetRole)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
          ERR_MSG("role \"", _target.owner_name, "\" cannot SET ROLE to \"",
                  owner ? owner->header.name : absl::StrCat(table_owner),
                  "\""));
      }
    });
    role = table_owner;
  }
  _connection_ctx->ChooseRole(role);
}

TableSyncWorker::TableSyncWorker(ReplicationTarget target, SyncPlan& plan)
  : SyncSession{std::move(target)}, _plan{plan} {}

bool TableSyncWorker::Run() {
  bool ok = Connect() && SetupApplyConnection() && CopyTables();
  RollbackBlock();
  return ok;
}

bool TableSyncWorker::CopyTables() {
  if (!Query("BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ") ||
      !Query(absl::StrCat("SET TRANSACTION SNAPSHOT ",
                          pg::QuoteLiteral(_plan.snapshot)))) {
    return false;
  }
  for (;;) {
    if (Interrupted()) {
      return false;
    }
    const auto i = _plan.next.fetch_add(1, std::memory_order_relaxed);
    if (i >= _plan.tables.size()) {
      break;
    }
    if (!SyncOne(_plan.tables[i], _plan.lsn, _plan.binary)) {
      return false;
    }
    _plan.done[i] = 1;
  }
  return Query("COMMIT");
}

}  // namespace sdb::replication
