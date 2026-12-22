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

#include "server/replication/sync_session.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/synchronization/mutex.h>

#include "server/catalog/catalog.hpp"
#include "server/catalog/entry/table.hpp"
#include "server/catalog/permissions.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "server/session/client_context.hpp"
#include "server/database/manager.hpp"
#include "server/parser/statement/copy.hpp"
#include "server/formats/copy/batch_builder.hpp"
#include "server/formats/copy/in_batches.hpp"
#include "server/formats/copy/in_stream.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/function/types/pg_lsn.hpp"
#include "server/database/runtime.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/mapping.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include <optional>
#include <utility>

#include "server/catalog/store/catalog.hpp"
#include "server/catalog/store/cluster.hpp"
#include "server/catalog/entry/subscription.hpp"
#include "server/catalog/store/transaction.hpp"
#include "server/session/connection_context.hpp"
#include "server/parser/sql_utils.hpp"
#include "server/replication/repl_source.hpp"

namespace sdb::replication {

void CheckTargetColumns(std::string_view schema, std::string_view table,
                        const std::vector<std::string>& missing,
                        const std::vector<std::string>& generated) {
  const auto report = [&](const std::vector<std::string>& columns,
                          std::string_view what) {
    if (columns.empty()) {
      return;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("logical replication target relation \"", schema, ".", table,
              "\" ", what, columns.size() == 1 ? " column: " : " columns: ",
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
  if (ConnectPublisher(_publisher, _target.conninfo, _target.subscription_name,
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
  bool ok = false;
  try {
    ok = BeginSync(table);
  } catch (const std::exception& ex) {
    ApplyFailed(irs::pg::ToSqlError(ex));
  }
  ok = ok && CopyTable(table, binary) && CommitSync(table, lsn);
  if (!ok && _in_txn) {
    _txn_state->Rollback();
    _in_txn = false;
  }
  return ok;
}

bool SyncSession::BeginSync(SyncTable& table) {
  _txn_state->Arm();
  _in_txn = true;
  auto local = LookupTable(table.schema, table.table);
  if (!local) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("logical replication target relation \"", table.schema, ".",
              table.table, "\" does not exist"));
  }
  std::vector<std::string> missing;
  std::vector<std::string> generated;
  const auto& columns = local->GetColumns();
  for (const auto& name : table.columns) {
    const duckdb::Identifier column{name};
    if (!columns.ColumnExists(column)) {
      missing.push_back(name);
    } else if (columns.GetColumn(column).Generated()) {
      generated.push_back(name);
    }
  }
  CheckTargetColumns(table.schema, table.table, missing, generated);
  table.owner = local->permissions.owner;
  table.local = local->oid;
  return true;
}

bool SyncSession::CopyTable(const SyncTable& table, bool binary) {
  std::string columns = absl::StrJoin(
    table.columns, ", ", [](std::string* out, const std::string& column) {
      out->append(pg::QuoteIdentifier(column));
    });
  const auto name = absl::StrCat(pg::QuoteIdentifier(table.schema), ".",
                                 pg::QuoteIdentifier(table.table));
  std::string query;
  if (table.row_filter || table.partitioned || table.generated) {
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
  auto statement =
    BuildCopyFromStdin(table.schema, table.table, table.columns, binary);
  irs::pg::CopyInStreamOffer offer{
    *_connection_ctx, statement->Cast<duckdb::CopyStatement>().info->file_path,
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
    catalog::SessionOf(*_conn->context, _database->GetCatalog())
      .PushRelationSync(RequireSubscription(), table.sync_id, lsn);
  } catch (const std::exception& ex) {
    ApplyFailed(irs::pg::ToSqlError(ex));
    return false;
  }
  _in_txn = false;
  if (auto error = _txn_state->Commit()) {
    ApplyFailed(std::move(*error));
    return false;
  }
  SDB_INFO(REPLICATION, "subscription '", _target.subscription_name,
           "' synchronized table \"", table.schema, ".", table.table, "\" at ",
           irs::pg::FormatLsn(lsn));
  return true;
}

bool SyncSession::SetupApplyConnection() {
  if (_target.database_oid == 0 || _target.owner_name.empty()) {
    return false;
  }
  try {
    _database = duckdb::DatabaseManager::Get(irs::Runtime::Get().Db())
                  .GetDatabase(duckdb::Identifier{_target.database_name});
    if (!_database) {
      return false;
    }
    _conn = MakeConnection(irs::Runtime::Get().Db(),
                           {.user = _target.owner_name,
                            .role = _target.owner_id,
                            .database = _target.database_name,
                            .database_id = _target.database_oid});
    _connection_ctx = &ConnectionContext::Get(*_conn->context);
    _connection_ctx->SetSetting("session_replication_role", "replica");
    _txn_state.emplace(_conn->context->transaction);
    _progress =
      sdb::pg::ProgressRegistration{_connection_ctx->ProgressSource()};
    return true;
  } catch (const std::exception& ex) {
    ApplyFailed(irs::pg::ToSqlError(ex));
  }
  return false;
}

void SyncSession::FinishApply() {
  if (_in_txn) {
    _txn_state->Rollback();
    _in_txn = false;
  }
  if (_connection_ctx) {
    HandNotices(*_connection_ctx,
                {.what = "subscription", .name = _target.subscription_name});
  }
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

catalog::SereneDBCatalog& SyncSession::Catalog() const {
  return _database->GetCatalog().Cast<catalog::SereneDBCatalog>();
}

catalog::SubscriptionCatalogEntry* SyncSession::VisibleSubscription() const {
  auto& catalog = Catalog();
  auto entry = catalog.LookupOid(catalog.GetCatalogTransaction(*_conn->context),
                                 _target.subscription_oid);
  if (!entry || entry->type != duckdb::CatalogType::SUBSCRIPTION_ENTRY) {
    return nullptr;
  }
  return &entry->Cast<catalog::SubscriptionCatalogEntry>();
}

catalog::SubscriptionCatalogEntry& SyncSession::RequireSubscription() const {
  auto* subscription = VisibleSubscription();
  if (!subscription) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("subscription \"", _target.subscription_name,
                            "\" does not exist"));
  }
  return *subscription;
}

duckdb::optional_ptr<duckdb::TableCatalogEntry> SyncSession::LookupTable(
  std::string_view schema, std::string_view table) {
  return duckdb::Catalog::GetEntry<duckdb::TableCatalogEntry>(
    *_conn->context,
    duckdb::QualifiedName::FromCatalogSchema(
      duckdb::Identifier{_target.database_name}, {duckdb::Identifier{schema}},
      duckdb::Identifier{table}),
    duckdb::OnEntryNotFound::RETURN_NULL);
}

int64_t SyncSession::RunPrepared(duckdb::PreparedStatement& prepared) {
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

void SyncSession::UseRole(duckdb::idx_t table_owner) {
  auto role = _target.owner_id;
  if (!_target.run_as_owner && table_owner != role &&
      table_owner != irs::pg::kInvalidOid) {
    auto& context = *_conn->context;
    if (!duckdb::Check<duckdb::AclMode::SetRole>(
          context, duckdb::Role(context, role),
          duckdb::PrivilegeTarget::Role(table_owner))) {
      const auto roles = catalog::RolesOf(&context);
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
        ERR_MSG("role \"", roles->NameOf(role), "\" cannot SET ROLE to \"",
                roles->NameOf(table_owner), "\""));
    }
    role = table_owner;
  }
  _connection_ctx->SetEffectiveRole(role);
}

TableSyncWorker::TableSyncWorker(ReplicationTarget target, SyncPlan& plan)
  : SyncSession{std::move(target)}, _plan{plan} {}

bool TableSyncWorker::Run() {
  bool ok = Connect() && SetupApplyConnection() && CopyTables();
  FinishApply();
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
