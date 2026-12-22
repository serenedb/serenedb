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

#include <absl/functional/function_ref.h>

#include <atomic>
#include <cstdint>
#include "server/session/connection.hpp"
#include "server/session/prepared_statement.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "server/parser/parsed_data/create_subscription_info.hpp"
#include "server/network/pg/client.hpp"
#include "server/database/runtime.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yaclib/async/future.hpp>
#include <yaclib/async/wait.hpp>

#include "server/network/pg/protocol_state.hpp"
#include "server/session/progress/registry.hpp"
#include "server/replication/publisher_session.hpp"

namespace duckdb {

class AttachedDatabase;
class SQLStatement;
class TableCatalogEntry;

}  // namespace duckdb
namespace sdb {

class ConnectionContext;

}  // namespace sdb
namespace sdb::catalog {

class SereneDBCatalog;
class SubscriptionCatalogEntry;

}  // namespace sdb::catalog
namespace irs::pg {

class CopyInBatches;

}  // namespace irs::pg
namespace sdb::replication {

struct ReplicationTarget {
  duckdb::idx_t subscription_oid = 0;
  duckdb::idx_t database_oid = 0;
  std::string database_name;
  std::string subscription_name;
  irs::pg::ConnInfo conninfo;
  std::vector<std::string> publications;
  std::string slot_name;
  bool binary = false;
  bool streaming = false;
  bool disable_on_error = false;
  bool run_as_owner = false;
  bool require_password = false;
  std::string origin = "any";
  uint64_t start_lsn = 0;
  uint64_t skip_lsn = 0;
  duckdb::idx_t owner_id = 0;
  std::string owner_name;
  std::vector<duckdb::SubscriptionRelation> relations;

  bool operator==(const ReplicationTarget&) const = default;
};

struct SyncTable {
  std::string schema;
  std::string table;
  std::vector<std::string> columns;
  std::optional<std::string> row_filter;
  bool partitioned = false;
  bool generated = false;
  duckdb::idx_t owner = 0;
  duckdb::idx_t local = 0;
  size_t relation = 0;
  duckdb::idx_t sync_id = 0;
};

void CheckTargetColumns(std::string_view schema, std::string_view table,
                        const std::vector<std::string>& missing,
                        const std::vector<std::string>& generated);

class ScopedJob {
 public:
  template<typename Func>
  explicit ScopedJob(Func&& func)
    : _job{irs::Runtime::Get().Run(std::forward<Func>(func))} {}
  ScopedJob(ScopedJob&&) noexcept = default;
  ScopedJob& operator=(ScopedJob&&) = delete;
  ~ScopedJob() {
    if (_job.Valid()) {
      duckdb::TaskScheduler::BlockingScope blocking;
      yaclib::Wait(_job);
    }
  }

 private:
  yaclib::FutureOn<> _job;
};

class SyncSession {
 public:
  explicit SyncSession(ReplicationTarget target);
  virtual ~SyncSession();

  SyncSession(const SyncSession&) = delete;
  SyncSession& operator=(const SyncSession&) = delete;

  void Interrupt() noexcept;

  bool DisableRequested() const noexcept {
    return _disable_requested.load(std::memory_order_acquire);
  }
  bool Transient() const noexcept {
    return _transient.load(std::memory_order_acquire);
  }
  const irs::pg::SqlErrorData& LastError() const noexcept {
    return _apply_error.errmsg.empty() ? _error : _apply_error;
  }

 protected:
  bool Interrupted() const noexcept {
    return _interrupted.load(std::memory_order_acquire);
  }
  bool Connect();
  bool Query(std::string_view sql, irs::pg::Result* result = nullptr);
  bool SyncOne(SyncTable& table, uint64_t lsn, bool binary);
  bool SetupApplyConnection();
  void FinishApply();
  void Fail(const irs::pg::SqlErrorData& error);
  void Fail(int errcode, std::string message);
  void ApplyFailed(irs::pg::SqlErrorData error);
  duckdb::optional_ptr<duckdb::TableCatalogEntry> LookupTable(
    std::string_view schema, std::string_view table);
  catalog::SereneDBCatalog& Catalog() const;
  catalog::SubscriptionCatalogEntry* VisibleSubscription() const;
  catalog::SubscriptionCatalogEntry& RequireSubscription() const;
  int64_t RunPrepared(duckdb::PreparedStatement& prepared);
  void UseRole(duckdb::idx_t table_owner);

  ReplicationTarget _target;
  irs::pg::Connection _publisher;
  std::shared_ptr<duckdb::AttachedDatabase> _database;
  std::unique_ptr<duckdb::Connection> _conn;
  ConnectionContext* _connection_ctx = nullptr;
  std::optional<network::pg::ImplicitTxnState> _txn_state;
  sdb::pg::ProgressRegistration _progress;
  std::atomic<bool> _disable_requested{false};
  std::atomic<bool> _transient{false};
  std::atomic<bool> _interrupted{false};
  irs::pg::SqlErrorData _error;
  irs::pg::SqlErrorData _apply_error;
  bool _in_txn = false;

 private:
  bool BeginSync(SyncTable& table);
  bool CopyTable(const SyncTable& table, bool binary);
  bool FeedCopy(irs::pg::CopyInBatches& batches,
                absl::FunctionRef<void()> wait_space);
  bool RunLocalCopy(std::unique_ptr<duckdb::SQLStatement> statement,
                    const SyncTable& table);
  bool CommitSync(const SyncTable& table, uint64_t lsn);
};

struct SyncPlan {
  std::vector<SyncTable>& tables;
  std::string snapshot;
  uint64_t lsn = 0;
  bool binary = false;
  std::atomic<size_t> next{0};
  std::vector<uint8_t> done;
};

class TableSyncWorker final : public SyncSession {
 public:
  TableSyncWorker(ReplicationTarget target, SyncPlan& plan);

  bool Run();

 private:
  bool CopyTables();

  SyncPlan& _plan;
};

}  // namespace sdb::replication
