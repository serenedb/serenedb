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
#include <iresearch/main/connection.hpp>
#include <iresearch/main/prepared_statement.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/pg/client.hpp>
#include <iresearch/pg/copy_in_batches.hpp>
#include <iresearch/runtime/async_runtime.hpp>
#include <iresearch/utils/pg/sql_error.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yaclib/async/future.hpp>
#include <yaclib/async/wait.hpp>

#include "catalog/definition.hpp"
#include "catalog/object.hpp"
#include "catalog/oid.hpp"
#include "catalog/progress.hpp"
#include "catalog/session.hpp"
#include "network/cancel_registry.hpp"
#include "pg/connection_context.hpp"
#include "replication/pgoutput.hpp"
#include "replication/publication.hpp"
#include "replication/publisher_session.hpp"

namespace sdb::replication {

struct ReplicationTarget {
  catalog::Oid subscription = 0;
  catalog::Oid database = 0;
  catalog::Oid owner = 0;
  std::string name;
  std::string owner_name;
  irs::pg::ConnInfo connection;
  std::vector<std::string> publications;
  std::string slot_name;
  catalog::SubscriptionDefinition::Origin origin =
    catalog::SubscriptionDefinition::Origin::Any;
  bool binary = false;
  bool streaming = false;
  bool create_tables = false;
  bool disable_on_error = false;
  bool run_as_owner = false;
  bool require_password = false;
  uint64_t start_lsn = 0;
  uint64_t skip_lsn = 0;
  std::vector<catalog::TableProgress> tables;
};

struct SyncTable {
  catalog::PublishedTable name;
  std::vector<std::string> columns;
  std::optional<std::string> row_filter;
  std::vector<std::string> source;
  std::vector<catalog::IndexCopy> indexes;
  const PublishedDefinition* published = nullptr;
  size_t position = 0;
  catalog::Oid created = 0;
  catalog::Oid owner = 0;
  catalog::Oid local = 0;
  bool partitioned = false;
  bool generated = false;
};

void CheckTargetColumns(const catalog::PublishedTable& table,
                        std::span<const std::string> missing,
                        std::span<const std::string> generated);

class ScopedJob {
 public:
  template<typename Func>
  explicit ScopedJob(Func&& func)
    : _job{irs::AsyncRuntime::Get().Run(std::forward<Func>(func))} {}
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
  void Fail(const irs::pg::SqlErrorData& error);
  void Fail(int errcode, std::string message);
  void ApplyFailed(irs::pg::SqlErrorData error);
  const catalog::ObjectPtr& LookupRelation(
    const catalog::PublishedTable& name) const;
  const catalog::ObjectPtr& LookupTable(
    const catalog::PublishedTable& name) const;
  void Advance(catalog::ProgressChange change) const;
  int64_t RunPrepared(duckdb::PreparedStatement& prepared);
  void Run(std::unique_ptr<duckdb::SQLStatement> statement);
  void Truncate(std::span<const catalog::PublishedTable> tables,
                const TruncateMessage& message, catalog::Oid owner);
  void UseRole(catalog::Oid table_owner);

  bool InBlock() const noexcept {
    return _conn && !_conn->context->Session().AutoCommit();
  }
  void OpenBlock() { _conn->context->Session().OpenImplicitBlock(); }
  bool CommitBlock();
  void RollbackBlock();

  ReplicationTarget _target;
  irs::pg::Connection _publisher;
  std::optional<duckdb::Connection> _conn;
  network::CancelToken _token;
  ConnectionContext* _connection_ctx = nullptr;
  std::atomic<bool> _disable_requested{false};
  std::atomic<bool> _transient{false};
  std::atomic<bool> _interrupted{false};
  irs::pg::SqlErrorData _error;
  irs::pg::SqlErrorData _apply_error;

 private:
  void BeginSync(SyncTable& table);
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
