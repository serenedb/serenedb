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

#include "iresearch/postgres/postgres_transaction.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <iresearch/common/types/value.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string_view>
#include <utility>

#include "iresearch/postgres/postgres_types.hpp"

namespace sdb::remote {
namespace {

std::string_view LevelOf(PostgresIsolation isolation) noexcept {
  switch (isolation) {
    case PostgresIsolation::ReadCommitted:
      return "READ COMMITTED";
    case PostgresIsolation::RepeatableRead:
      return "REPEATABLE READ";
    case PostgresIsolation::Serializable:
      return "SERIALIZABLE";
  }
}

std::string Timeouts(duckdb::ClientContext& context) {
  std::string sql;
  const auto append = [&](std::string_view setting, std::string_view name) {
    duckdb::Value value;
    if (context.TryGetCurrentSetting(duckdb::Identifier{setting}, value) &&
        !value.IsNull()) {
      absl::StrAppend(&sql, ";\nSET ", name, "=",
                      duckdb::UIntegerValue::Get(value));
    }
  };
  append("pg_statement_timeout_millis", "statement_timeout");
  append("pg_idle_in_transaction_timeout_millis",
         "idle_in_transaction_session_timeout");
  return sql;
}

}  // namespace

PostgresConnection& PostgresTransaction::Use(duckdb::ClientContext& context,
                                             ConnectionUser* user) {
  if (_user && _user != user) {
    std::exchange(_user, nullptr)->LetGo();
  }
  if (!_connection) {
    _connection = _source.Take(context, *_state.server);
    const auto isolation = _source.Settings().isolation;
    if (isolation != PostgresIsolation::ReadCommitted) {
      _state.as_of = _source.Known().Now();
    }
    _connection->Before(absl::StrCat("BEGIN TRANSACTION ISOLATION LEVEL ",
                                     LevelOf(isolation),
                                     _read_only ? " READ ONLY" : "",
                                     Timeouts(context)));
  }
  _user = user;
  return *_connection;
}

void PostgresTransaction::Leave(const ConnectionUser& user) noexcept {
  if (_user == &user) {
    _user = nullptr;
  }
}

void PostgresTransaction::Changes(const catalog::RemotePath& path) {
  if (!absl::c_linear_search(_changed, path)) {
    _changed.push_back(path);
  }
}

uint64_t PostgresTransaction::Change(duckdb::ClientContext& context,
                                     const catalog::RemotePath& path,
                                     std::string_view sql) {
  const duckdb::TaskScheduler::BlockingScope blocking;
  absl::MutexLock lock{&_mutex};
  Changes(path);
  return Use(context, nullptr).Run(sql).AffectedRows();
}

bool PostgresTransaction::Shares(const catalog::RemoteObject& object) const {
  if (_changes_anything || !_source.SharesSnapshots()) {
    return false;
  }
  return static_cast<const PostgresOwn&>(*object.own).plain_table
           ? absl::c_none_of(_changed,
                             [&](const catalog::RemotePath& path) {
                               return path.size() <= object.path.size() &&
                                      std::equal(path.begin(), path.end(),
                                                 object.path.begin());
                             })
           : _changed.empty();
}

std::string PostgresTransaction::Snapshot(duckdb::ClientContext& context) {
  if (_snapshot.empty() ||
      _source.Settings().isolation == PostgresIsolation::ReadCommitted) {
    _snapshot = Use(context, nullptr)
                  .Run("SELECT pg_export_snapshot()")
                  .Value(0, 0);
  }
  return _snapshot;
}

std::string PostgresTransaction::Share(duckdb::ClientContext& context,
                                       const catalog::RemoteObject& object) {
  absl::MutexLock lock{&_mutex};
  return Shares(object) ? Snapshot(context) : std::string{};
}

PostgresPool::Lease PostgresTransaction::Reader(duckdb::ClientContext& context,
                                                std::string_view snapshot,
                                                bool always) {
  auto reader = always ? _source.Take(context, *_state.server)
                       : _source.TryTake(context, *_state.server);
  if (reader) {
    reader->Before(absl::StrCat(
      "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;\n"
      "SET TRANSACTION SNAPSHOT '",
      snapshot, "'", Timeouts(context)));
  }
  return reader;
}

PostgresPool::Lease PostgresTransaction::Outside(
  duckdb::ClientContext& context) {
  if (_read_only) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
      ERR_MSG("cannot run a statement outside of a transaction on server \"",
              _state.server->header.name, "\""),
      ERR_DETAIL("The server is read-only, which only a transaction can "
                 "guarantee."));
  }
  {
    absl::MutexLock lock{&_mutex};
    if (_connection) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
        ERR_MSG("cannot run a statement outside of a transaction on server \"",
                _state.server->header.name, "\""),
        ERR_DETAIL("The current transaction has used the server already."));
    }
  }
  return _source.Take(context, *_state.server);
}

PostgresPool::Lease PostgresTransaction::Fetcher(
  duckdb::ClientContext& context, const catalog::RemoteObject& object) {
  std::string snapshot;
  {
    absl::MutexLock lock{&_mutex};
    if (!_fetchers.empty()) {
      auto fetcher = std::move(_fetchers.back());
      _fetchers.pop_back();
      return fetcher;
    }
    if (!Shares(object)) {
      return {};
    }
    snapshot = Snapshot(context);
  }
  return Reader(context, snapshot, false);
}

void PostgresTransaction::Fetch(
  duckdb::ClientContext& context, const catalog::RemoteObject& object,
  absl::FunctionRef<void(PostgresConnection&)> run) {
  if (_mutex.TryLock()) {
    const absl::Cleanup unlock =
      [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) { _mutex.Unlock(); };
    if (!_user) {
      run(Use(context, nullptr));
      return;
    }
  }
  if (auto fetcher = Fetcher(context, object)) {
    run(*fetcher);
    absl::MutexLock lock{&_mutex};
    _fetchers.push_back(std::move(fetcher));
    return;
  }
  absl::MutexLock lock{&_mutex};
  run(Use(context, nullptr));
}

catalog::CommitResult PostgresTransaction::Commit() {
  std::vector<PostgresPool::Lease> fetchers;
  PostgresPool::Lease connection;
  bool wrote = false;
  {
    absl::MutexLock lock{&_mutex};
    if (_user) {
      std::exchange(_user, nullptr)->LetGo();
    }
    fetchers.swap(_fetchers);
    connection = std::move(_connection);
    wrote = _changes_anything || !_changed.empty();
  }
  return connection ? connection->Commit(wrote) : catalog::CommitResult::Done;
}

void PostgresTransaction::Rollback() noexcept {
  std::vector<PostgresPool::Lease> fetchers;
  PostgresPool::Lease connection;
  absl::MutexLock lock{&_mutex};
  if (_user) {
    std::exchange(_user, nullptr)->Abandon();
  }
  fetchers.swap(_fetchers);
  connection = std::move(_connection);
}

}  // namespace sdb::remote
