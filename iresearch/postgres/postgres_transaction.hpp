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

#include <absl/base/thread_annotations.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/source.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/postgres/postgres_source.hpp"

namespace sdb::remote {

class ConnectionUser {
 public:
  virtual void LetGo() = 0;
  virtual void Abandon() noexcept = 0;

 protected:
  ~ConnectionUser() = default;
};

class PostgresTransaction final {
 public:
  PostgresTransaction(PostgresSource& source, catalog::RemoteState& state,
                      bool read_only) noexcept
    : _source{source}, _state{state}, _read_only{read_only} {}

  PostgresSource& Source() const noexcept { return _source; }
  absl::Mutex& Mutex() noexcept ABSL_LOCK_RETURNED(_mutex) { return _mutex; }

  PostgresConnection& Use(duckdb::ClientContext& context, ConnectionUser* user)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void Leave(const ConnectionUser& user) noexcept
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void Changes(const catalog::RemotePath& path)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void ChangesAnything() noexcept ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    _changes_anything = !_read_only;
  }
  uint64_t Change(duckdb::ClientContext& context,
                  const catalog::RemotePath& path, std::string_view sql)
    ABSL_LOCKS_EXCLUDED(_mutex);

  bool HasChanged(const catalog::RemoteObject& object)
    ABSL_LOCKS_EXCLUDED(_mutex) {
    absl::MutexLock lock{&_mutex};
    return Changed(object);
  }

  std::string Share(duckdb::ClientContext& context,
                    const catalog::RemoteObject& object)
    ABSL_LOCKS_EXCLUDED(_mutex);
  PostgresPool::Lease Reader(duckdb::ClientContext& context,
                             std::string_view snapshot, bool always);
  PostgresPool::Lease Outside(duckdb::ClientContext& context)
    ABSL_LOCKS_EXCLUDED(_mutex);
  void Fetch(duckdb::ClientContext& context,
             const catalog::RemoteObject& object,
             absl::FunctionRef<void(PostgresConnection&)> run)
    ABSL_LOCKS_EXCLUDED(_mutex);

  catalog::CommitResult Commit() ABSL_LOCKS_EXCLUDED(_mutex);
  void Rollback() noexcept ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  bool Changed(const catalog::RemoteObject& object) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool Shares(const catalog::RemoteObject& object) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    return _source.SharesSnapshots() && !Changed(object);
  }
  std::string Snapshot(duckdb::ClientContext& context)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  PostgresPool::Lease Fetcher(duckdb::ClientContext& context,
                              const catalog::RemoteObject& object)
    ABSL_LOCKS_EXCLUDED(_mutex);

  PostgresSource& _source;
  catalog::RemoteState& _state;
  absl::Mutex _mutex;
  PostgresPool::Lease _connection ABSL_GUARDED_BY(_mutex);
  ConnectionUser* _user ABSL_GUARDED_BY(_mutex) = nullptr;
  std::string _snapshot ABSL_GUARDED_BY(_mutex);
  std::vector<PostgresPool::Lease> _fetchers ABSL_GUARDED_BY(_mutex);
  std::vector<catalog::RemotePath> _changed ABSL_GUARDED_BY(_mutex);
  bool _changes_anything ABSL_GUARDED_BY(_mutex) = false;
  const bool _read_only;
};

}  // namespace sdb::remote
