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

#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>

#include <atomic>
#include <cstdint>
#include "server/session/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "server/session/progress/striped_counters.hpp"

namespace sdb::pg {

enum class ProgressCommand : int64_t {
  None = 0,
  CopyFrom,
  CopyTo,
  CreateIndex,
  CreateTableAs,
  Vacuum,
  Reindex,
  BaseBackup,
};

enum class ProgressIoType : int64_t {
  None = 0,
  File,
  Program,
  Pipe,
  Callback,
};

namespace progress_phase {

enum class CreateIndex : int64_t {
  Initializing = 1,
  BuildingIndex = 2,
  Committing = 3,
  Finalizing = 4,
};

enum class CreateTableAs : int64_t {
  Ingesting = 1,
  Committing = 2,
  Finalizing = 3,
};

enum class Vacuum : int64_t {
  Initializing = 0,
  VacuumingIndexes = 2,
};

enum class Reindex : int64_t {
  WaitingForReindex = 1,
  Refreshing = 2,
};

enum class BaseBackup : int64_t {
  Initializing = 1,
  WaitingForCheckpoint = 2,
  WaitingForCommits = 3,
};

}  // namespace progress_phase

std::string_view ProgressCommandName(ProgressCommand command);
std::string_view ProgressIoTypeName(ProgressIoType type);
std::string_view ProgressPhaseName(ProgressCommand command, int64_t phase);

// Command-specific counters for the currently executing statement, written
// directly by the execution paths that know the real numbers (wire COPY
// collector, insert/CTAS/CREATE INDEX sinks, VACUUM/ANALYZE) and read by
// sdb_progress snapshots.
struct ProgressMetrics {
  std::atomic_int64_t command{0};
  std::atomic_int64_t io_type{0};
  std::atomic_int64_t relid{0};
  std::atomic_int64_t current_relid{0};
  static constexpr size_t kTuples = 0;
  static constexpr size_t kBytes = 1;

  std::atomic_int64_t phase{0};
  StripedCounters processed;
  std::atomic_int64_t bytes_total{0};
  std::atomic_int64_t tuples_total{0};
  std::atomic_int64_t stage{0};
  std::atomic_int64_t stages_total{0};
  std::atomic_int64_t step{0};
  std::atomic_int64_t steps_total{0};
  std::atomic_int64_t items_processed{0};
  std::atomic_int64_t items_total{0};

  void SetCommand(ProgressCommand c) {
    command.store(std::to_underlying(c), std::memory_order_relaxed);
  }
  void SetIoType(ProgressIoType t) {
    io_type.store(std::to_underlying(t), std::memory_order_relaxed);
  }
  template<typename Phase>
  void SetPhase(Phase p) {
    phase.store(std::to_underlying(p), std::memory_order_relaxed);
  }
  static void Set(std::atomic<int64_t>& slot, int64_t value) {
    slot.store(value, std::memory_order_relaxed);
  }
  static void Add(std::atomic<int64_t>& slot, int64_t delta) {
    slot.fetch_add(delta, std::memory_order_relaxed);
  }
  void AddTuples(int64_t tuples) noexcept { processed.Add({tuples}); }
  void AddProcessed(int64_t tuples, int64_t bytes) noexcept {
    processed.Add({tuples, bytes});
  }
  int64_t Tuples() const noexcept { return processed.Read(kTuples); }
  int64_t Bytes() const noexcept { return processed.Read(kBytes); }

  void Reset();
};

enum class BackendState : uint8_t {
  Idle,
  Active,
  IdleInTransaction,
  IdleInTransactionAborted,
};

BackendState IdleState(duckdb::TransactionContext& transaction);

struct BackendStatus {
  BackendState state{BackendState::Idle};
  int64_t xact_start_us{0};
  int64_t query_start_us{0};
  int64_t state_change_us{0};
};

class BackendStatusEntry {
 public:
  void Write(const BackendStatus& status) noexcept;
  BackendStatus Read() const noexcept;

 private:
  std::atomic<uint32_t> _changes{0};
  std::atomic<BackendState> _state{BackendState::Idle};
  std::atomic<int64_t> _xact_start_us{0};
  std::atomic<int64_t> _query_start_us{0};
  std::atomic<int64_t> _state_change_us{0};
};

// One row of sdb_progress: a live connection. Immutable identity fields are
// set at registration; query + ctx are guarded by mu (the same detach pattern
// as CancelToken: a snapshotting thread must never touch the ClientContext
// after the owning session started tearing down).
struct ClientNetwork {
  std::string address;
  std::string hostname;
  int32_t port = -1;
  std::string server_address;
  int32_t server_port = -1;
  bool ssl = false;
  std::string ssl_version;
  std::string ssl_cipher;
  int32_t ssl_bits = 0;
  std::string ssl_client_dn;
  std::string ssl_client_serial;
  std::string ssl_issuer_dn;
};

struct ProgressSource {
  int32_t pid{0};
  int64_t datid{0};
  bool client_backend{false};
  duckdb::idx_t role{0};
  std::string user;
  std::string database;
  int64_t backend_start_us{0};
  std::shared_ptr<const ClientNetwork> network;

  absl::Mutex mu;
  std::string query;
  std::string application_name;
  duckdb::ClientContext* ctx{nullptr};

  BackendStatusEntry status;
  std::atomic<int64_t> xact_commit{0};
  std::atomic<int64_t> xact_rollback{0};
  ProgressMetrics metrics;

  void BeginQuery(std::string_view query_text, int64_t start_us,
                  bool continues);
  void ReportIdle(BackendState state);
  void SetApplicationName(std::string_view name);
  void Detach();
};

struct DatabaseStats {
  int64_t xact_commit{0};
  int64_t xact_rollback{0};
  int64_t sessions{0};
  int64_t session_time_us{0};
};

struct ProgressSnapshot {
  int32_t pid{0};
  int64_t datid{0};
  duckdb::idx_t role{0};
  bool client_backend{false};
  std::string user;
  std::string database;
  std::string query;
  std::string application_name;
  std::shared_ptr<const ClientNetwork> network;
  int64_t backend_start_us{0};
  BackendStatus status;
  double percent{-1};
  int64_t rows_processed{0};
  int64_t rows_total{0};
  int64_t command{0};
  int64_t io_type{0};
  int64_t relid{0};
  int64_t current_relid{0};
  int64_t phase{0};
  int64_t bytes_processed{0};
  int64_t bytes_total{0};
  int64_t tuples_processed{0};
  int64_t tuples_total{0};
  int64_t stage{0};
  int64_t stages_total{0};
  int64_t step{0};
  int64_t steps_total{0};
  int64_t items_processed{0};
  int64_t items_total{0};
};

class ProgressRegistry {
 public:
  static ProgressRegistry& Instance() {
    static ProgressRegistry gInstance;
    return gInstance;
  }

  void Register(std::shared_ptr<ProgressSource> source);
  void Unregister(ProgressSource* source);

  std::vector<ProgressSnapshot> GetSnapshots() const;

  DatabaseStats GetDatabaseStats(int64_t datid) const;
  void CollectTransactions(ProgressSource& source);
  void ForgetDatabase(int64_t datid);

  size_t OtherSessions(int64_t datid, int32_t pid, absl::Duration wait) const;
  size_t SessionsOf(duckdb::idx_t role) const;
  size_t SessionsIn(int64_t datid) const;
  irs::containers::FlatHashMap<int64_t, int32_t> BackendsPerDatabase() const;

 private:
  mutable absl::Mutex _mu;
  irs::containers::FlatHashMap<const ProgressSource*,
                               std::shared_ptr<ProgressSource>>
    _sources;
  irs::containers::FlatHashMap<int64_t, DatabaseStats> _ended_stats;
};

class [[nodiscard]] ProgressRegistration {
 public:
  ProgressRegistration() = default;
  explicit ProgressRegistration(std::shared_ptr<ProgressSource> source);
  ProgressRegistration(ProgressRegistration&& other) noexcept = default;
  ProgressRegistration& operator=(ProgressRegistration&& other) noexcept;
  ~ProgressRegistration();

 private:
  void Close() noexcept;

  std::shared_ptr<ProgressSource> _source;
};

}  // namespace sdb::pg
