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

#include "pg/progress_registry.h"

#include <absl/algorithm/container.h>

#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/valid_checker.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/transaction/meta_transaction.hpp>
#include <iresearch/utils/assert.hpp>

namespace sdb::pg {

std::string_view ProgressCommandName(ProgressCommand command) {
  switch (command) {
    case ProgressCommand::None:
      return "";
    case ProgressCommand::CopyFrom:
      return "COPY FROM";
    case ProgressCommand::CopyTo:
      return "COPY TO";
    case ProgressCommand::CreateIndex:
      return "CREATE INDEX";
    case ProgressCommand::CreateTableAs:
      return "CREATE TABLE AS";
    case ProgressCommand::Vacuum:
      return "VACUUM";
    case ProgressCommand::Reindex:
      return "REINDEX";
    case ProgressCommand::BaseBackup:
      return "BASEBACKUP";
  }
  return "";
}

std::string_view ProgressIoTypeName(ProgressIoType type) {
  switch (type) {
    case ProgressIoType::None:
      return "";
    case ProgressIoType::File:
      return "FILE";
    case ProgressIoType::Program:
      return "PROGRAM";
    case ProgressIoType::Pipe:
      return "PIPE";
    case ProgressIoType::Callback:
      return "CALLBACK";
  }
  return "";
}

std::string_view ProgressPhaseName(ProgressCommand command, int64_t phase) {
  switch (command) {
    case ProgressCommand::CreateIndex:
      switch (static_cast<progress_phase::CreateIndex>(phase)) {
        case progress_phase::CreateIndex::Initializing:
          return "initializing";
        case progress_phase::CreateIndex::BuildingIndex:
          return "building index";
        case progress_phase::CreateIndex::Committing:
          return "committing";
        case progress_phase::CreateIndex::Finalizing:
          return "finalizing";
      }
      return "";
    case ProgressCommand::CreateTableAs:
      switch (static_cast<progress_phase::CreateTableAs>(phase)) {
        case progress_phase::CreateTableAs::Ingesting:
          return "ingesting";
        case progress_phase::CreateTableAs::Committing:
          return "committing";
        case progress_phase::CreateTableAs::Finalizing:
          return "finalizing";
      }
      return "";
    case ProgressCommand::Vacuum:
      switch (static_cast<progress_phase::Vacuum>(phase)) {
        case progress_phase::Vacuum::Initializing:
          return "initializing";
        case progress_phase::Vacuum::VacuumingIndexes:
          return "vacuuming indexes";
      }
      return "";
    case ProgressCommand::Reindex:
      switch (static_cast<progress_phase::Reindex>(phase)) {
        case progress_phase::Reindex::WaitingForReindex:
          return "waiting for running reindex";
        case progress_phase::Reindex::Refreshing:
          return "refreshing index";
      }
      return "";
    case ProgressCommand::BaseBackup:
      switch (static_cast<progress_phase::BaseBackup>(phase)) {
        case progress_phase::BaseBackup::Initializing:
          return "initializing";
        case progress_phase::BaseBackup::WaitingForCheckpoint:
          return "waiting for checkpoint to finish";
        case progress_phase::BaseBackup::WaitingForCommits:
          return "waiting for in-flight commits";
      }
      return "";
    default:
      return "";
  }
}

void ProgressMetrics::Reset() {
  for (auto* slot : {&command, &io_type, &relid, &current_relid, &phase,
                     &bytes_total, &tuples_total, &stage, &stages_total, &step,
                     &steps_total, &items_processed, &items_total}) {
    slot->store(0, std::memory_order_relaxed);
  }
  processed.Reset();
}

BackendState IdleState(duckdb::TransactionContext& transaction) {
  if (transaction.IsAutoCommit()) {
    return BackendState::Idle;
  }
  if (transaction.HasActiveTransaction() &&
      duckdb::ValidChecker::IsInvalidated(transaction.ActiveTransaction())) {
    return BackendState::IdleInTransactionAborted;
  }
  return BackendState::IdleInTransaction;
}

void BackendStatusEntry::Write(const BackendStatus& status) noexcept {
  const auto changes = _changes.load(std::memory_order_relaxed);
  _changes.store(changes + 1, std::memory_order_relaxed);
  std::atomic_thread_fence(std::memory_order_release);
  _state.store(status.state, std::memory_order_relaxed);
  _xact_start_us.store(status.xact_start_us, std::memory_order_relaxed);
  _query_start_us.store(status.query_start_us, std::memory_order_relaxed);
  _state_change_us.store(status.state_change_us, std::memory_order_relaxed);
  _changes.store(changes + 2, std::memory_order_release);
}

BackendStatus BackendStatusEntry::Read() const noexcept {
  for (;;) {
    const auto changes = _changes.load(std::memory_order_acquire);
    const BackendStatus status{
      .state = _state.load(std::memory_order_relaxed),
      .xact_start_us = _xact_start_us.load(std::memory_order_relaxed),
      .query_start_us = _query_start_us.load(std::memory_order_relaxed),
      .state_change_us = _state_change_us.load(std::memory_order_relaxed),
    };
    std::atomic_thread_fence(std::memory_order_acquire);
    if (changes % 2 == 0 &&
        _changes.load(std::memory_order_relaxed) == changes) {
      return status;
    }
  }
}

void ProgressSource::BeginQuery(std::string_view query_text, int64_t start_us,
                                bool continues) {
  metrics.Reset();
  const auto previous = status.Read();
  absl::MutexLock lock{&mu};
  query = query_text;
  status.Write({
    .state = BackendState::Active,
    .xact_start_us = continues && previous.xact_start_us != 0
                       ? previous.xact_start_us
                       : start_us,
    .query_start_us = start_us,
    .state_change_us = start_us,
  });
}

void ProgressSource::ReportIdle(BackendState state) {
  SDB_ASSERT(state != BackendState::Active);
  const auto previous = status.Read();
  status.Write({
    .state = state,
    .xact_start_us =
      state == BackendState::IdleInTransaction ? previous.xact_start_us : 0,
    .query_start_us = previous.query_start_us,
    .state_change_us = duckdb::Timestamp::GetCurrentTimestamp().value,
  });
}

namespace {

void AddSessionStats(DatabaseStats& stats, const ProgressSource& source,
                     int64_t until_us) {
  if (!source.client_backend) {
    return;
  }
  ++stats.sessions;
  stats.session_time_us +=
    std::max<int64_t>(until_us - source.backend_start_us, 0);
}

void TakeTransactions(DatabaseStats& stats, ProgressSource& source) {
  stats.xact_commit +=
    source.xact_commit.exchange(0, std::memory_order_relaxed);
  stats.xact_rollback +=
    source.xact_rollback.exchange(0, std::memory_order_relaxed);
}

}  // namespace

void ProgressSource::SetApplicationName(std::string_view name) {
  absl::MutexLock lock{&mu};
  application_name = name;
}

void ProgressSource::Detach() {
  absl::MutexLock lock{&mu};
  ctx = nullptr;
}

void ProgressRegistry::Register(std::shared_ptr<ProgressSource> source) {
  absl::MutexLock lock{&_mu};
  _sources.emplace(source.get(), std::move(source));
}

void ProgressRegistry::Unregister(ProgressSource* source) {
  const auto now = duckdb::Timestamp::GetCurrentTimestamp().value;
  absl::MutexLock lock{&_mu};
  auto& stats = _ended_stats[source->datid];
  TakeTransactions(stats, *source);
  AddSessionStats(stats, *source, now);
  _sources.erase(source);
}

void ProgressRegistry::CollectTransactions(ProgressSource& source) {
  absl::MutexLock lock{&_mu};
  SDB_ASSERT(!_sources.contains(&source));
  if (const auto it = _ended_stats.find(source.datid);
      it != _ended_stats.end()) {
    TakeTransactions(it->second, source);
  }
}

DatabaseStats ProgressRegistry::GetDatabaseStats(int64_t datid) const {
  const auto now = duckdb::Timestamp::GetCurrentTimestamp().value;
  absl::MutexLock lock{&_mu};
  DatabaseStats stats;
  if (const auto it = _ended_stats.find(datid); it != _ended_stats.end()) {
    stats = it->second;
  }
  for (const auto& [_, source] : _sources) {
    if (source->datid == datid) {
      stats.xact_commit += source->xact_commit.load(std::memory_order_relaxed);
      stats.xact_rollback +=
        source->xact_rollback.load(std::memory_order_relaxed);
      AddSessionStats(stats, *source, now);
    }
  }
  return stats;
}

void ProgressRegistry::ForgetDatabase(int64_t datid) {
  absl::MutexLock lock{&_mu};
  _ended_stats.erase(datid);
}

ProgressRegistration::ProgressRegistration(
  std::shared_ptr<ProgressSource> source)
  : _source{std::move(source)} {
  ProgressRegistry::Instance().Register(_source);
}

ProgressRegistration& ProgressRegistration::operator=(
  ProgressRegistration&& other) noexcept {
  if (this != &other) {
    Close();
    _source = std::move(other._source);
  }
  return *this;
}

ProgressRegistration::~ProgressRegistration() { Close(); }

void ProgressRegistration::Close() noexcept {
  if (_source) {
    _source->Detach();
    ProgressRegistry::Instance().Unregister(_source.get());
    _source.reset();
  }
}

size_t ProgressRegistry::OtherSessions(int64_t datid, int32_t pid,
                                       absl::Duration wait) const {
  const auto count = [&] {
    return static_cast<size_t>(
      absl::c_count_if(_sources, [&](const auto& entry) {
        return entry.second->client_backend && entry.second->datid == datid &&
               entry.second->pid != pid;
      }));
  };
  const auto none = [&] { return count() == 0; };
  duckdb::TaskScheduler::BlockingScope blocking;
  absl::MutexLock lock{&_mu};
  _mu.AwaitWithTimeout(absl::Condition{&none}, wait);
  return count();
}

size_t ProgressRegistry::SessionsOf(duckdb::idx_t role) const {
  absl::MutexLock lock{&_mu};
  return static_cast<size_t>(absl::c_count_if(_sources, [&](const auto& entry) {
    return entry.second->client_backend && entry.second->role == role;
  }));
}

size_t ProgressRegistry::SessionsIn(int64_t datid) const {
  absl::MutexLock lock{&_mu};
  return static_cast<size_t>(absl::c_count_if(_sources, [&](const auto& entry) {
    return entry.second->client_backend && entry.second->datid == datid;
  }));
}

irs::containers::FlatHashMap<int64_t, int32_t>
ProgressRegistry::BackendsPerDatabase() const {
  irs::containers::FlatHashMap<int64_t, int32_t> backends;
  absl::MutexLock lock{&_mu};
  for (const auto& [_, source] : _sources) {
    ++backends[source->datid];
  }
  return backends;
}

std::vector<ProgressSnapshot> ProgressRegistry::GetSnapshots() const {
  std::vector<std::shared_ptr<ProgressSource>> sources;
  {
    absl::MutexLock lock{&_mu};
    sources.reserve(_sources.size());
    for (const auto& [_, source] : _sources) {
      sources.push_back(source);
    }
  }

  std::vector<ProgressSnapshot> result;
  result.reserve(sources.size());
  for (const auto& source : sources) {
    auto& s = result.emplace_back();
    s.pid = source->pid;
    s.datid = source->datid;
    s.role = source->role;
    s.client_backend = source->client_backend;
    s.user = source->user;
    s.database = source->database;
    s.backend_start_us = source->backend_start_us;
    s.network = source->network;

    const auto& m = source->metrics;
    s.command = m.command.load(std::memory_order_relaxed);
    s.io_type = m.io_type.load(std::memory_order_relaxed);
    s.relid = m.relid.load(std::memory_order_relaxed);
    s.current_relid = m.current_relid.load(std::memory_order_relaxed);
    s.phase = m.phase.load(std::memory_order_relaxed);
    s.bytes_processed = m.Bytes();
    s.bytes_total = m.bytes_total.load(std::memory_order_relaxed);
    s.tuples_processed = m.Tuples();
    s.tuples_total = m.tuples_total.load(std::memory_order_relaxed);
    s.stage = m.stage.load(std::memory_order_relaxed);
    s.stages_total = m.stages_total.load(std::memory_order_relaxed);
    s.step = m.step.load(std::memory_order_relaxed);
    s.steps_total = m.steps_total.load(std::memory_order_relaxed);
    s.items_processed = m.items_processed.load(std::memory_order_relaxed);
    s.items_total = m.items_total.load(std::memory_order_relaxed);

    absl::MutexLock lock{&source->mu};
    s.query = source->query;
    s.application_name = source->application_name;
    s.status = source->status.Read();
    if (source->ctx && s.status.state == BackendState::Active) {
      auto progress = source->ctx->GetQueryProgress();
      s.percent = progress.GetPercentage();
      s.rows_processed = static_cast<int64_t>(progress.GetRowsProcessed());
      s.rows_total = static_cast<int64_t>(progress.GetTotalRowsToProcess());
    }
  }
  return result;
}

}  // namespace sdb::pg
