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

#include "server/catalog/transactions.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/status/statusor.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <ranges>
#include <string>
#include <utility>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "server/app/async_runtime.hpp"
#include "server/app/lifecycle.hpp"
#include "server/catalog/log/record.hpp"
#include "server/catalog/sequence.hpp"
#include "server/storage/backup/pins.hpp"
#include "server/storage/log/wal_recovery.hpp"
#include "server/storage/maintenance/loop.hpp"
#include "server/storage/version_chain_impl.hpp"

namespace sdb::catalog {
namespace {

constexpr size_t kVersionBytes = size_t{32} << 10;
constexpr uint64_t kLowOids = kFirstSessionOid - (uint64_t{1} << 28);
constexpr uint64_t kLowOidsEvery = uint64_t{1} << 20;

absl::StatusOr<std::optional<Transactions::Checkpoint>> Capture(
  Transactions& transactions, std::vector<search::TableSnapshot>& tables,
  bool changed_only, duckdb::ClientContext* context) {
  auto& log = *transactions.GetLog();
  Transactions::Checkpoint checkpoint;
  {
    const CommittedView view;
    const auto end = transactions.CommitEnd(view.Snapshot());
    if (changed_only && (!end || *end <= log.Covered())) {
      return std::nullopt;
    }
    checkpoint.covered = std::max(end.value_or(Log::Position{}), log.Covered());
    SDB_PARK_ONCE_ON_FAILURE("pause_cover_before_collect");
    tables = search::CaptureSnapshot(view);
    for (const auto& [store, _] : tables) {
      if (store->IsBroken()) {
        return absl::FailedPreconditionError(absl::StrCat(
          "table ", store->GetId(),
          " could not be read when the server started, and its rows are only "
          "in the WAL: restore its files and start the server again, or drop "
          "the table"));
      }
    }
    checkpoint.records =
      CatalogRecords(view.Catalog(), view.Snapshot(), UnreleasedLocations());
  }
  checkpoint.oids = transactions.PeekOid();
  SDB_PARK_ONCE_ON_FAILURE("pause_cover_after_collect");
  checkpoint.records.append_range(search::SnapshotRecords(tables, context) |
                                  std::views::as_rvalue);
  checkpoint.files = search::SnapshotFiles(tables);
  checkpoint.file_ids.reserve(checkpoint.files.size());
  for (const auto& [id, _] : checkpoint.files) {
    checkpoint.file_ids.push_back(id);
  }
  absl::c_sort(checkpoint.file_ids);
  Pins::Get().AddSnapshot(checkpoint.files);
  log.Sync(checkpoint.covered.lsn);
  return checkpoint;
}

}  // namespace

size_t VersionBytes(const CatalogVersion&) noexcept { return kVersionBytes; }

void FailAfterPlace(Tick commit) noexcept {
  try {
    throw;
  } catch (const std::exception& e) {
    SDB_FATAL(GENERAL, "commit ", commit, " failed after taking its place: ",
              duckdb::ErrorData{e}.RawMessage());
  } catch (...) {
    SDB_FATAL(GENERAL, "commit ", commit, " failed after taking its place");
  }
}

SessionObjects::SessionObjects()
  : chain{std::make_shared<const CatalogVersion>()} {}

SessionObjects::~SessionObjects() {
  Transactions::Get().ReturnSessionOids(oid_blocks);
}

Oid SessionObjects::TakeOids() {
  const auto block = Transactions::Get().TakeSessionOids();
  absl::MutexLock lock{&commit_mutex};
  oid_blocks.push_back(block);
  return block;
}

WalkGuard::WalkGuard(WalkCounters& walks) noexcept {
  auto& transactions = Transactions::Get();
  for (;;) {
    const auto epoch = transactions.Epoch();
    auto& counter = walks.parity[epoch & 1];
    counter.fetch_add(1, std::memory_order_seq_cst);
    if (transactions.Epoch() == epoch) {
      _counter = &counter;
      return;
    }
    counter.fetch_sub(1, std::memory_order_release);
  }
}

CommittedView::CommittedView()
  : _slot{Transactions::Get().Join()},
    _snapshot{Transactions::Get().Acquire(_slot.snapshot)},
    _catalog{Transactions::Get().CatalogAt(_snapshot, _slot.walks).state} {}

CommittedView::~CommittedView() {
  auto& transactions = Transactions::Get();
  transactions.Leave(_slot);
  transactions.Ended(_snapshot);
}

Transactions& Transactions::Get() {
  static Transactions gTransactions;
  return gTransactions;
}

Transactions::Transactions() {
  _catalog.emplace(std::make_shared<const CatalogVersion>());
}

Transactions::~Transactions() = default;

Tick Transactions::LastPlaced() const {
  absl::MutexLock sequence{&_sequence_mutex};
  return _reserved_commit;
}

VersionPtr Transactions::Published() const {
  auto commit = _catalog_commit.load(std::memory_order_acquire);
  for (;;) {
    auto version = _catalog->Shared(commit, _shared_walks);
    const auto newest = _catalog_commit.load(std::memory_order_acquire);
    if (newest == commit) {
      return version;
    }
    commit = newest;
  }
}

Oid Transactions::NextOid() {
  const auto oid = _next_oid.fetch_add(1, std::memory_order_relaxed);
  if (oid >= kFirstSessionOid) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("this server has no object identifiers left"),
                    ERR_HINT("Export the databases and import them into a new "
                             "server."));
  }
  if (oid >= kLowOids && oid % kLowOidsEvery == 0) [[unlikely]] {
    SDB_WARN(GENERAL, "only ", kFirstSessionOid - oid,
             " object identifiers are left: export the databases and import "
             "them into a new server");
  }
  return static_cast<Oid>(oid);
}

void Transactions::LogOids() {
  auto logged = _logged_oid.load(std::memory_order_acquire);
  const auto used = _next_oid.load(std::memory_order_acquire);
  if (!_log || used <= logged) {
    return;
  }
  const auto next = std::min<uint64_t>(used + kOidsAhead, kFirstSessionOid);
  _log->Append(OidsRecord(next));
  while (logged < next && !_logged_oid.compare_exchange_weak(
                            logged, next, std::memory_order_release,
                            std::memory_order_relaxed)) {
  }
}

Oid Transactions::TakeSessionOids() {
  absl::MutexLock lock{&_walk_mutex};
  if (!_session_blocks.empty()) {
    const auto block = _session_blocks.back();
    _session_blocks.pop_back();
    return block;
  }
  if (_next_session_block ==
      (std::numeric_limits<Oid>::max() - kFirstSessionOid) / kSessionOidBlock) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("this server has no object identifiers left for the objects of "
              "sessions"));
  }
  return kFirstSessionOid + kSessionOidBlock * _next_session_block++;
}

void Transactions::ReturnSessionOids(std::span<const Oid> blocks) noexcept {
  absl::MutexLock lock{&_walk_mutex};
  _session_blocks.append_range(blocks);
}

void Transactions::Open(ServerDirectory directory, std::unique_ptr<Log> log,
                        VersionPtr version, uint64_t next_oid) {
  _directory = std::move(directory);
  _next_oid.store(next_oid, std::memory_order_relaxed);
  _logged_oid.store(next_oid, std::memory_order_relaxed);
  _refused_size.store(0, std::memory_order_relaxed);
  _catalog.emplace(std::move(version));
  absl::MutexLock sequence{&_sequence_mutex};
  _opened_commit = _reserved_commit;
  _opened_end = log ? log->End() : Log::Position{};
  _log = std::move(log);
}

void Transactions::CloseCatalog() {
  _catalog->Prune({}, _last_commit.load(std::memory_order_acquire));
  AdvanceEpoch();
  _catalog->FreeRetired();
  search::CloseStores();
  _catalog.emplace(std::make_shared<const CatalogVersion>());
}

void Transactions::Close() {
  absl::MutexLock sequence{&_sequence_mutex};
  _log.reset();
}

Transactions::Placed Transactions::Place(
  const std::optional<RecordBuffer>& record) {
  Placed placed;
  if (record && _log) {
    placed.range = _log->Reserve(record->PayloadBytes(), record->FileBytes());
    placed.end = placed.range.end;
  } else if (_log) {
    placed.end = _log->End();
  }
  placed.commit = ++_reserved_commit;
  _commit_end[placed.commit % kPublishRing] = placed.end;
  return placed;
}

void Transactions::Install(VersionPtr version, Tick commit) {
  _catalog->Publish(std::move(version), commit);
}

void Transactions::Write(const Placed& placed,
                         std::optional<RecordBuffer>& record) {
  if (!WriteRecord(placed, record)) {
    if (placed.end.lsn != 0) {
      _log->Sync(placed.end.lsn);
    }
    return;
  }
  SDB_IF_FAILURE("crash_after_catalog_before_data") { SDB_IMMEDIATE_ABORT(); }
  SDB_IF_FAILURE("crash_on_drop") { SDB_IMMEDIATE_ABORT(); }
  SDB_WAIT_ON_FAILURE("pause_after_catalog_decision");
}

bool Transactions::WriteRecord(const Placed& placed,
                               std::optional<RecordBuffer>& record) {
  if (placed.range.end.lsn == 0) {
    return false;
  }
  _log->Write(placed.range, *record);
  _log->Sync(placed.range.end.lsn);
  MaintainLog(placed.range.end);
  return true;
}

void Transactions::Publish(Tick commit, bool catalog, bool wait) {
  SDB_ASSERT(commit - LastCommit() < kPublishRing);
  if (catalog) {
    GarbageQueued(commit);
  }
  _ready[commit % kPublishRing].store(commit << 1 | uint64_t{catalog},
                                      std::memory_order_seq_cst);
  auto published = _last_commit.load(std::memory_order_seq_cst);
  bool advanced = false;
  for (;;) {
    const auto next = published + 1;
    const auto mark =
      _ready[next % kPublishRing].load(std::memory_order_seq_cst);
    if (mark >> 1 != next) {
      break;
    }
    if (mark & 1) {
      auto version = _catalog_commit.load(std::memory_order_relaxed);
      while (version < next && !_catalog_commit.compare_exchange_weak(
                                 version, next, std::memory_order_release,
                                 std::memory_order_relaxed)) {
      }
      SDB_PARK_ONCE_ON_FAILURE("pause_publish_after_catalog_version");
    }
    if (_last_commit.compare_exchange_weak(published, next,
                                           std::memory_order_seq_cst)) {
      published = next;
      advanced = true;
    }
  }
  if (advanced) {
    _last_commit.notify_all();
  }
  if (wait) {
    AwaitPublished(commit);
  }
  AfterCommit();
}

void Transactions::AwaitPublished(Tick commit) const {
  for (auto seen = _last_commit.load(std::memory_order_acquire); seen < commit;
       seen = _last_commit.load(std::memory_order_acquire)) {
    _last_commit.wait(seen, std::memory_order_acquire);
  }
}

std::optional<Log::Position> Transactions::CommitEnd(Tick commit) {
  absl::MutexLock sequence{&_sequence_mutex};
  if (commit <= _opened_commit) {
    return _opened_end;
  }
  if (_reserved_commit - commit >= kPublishRing) {
    return std::nullopt;
  }
  return _commit_end[commit % kPublishRing];
}

SessionSlot& Transactions::Link(std::unique_ptr<SessionSlot> owned) noexcept {
  auto* slot = owned.release();
  slot->next = _slots.load(std::memory_order_relaxed);
  while (!_slots.compare_exchange_weak(
    slot->next, slot, std::memory_order_release, std::memory_order_relaxed)) {
  }
  _live_slots.fetch_add(1, std::memory_order_relaxed);
  return *slot;
}

SessionSlot& Transactions::Join() {
  return Link(std::make_unique<SessionSlot>());
}

SessionSlot& Transactions::JoinSession(const Login& login) {
  auto slot = std::make_unique<SessionSlot>();
  slot->login.store(login.database, std::memory_order_relaxed);
  slot->place.store(login.database, std::memory_order_relaxed);
  slot->client = login.client;
  slot->process = login.process;
  slot->session = _last_session.fetch_add(1, std::memory_order_relaxed) + 1;
  return Link(std::move(slot));
}

void Transactions::Leave(SessionSlot& slot) noexcept {
  slot.snapshot.store(kNoSnapshot, std::memory_order_seq_cst);
  slot.held.store(kNoSnapshot, std::memory_order_seq_cst);
  if (slot.session != 0) {
    std::shared_ptr<SessionObjects> objects;
    {
      absl::MutexLock lock{&_walk_mutex};
      objects = std::move(slot.objects);
      slot.left.store(true, std::memory_order_release);
    }
    PlaceLeft();
  } else {
    slot.left.store(true, std::memory_order_release);
  }
  const auto live = _live_slots.fetch_sub(1, std::memory_order_relaxed) - 1;
  const auto dead = _dead_slots.fetch_add(1, std::memory_order_relaxed) + 1;
  if (dead > std::max(kMinDeadSlots, live)) {
    RequestCollect();
  }
}

void Transactions::SetObjects(SessionSlot& slot,
                              std::shared_ptr<SessionObjects> objects) {
  absl::MutexLock lock{&_walk_mutex};
  slot.objects = std::move(objects);
}

std::vector<SessionInfo> Transactions::Sessions() {
  std::vector<SessionInfo> sessions;
  absl::MutexLock lock{&_walk_mutex};
  WalkSlots([&](const SessionSlot& slot) {
    if (slot.session != 0) {
      sessions.push_back({
        .number = slot.session,
        .login = slot.login.load(std::memory_order_relaxed),
        .place = slot.place.load(std::memory_order_relaxed),
        .objects = slot.objects,
      });
    }
  });
  return sessions;
}

std::vector<std::shared_ptr<SessionObjects>> Transactions::OwnedObjects() {
  std::vector<std::shared_ptr<SessionObjects>> owned;
  absl::MutexLock lock{&_walk_mutex};
  WalkSlots([&](const SessionSlot& slot) {
    if (slot.objects) {
      owned.push_back(slot.objects);
    }
  });
  return owned;
}

bool Transactions::IsMarked(Oid place) {
  absl::MutexLock lock{&_walk_mutex};
  return absl::c_any_of(
    _marks, [&](const PlaceMark& mark) { return mark.place == place; });
}

bool Transactions::Mark(Oid place, Tick transaction) {
  absl::MutexLock lock{&_walk_mutex};
  for (const auto& mark : _marks) {
    if (mark.place == place) {
      return mark.transaction == transaction;
    }
  }
  _marks.push_back({.place = place, .transaction = transaction});
  _marked.store(true, std::memory_order_seq_cst);
  return true;
}

void Transactions::Unmark(Tick transaction) noexcept {
  absl::MutexLock lock{&_walk_mutex};
  std::erase_if(_marks, [&](const PlaceMark& mark) {
    return mark.transaction == transaction;
  });
  _marked.store(!_marks.empty(), std::memory_order_seq_cst);
}

std::vector<int32_t> Transactions::AwaitPlace(duckdb::ClientContext& context,
                                              Oid place,
                                              absl::Duration timeout) {
  std::vector<int32_t> processes;
  const auto left = [&] {
    processes.clear();
    absl::MutexLock lock{&_walk_mutex};
    WalkSlots([&](const SessionSlot& slot) {
      if (slot.client &&
          absl::c_any_of(std::array{&slot.login, &slot.place,
                                    &slot.place_before, &slot.place_next},
                         [&](const std::atomic<Oid>* in) {
                           return in->load(std::memory_order_seq_cst) == place;
                         })) {
        processes.push_back(slot.process);
      }
    });
    return processes.empty();
  };
  const auto ready = [&] { return left() || context.IsInterrupted(); };
  {
    duckdb::TaskScheduler::BlockingScope blocking;
    auto& mutex = duckdb::ClientContext::AwaitMutex();
    absl::MutexLock lock{&mutex};
    mutex.AwaitWithTimeout(absl::Condition{&ready}, timeout);
  }
  context.InterruptCheck();
  return processes;
}

void Transactions::PlaceLeft() noexcept {
  if (_marked.load(std::memory_order_seq_cst)) {
    duckdb::ClientContext::Notify();
  }
}

Tick Transactions::Acquire(std::atomic<Tick>& slot) noexcept {
  auto snapshot = _last_commit.load(std::memory_order_acquire);
  slot.store(snapshot, std::memory_order_seq_cst);
  for (;;) {
    const auto published = _last_commit.load(std::memory_order_seq_cst);
    if (published == snapshot) {
      return snapshot;
    }
    slot.store(published, std::memory_order_seq_cst);
    Ended(std::exchange(snapshot, published));
  }
}

void Transactions::Ended(Tick snapshot) noexcept {
  if (snapshot < _awaits_below.load(std::memory_order_seq_cst)) {
    RequestCollect();
  }
}

template<typename Fn>
void Transactions::WalkSlots(Fn&& fn) {
  SessionSlot* prev = nullptr;
  auto* slot = _slots.load(std::memory_order_acquire);
  while (slot) {
    auto* next = slot->next;
    if (!slot->left.load(std::memory_order_acquire)) {
      fn(*slot);
    } else if (prev) {
      prev->next = next;
      delete slot;
      _dead_slots.fetch_sub(1, std::memory_order_relaxed);
      slot = next;
      continue;
    } else if (auto* head = slot; _slots.compare_exchange_strong(
                 head, next, std::memory_order_acq_rel,
                 std::memory_order_acquire)) {
      delete slot;
      _dead_slots.fetch_sub(1, std::memory_order_relaxed);
      slot = next;
      continue;
    }
    prev = slot;
    slot = next;
  }
}

bool Transactions::Drained(uint64_t parity) {
  if (_shared_walks.parity[parity].load(std::memory_order_seq_cst) != 0) {
    return false;
  }
  bool drained = true;
  WalkSlots([&](const SessionSlot& slot) {
    drained =
      drained && slot.walks.parity[parity].load(std::memory_order_seq_cst) == 0;
  });
  return drained;
}

bool Transactions::AdvanceEpoch() {
  absl::MutexLock lock{&_walk_mutex};
  for (int flips = 0; flips < 2; ++flips) {
    const auto epoch = _epoch.load(std::memory_order_relaxed);
    if (!Drained((epoch + 1) & 1)) {
      return flips != 0;
    }
    _epoch.store(epoch + 1, std::memory_order_seq_cst);
    _safe_epoch.store(epoch - 1, std::memory_order_release);
  }
  return true;
}

Transactions::Running Transactions::RunningSnapshots() {
  absl::MutexLock lock{&_walk_mutex};
  Running running;
  running.published = _last_commit.load(std::memory_order_seq_cst);
  std::vector<Released> holders;
  const bool per_store = !_released.empty();
  WalkSlots([&](const SessionSlot& slot) {
    for (const auto* field : {&slot.snapshot, &slot.held}) {
      if (const auto snapshot = field->load(std::memory_order_seq_cst);
          snapshot != kNoSnapshot) {
        running.snapshots.push_back(snapshot);
        if (per_store) {
          holders.push_back({.slot = &slot, .snapshot = snapshot});
        }
      }
    }
  });
  irs::containers::SortUnique(running.snapshots);
  for (const auto& released : _released) {
    if (search::FindSnapshots(running.stores, released.store)) {
      continue;
    }
    auto& own = running.stores.emplace_back(search::StoreSnapshots{
      .store = released.store, .oldest = running.published});
    for (const auto& holder : holders) {
      if (absl::c_none_of(_released, [&](const Released& mine) {
            return mine.store == released.store && mine.slot == holder.slot &&
                   mine.snapshot == holder.snapshot;
          })) {
        own.running.push_back(holder.snapshot);
        own.oldest = std::min(own.oldest, holder.snapshot);
      }
    }
    irs::containers::SortUnique(own.running);
  }
  return running;
}

void Transactions::ReleaseVersions(Oid store, const SessionSlot& slot,
                                   std::span<const Tick> snapshots) {
  absl::MutexLock lock{&_walk_mutex};
  irs::containers::ReserveMore(_released, snapshots.size());
  for (const auto snapshot : snapshots) {
    _released.push_back({.store = store, .slot = &slot, .snapshot = snapshot});
  }
}

void Transactions::KeepVersions(const SessionSlot& slot) {
  absl::MutexLock lock{&_walk_mutex};
  std::erase_if(_released, [&](const Released& released) {
    return released.slot == &slot;
  });
}

Tick Transactions::RefreshOldest() {
  absl::MutexLock lock{&_walk_mutex};
  auto oldest = _last_commit.load(std::memory_order_seq_cst);
  WalkSlots([&](const SessionSlot& slot) {
    oldest = std::min({oldest, slot.snapshot.load(std::memory_order_seq_cst),
                       slot.held.load(std::memory_order_seq_cst)});
  });
  auto cached = _oldest.load(std::memory_order_relaxed);
  while (cached < oldest && !_oldest.compare_exchange_weak(
                              cached, oldest, std::memory_order_seq_cst)) {
  }
  return std::max(cached, oldest);
}

void Transactions::AfterCommit() noexcept {
  if (_garbage_commit.load(std::memory_order_relaxed) >
      _collected_commit.load(std::memory_order_relaxed)) {
    RequestCollect();
  }
}

void Transactions::RequestCollect() noexcept {
  auto* runtime = irs::Runtime::Find();
  if (!runtime || lifecycle::IsStopping()) {
    return;
  }
  auto state = _collect_state.load(std::memory_order_acquire);
  for (;;) {
    if (state == CollectState::Again) {
      return;
    }
    const auto next =
      state == CollectState::Idle ? CollectState::Running : CollectState::Again;
    if (_collect_state.compare_exchange_weak(
          state, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
      if (next == CollectState::Again) {
        return;
      }
      break;
    }
  }
  try {
    irs::AsyncRuntime::Get().Run([this] { RunCollector(); }).Detach();
  } catch (...) {
    _collect_state.store(CollectState::Idle, std::memory_order_release);
  }
}

void Transactions::RunCollector() noexcept {
  for (;;) {
    try {
      CollectGarbage();
    } catch (const std::exception& e) {
      SDB_WARN(GENERAL, "collecting garbage failed: ",
               duckdb::ErrorData{e}.RawMessage());
    }
    auto state = CollectState::Running;
    if (_collect_state.compare_exchange_strong(state, CollectState::Idle,
                                               std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
      return;
    }
    _collect_state.store(CollectState::Running, std::memory_order_release);
  }
}

void Transactions::CollectGarbage() {
  if (lifecycle::IsStopping()) {
    return;
  }
  for (auto oldest = RefreshOldest();;) {
    const auto running = RunningSnapshots();
    _collected_commit.store(running.published, std::memory_order_relaxed);
    const auto sessions = OwnedObjects();
    _catalog->Prune(running.snapshots, running.published);
    for (const auto& objects : sessions) {
      objects->chain.Prune(running.snapshots, running.published);
    }
    search::CleanupReleased(oldest, running.stores);
    search::PruneVersions(running.snapshots, running.published, running.stores);
    AdvanceEpoch();
    SDB_PARK_ONCE_ON_FAILURE("catalog_collect_before_free");
    bool walked = false;
    bool held = false;
    const auto free = [&](search::VersionChain<CatalogVersion>& chain) {
      walked = chain.FreeRetired() || walked;
      held = chain.HasOlder() || held;
    };
    free(*_catalog);
    for (const auto& objects : sessions) {
      free(objects->chain);
    }
    walked = search::FreeVersions() || walked;
    held = held || search::ReleasedPending();
    const auto awaits_below = [&] -> Tick {
      if (walked) {
        return kNoSnapshot;
      }
      return held ? oldest + 1 : 0;
    }();
    _awaits_below.store(awaits_below, std::memory_order_seq_cst);
    if (awaits_below == 0) {
      SDB_PARK_ONCE_ON_FAILURE("collect_garbage_done");
      return;
    }
    const auto again = RefreshOldest();
    if (again <= oldest && !(walked && AdvanceEpoch())) {
      return;
    }
    oldest = again;
  }
}

uint64_t Transactions::PastAttempt(const Log::Position& end) const noexcept {
  const auto size = Log::SizeAt(end);
  const auto refused = _refused_size.load(std::memory_order_relaxed);
  return std::min(_log->PastSnapshot(end),
                  size > refused ? size - refused : uint64_t{0});
}

void Transactions::MaintainLog(const Log::Position& end) {
  bool rewrite = false;
  SDB_IF_FAILURE("compact_inside_ddl") { rewrite = true; }
  SDB_IF_FAILURE("compact_inside_drop") { rewrite = true; }
  if (rewrite) {
    if (const auto status = TruncateLog(); !status.ok()) {
      SDB_WARN(GENERAL, "rewriting the WAL failed: ", status.message());
    }
    return;
  }
  if (!_log->HasNext() &&
      end.lsn - _log->NewestChunk() > Log::kChunkBytes / 2 &&
      !_preparing_next.exchange(true, std::memory_order_acq_rel)) {
    irs::AsyncRuntime::Get()
      .Run([this] {
        absl::Cleanup done = [this] {
          _preparing_next.store(false, std::memory_order_release);
        };
        try {
          _log->PrepareNext();
        } catch (const std::exception& e) {
          SDB_WARN(GENERAL, "preparing the next WAL file failed: ",
                   duckdb::ErrorData{e}.RawMessage());
        }
      })
      .Detach();
  }
  MaintainInBackground(PastAttempt(end) >
                       std::max(_max_log_bytes.load(std::memory_order_relaxed),
                                _log->SnapshotBytes()));
}

bool Transactions::SettleLog() {
  if (!_log) {
    return true;
  }
  const auto end = _log->End();
  if (CommitEnd(LastCommit()).value_or(Log::Position{}).file_bytes !=
      end.file_bytes) {
    return false;
  }
  const auto size = PastAttempt(end);
  return MaintainInBackground(size != 0 && size >= _log->SnapshotBytes());
}

bool Transactions::MaintainInBackground(bool snapshot) {
  if (!snapshot) {
    return true;
  }
  SDB_ASSERT(_log);
  if (_checkpoints.IsClosed() ||
      _truncating.exchange(true, std::memory_order_acq_rel)) {
    return false;
  }
  irs::AsyncRuntime::Get()
    .Run([this] {
      absl::Cleanup done = [this] {
        _truncating.store(false, std::memory_order_release);
      };
      std::string failure;
      try {
        failure = TruncateLog().message();
      } catch (const std::exception& e) {
        failure = duckdb::ErrorData{e}.RawMessage();
      }
      const bool failed = !failure.empty();
      if (failed && !_maintenance_failed) {
        SDB_WARN(GENERAL,
                 "could not write a snapshot, so the WAL and the files the "
                 "last snapshot names stay until one succeeds: ",
                 failure);
      }
      _maintenance_failed = failed;
      SDB_PARK_ONCE_ON_FAILURE("pause_after_log_maintenance");
    })
    .Detach();
  return true;
}

absl::Status Transactions::TruncateLog(duckdb::ClientContext* context) {
  if (!_log) {
    return absl::OkStatus();
  }
  Removals removals;
  absl::Cleanup remove = [&] {
    if (removals.empty()) {
      return;
    }
    duckdb::TaskScheduler::BlockingScope blocking;
    for (auto& removal : removals) {
      removal();
    }
  };
  const auto pass =
    context ? _checkpoints.Enter(*context) : _checkpoints.TryEnter();
  if (!pass) {
    return absl::OkStatus();
  }
  return Truncate(context, nullptr, context ? &removals : nullptr);
}

absl::Status Transactions::TruncateLog(
  [[maybe_unused]] const utils::DrainGate::Closed& checkpoints, Pinned pinned) {
  SDB_ASSERT(checkpoints.get() == &_checkpoints);
  SDB_ASSERT(_log);
  return Truncate(nullptr, &pinned, nullptr);
}

absl::Status Transactions::Truncate(duckdb::ClientContext* context,
                                    const Pinned* pinned, Removals* later) {
  absl::MutexLock round{&_truncate_mutex};
  RetryRemovals(later);
  absl::Cleanup refuse = [&] {
    if (!context || !context->InterruptPending()) {
      _refused_size.store(Log::SizeAt(_log->End()), std::memory_order_relaxed);
    }
  };
  SDB_PARK_ONCE_ON_FAILURE("pause_checkpoint");
  SDB_IF_FAILURE("checkpoint_abort_before_header") {
    return absl::AbortedError("Checkpoint aborted before header write");
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_log_truncate_before_cover");
  std::vector<search::TableSnapshot> tables;
  auto captured = Capture(*this, tables, !pinned, context);
  if (!captured.ok()) {
    return captured.status();
  }
  auto& checkpoint = *captured;
  if (!checkpoint) {
    std::move(refuse).Cancel();
    return absl::OkStatus();
  }
  SDB_IF_FAILURE("checkpoint_abort_before_truncate") {
    return absl::AbortedError("Checkpoint aborted before truncate");
  }
  _log->WriteSnapshot(checkpoint->covered, checkpoint->oids,
                      checkpoint->file_ids, checkpoint->records, false);
  std::move(refuse).Cancel();
  if (pinned) {
    (*pinned)(checkpoint->file_ids);
  }
  RemoveParked(Pins::Get().ReplaceSnapshot(std::move(checkpoint->files)),
               later);
  tables.clear();
  SDB_IF_FAILURE("crash_before_log_truncate") { SDB_IMMEDIATE_ABORT(); }
  _log->DropCovered();
  return absl::OkStatus();
}

void Transactions::LogCounters() {
  if (!_log) {
    return;
  }
  std::vector<CounterState> counters;
  Published()->ForEach([&](const ObjectPtr& object) {
    if (object->header.kind == Kind::Sequence) {
      auto& counter = object->RunningAs<Counter>();
      if (const auto value = counter.Settle()) {
        counters.push_back({.counter = counter.GetOid(), .value = *value});
      }
    }
  });
  if (!counters.empty()) {
    _log->Append(CountersRecord(counters));
  }
}

std::optional<Transactions::Checkpoint> Transactions::CaptureFinalCheckpoint() {
  if (!_log) {
    return std::nullopt;
  }
  absl::MutexLock round{&_truncate_mutex};
  {
    absl::MutexLock sequence{&_sequence_mutex};
    if (_log->SnapshotClean() && _log->End() == _opened_end) {
      return Checkpoint{.covered = _opened_end, .unchanged = true};
    }
  }
  std::vector<search::TableSnapshot> tables;
  auto captured = Capture(*this, tables, false, nullptr);
  if (!captured.ok()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                    ERR_MSG(captured.status().message()));
  }
  auto& checkpoint = **captured;
  checkpoint.covered = std::max(checkpoint.covered, _log->End());
  _log->Sync(checkpoint.covered.lsn);
  return std::move(checkpoint);
}

bool Transactions::WriteFinalCheckpoint(Checkpoint final) {
  absl::MutexLock round{&_truncate_mutex};
  RetryRemovals();
  const bool clean = StorageTidy() && _log->End() == final.covered;
  if (!final.unchanged) {
    if (clean) {
      _log->Append(StoppedRecord(false));
    }
    _log->WriteSnapshot(final.covered, final.oids, final.file_ids,
                        final.records, clean);
    RemoveParked(Pins::Get().ReplaceSnapshot(std::move(final.files)));
    _log->DropCovered();
  }
  return clean && StorageTidy();
}

}  // namespace sdb::catalog
