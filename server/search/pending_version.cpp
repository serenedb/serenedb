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

#include "search/pending_version.h"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <iterator>
#include <utility>

#include "catalog/record.h"
#include "catalog/transaction.h"
#include "search/store.h"

namespace sdb::search {
namespace {

bool Changed(const StoreEntry& entry) noexcept {
  return (entry.deleted && !entry.deleted->Empty()) || entry.patches;
}

std::vector<uint64_t> Pinnable(const StoreVersion& state) {
  std::vector<uint64_t> ids;
  for (const auto& entry : state.entries) {
    if (!entry->piece && Changed(*entry)) {
      ids.push_back(entry->Id());
    }
  }
  return ids;
}

struct SourceId {
  uint64_t catalog = 0;
  uint64_t table = 0;

  bool operator==(const SourceId&) const = default;
};

template<typename H>
H AbslHashValue(H h, const SourceId& id) {
  return H::combine(std::move(h), id.catalog, id.table);
}

bool SameOwner(const std::weak_ptr<Store>& weak,
               const std::shared_ptr<Store>& store) noexcept {
  return !weak.owner_before(store) && !store.owner_before(weak);
}

}  // namespace

bool HasInputs(const StoreVersion& state) noexcept {
  return absl::c_any_of(state.entries, [](const auto& entry) {
    return entry->piece || Changed(*entry);
  });
}

std::optional<Replacement> PrepareAdoption(
  const StoreVersion& state, const VersionOutputs& version,
  absl::FunctionRef<bool(uint64_t)> available,
  absl::FunctionRef<
    std::shared_ptr<StoreEntry>(const std::shared_ptr<const irs::Segment>&)>
    entry,
  Tick oldest) {
  irs::containers::FlatHashSet<uint64_t> held;
  held.reserve(state.entries.size());
  for (const auto& unit : state.entries) {
    held.insert(unit->Id());
  }
  irs::containers::FlatHashSet<uint64_t> piece_inputs;
  for (const auto& output : version.outputs) {
    if (output.pieces) {
      piece_inputs.insert(output.inputs.begin(), output.inputs.end());
    }
  }
  bool pieces = !piece_inputs.empty();
  if (pieces) {
    size_t below = 0;
    for (const auto& unit : state.entries) {
      if (unit->piece && unit->first < version.boundary) {
        pieces = pieces && piece_inputs.contains(unit->Id());
        ++below;
      }
    }
    pieces = pieces && below == piece_inputs.size();
  }
  std::vector<uint64_t> replaced;
  std::vector<std::span<const irs::FieldPatch>> folded;
  std::vector<std::shared_ptr<StoreEntry>> added;
  std::vector<irs::DocMap> maps;
  for (const auto& output : version.outputs) {
    const bool adopted =
      output.pieces ? pieces : absl::c_all_of(output.inputs, [&](uint64_t id) {
        return held.contains(id) && available(id);
      });
    if (!adopted) {
      continue;
    }
    absl::c_copy(output.inputs, std::back_inserter(replaced));
    for (const auto& fields : output.folded) {
      folded.emplace_back(fields);
    }
    if (output.segment) {
      added.push_back(entry(output.segment));
      absl::c_copy(output.maps, std::back_inserter(maps));
    }
  }
  if (replaced.empty()) {
    return std::nullopt;
  }
  absl::c_sort(maps, irs::kBySourceRank);
  return PrepareReplacement(state, replaced, folded, std::move(added),
                            std::move(maps), pieces ? version.boundary : 0,
                            oldest);
}

std::vector<std::weak_ptr<PendingVersion>> Lineage::Versions() const {
  absl::MutexLock lock{&_mutex};
  std::vector<std::weak_ptr<PendingVersion>> versions;
  versions.reserve(_entries.size());
  for (const auto& entry : _entries) {
    versions.push_back(entry.version);
  }
  return versions;
}

std::vector<const PendingVersion*> Lineage::Select(
  const irs::containers::FlatHashSet<const PendingVersion*>& versions) const {
  absl::MutexLock lock{&_mutex};
  std::vector<const PendingVersion*> selected;
  selected.reserve(std::min(_entries.size(), versions.size()));
  for (const auto& entry : _entries) {
    if (versions.contains(entry.key)) {
      selected.push_back(entry.key);
    }
  }
  return selected;
}

uint64_t Lineage::FrozenMemory() const {
  absl::MutexLock lock{&_mutex};
  uint64_t frozen = 0;
  for (const auto& entry : _entries) {
    if (!entry.committed) {
      frozen = std::max(frozen, entry.boundary);
    }
  }
  return frozen;
}

void Lineage::Add(const std::shared_ptr<PendingVersion>& version) {
  absl::MutexLock lock{&_mutex};
  const auto at = absl::c_upper_bound(
    _entries, version->StateTick(),
    [](Tick tick, const Entry& entry) { return tick < entry.tick; });
  _entries.insert(at, Entry{
                        .version = version,
                        .key = version.get(),
                        .tick = version->StateTick(),
                        .boundary = version->Boundary(),
                      });
}

void Lineage::Committed(const PendingVersion& version) noexcept {
  absl::MutexLock lock{&_mutex};
  for (auto& entry : _entries) {
    if (entry.key == &version) {
      entry.committed = true;
    }
  }
}

void Lineage::Remove(const PendingVersion& version) noexcept {
  absl::MutexLock lock{&_mutex};
  std::erase_if(_entries,
                [&](const Entry& entry) { return entry.key == &version; });
}

PendingVersion::PendingVersion(std::shared_ptr<Lineage> lineage,
                               const std::shared_ptr<Store>& source,
                               std::shared_ptr<const StoreVersion> state)
  : _lineage{std::move(lineage)},
    _source{source},
    _forked{std::move(state)},
    _tick{_forked->tick},
    _boundary{_forked->memory_end},
    _state{_forked},
    _pinned{Pinnable(*_forked)} {
  if (source) {
    source->Pin(_pinned);
  }
}

PendingVersion::~PendingVersion() {
  if (const auto source = _source.lock()) {
    source->Unpin(_pinned);
  }
  _lineage->Remove(*this);
}

bool PendingVersion::Join(const std::shared_ptr<Store>& copy) {
  absl::MutexLock lock{&_members};
  if (_abandoned) {
    return false;
  }
  _copies.push_back(copy);
  return true;
}

std::vector<std::shared_ptr<Store>> PendingVersion::LiveCopies() {
  absl::MutexLock lock{&_members};
  std::vector<std::shared_ptr<Store>> copies;
  std::erase_if(_copies, [&](const std::weak_ptr<Store>& weak) {
    auto copy = weak.lock();
    if (!copy) {
      return true;
    }
    copies.push_back(std::move(copy));
    return false;
  });
  return copies;
}

std::shared_ptr<const StoreVersion> PendingVersion::State() const {
  absl::MutexLock lock{&_members};
  return _state;
}

void PendingVersion::Materialize() {
  absl::MutexLock run{&_run};
  for (;;) {
    auto copies = LiveCopies();
    std::erase_if(copies, [](const auto& copy) { return copy->Dropped(); });
    if (copies.empty()) {
      if (Committed() || Abandon()) {
        return;
      }
      continue;
    }
    if (!Committed() && !_written) {
      const auto source = _source.lock();
      Write(source && !source->Dropped() ? *source : *copies.front(), *State());
    }
    SDB_PARK_ONCE_ON_FAILURE("pause_materialize_before_commit");
    SDB_IF_FAILURE("crash_before_materialize_commit") { SDB_IMMEDIATE_ABORT(); }
    Commit(copies);
    SDB_IF_FAILURE("crash_after_materialize_commit") { SDB_IMMEDIATE_ABORT(); }
  }
}

void PendingVersion::Write(Store& writer, const StoreVersion& state) {
  const irs::IndexFieldOptions* config = state.config.get();
  VersionOutputs written{.boundary = _boundary};
  std::vector<std::shared_ptr<const StoreEntry>> pieces;
  for (const auto& entry : state.entries) {
    if (entry->piece) {
      pieces.push_back(entry);
    } else if (Changed(*entry)) {
      written.outputs.push_back(
        writer.WriteOutput({&entry, 1}, config, /*pieces=*/false));
    }
  }
  for (size_t begin = 0; begin != pieces.size();) {
    auto end = begin + 1;
    uint64_t docs = pieces[begin]->Docs();
    for (; end != pieces.size() &&
           docs + pieces[end]->Docs() <= irs::doc_limits::kMaxDocs;
         ++end) {
      docs += pieces[end]->Docs();
    }
    written.outputs.push_back(writer.WriteOutput(
      {pieces.data() + begin, end - begin}, config, /*pieces=*/true));
    begin = end;
  }
  writer.SyncSegments();
  _outputs = std::move(written);
  _written = true;
}

void PendingVersion::Commit(std::span<const std::shared_ptr<Store>> copies) {
  struct Adopter {
    std::shared_ptr<Store> store;
    bool own = false;
    std::optional<Replacement> adoption;
  };
  std::vector<Adopter> adopters;
  std::vector<std::shared_ptr<PendingVersion>> newer;
  const bool committed = Committed();
  if (!committed) {
    if (auto source = _source.lock(); source && !source->Dropped()) {
      adopters.push_back({.store = std::move(source), .own = true});
    }
    bool after = false;
    for (const auto& weak : _lineage->Versions()) {
      auto version = weak.lock();
      if (version.get() == this) {
        after = true;
        continue;
      }
      if (!after || !version || version->Committed()) {
        continue;
      }
      for (auto& copy : version->LiveCopies()) {
        if (!copy->Dropped()) {
          adopters.push_back({.store = std::move(copy)});
        }
      }
      newer.push_back(std::move(version));
    }
  }
  for (const auto& copy : copies) {
    adopters.push_back({.store = copy});
  }
  std::vector<absl::Mutex*> mutexes;
  mutexes.reserve(adopters.size());
  for (const auto& adopter : adopters) {
    mutexes.push_back(&adopter.store->CommitMutex());
  }
  const irs::IndexFieldOptions* config = _forked->config.get();
  const VersionOutputs* outputs = &_outputs;
  std::vector<catalog::SearchSection> sections;
  catalog::Transactions::Get().CommitStorage(
    std::move(mutexes),
    [&] {
      sections.clear();
      for (auto& adopter : adopters) {
        adopter.adoption = adopter.store->PrepareAdoption(
          *outputs, adopter.own ? config : nullptr);
        if (adopter.adoption && adopter.store->LogsStorage() &&
            !Empty(adopter.adoption->delta)) {
          sections.push_back({
            .catalog = adopter.store->GetDatabaseId(),
            .table = adopter.store->GetId(),
            .delta = &adopter.adoption->delta,
          });
        }
      }
      std::optional<catalog::RecordBuffer> record;
      if (!sections.empty()) {
        record = catalog::SearchRecord(sections);
      }
      return record;
    },
    [&](Tick tick) {
      for (auto& adopter : adopters) {
        adopter.store->Adopt(tick, std::move(adopter.adoption), *this);
      }
      {
        absl::MutexLock lock{&_members};
        std::erase_if(_copies, [&](const std::weak_ptr<Store>& weak) {
          return absl::c_any_of(
            copies, [&](const auto& copy) { return SameOwner(weak, copy); });
        });
      }
      if (!committed) {
        for (const auto& version : newer) {
          version->Rebase(*outputs, tick);
        }
        _committed.store(true, std::memory_order_release);
      }
    });
  if (!committed) {
    Retire();
  }
  for (const auto& adopter : adopters) {
    adopter.store->NudgeCompaction();
    adopter.store->PiecesAdded();
  }
}

void PendingVersion::Rebase(const VersionOutputs& outputs, Tick tick) {
  absl::MutexLock lock{&_members};
  if (Committed() || !_state) {
    return;
  }
  auto adoption = PrepareAdoption(
    *_state, outputs, [](uint64_t) { return true; },
    [](const std::shared_ptr<const irs::Segment>& segment) {
      auto entry = std::make_shared<StoreEntry>();
      entry->segment = segment;
      return entry;
    },
    kAllApplied);
  if (!adoption) {
    return;
  }
  auto next = std::make_shared<StoreVersion>(*_state);
  ApplyReplacement(*next, tick, std::move(*adoption));
  _state = std::move(next);
  std::vector<uint64_t> pin;
  for (const auto id : Pinnable(*_state)) {
    if (!absl::c_linear_search(_pinned, id)) {
      pin.push_back(id);
    }
  }
  if (const auto source = _source.lock(); source && !pin.empty()) {
    source->Pin(pin);
    absl::c_copy(pin, std::back_inserter(_pinned));
  }
}

bool PendingVersion::Abandon() {
  {
    absl::MutexLock lock{&_members};
    for (const auto& weak : _copies) {
      if (const auto copy = weak.lock(); copy && !copy->Dropped()) {
        return false;
      }
    }
    _abandoned = true;
  }
  _committed.store(true, std::memory_order_release);
  Retire();
  return true;
}

void PendingVersion::Retire() {
  std::vector<uint64_t> pinned;
  std::shared_ptr<const StoreVersion> state;
  {
    absl::MutexLock lock{&_members};
    pinned.swap(_pinned);
    state.swap(_state);
  }
  if (const auto source = _source.lock()) {
    source->Unpin(pinned);
  }
  _lineage->Committed(*this);
}

void RegisterFork(Store& source, const std::shared_ptr<Store>& copy,
                  const std::shared_ptr<const StoreVersion>& state) {
  SDB_ASSERT(absl::c_equal(source.Sort(), copy->Sort()));
  if (!HasInputs(*state)) {
    return;
  }
  const auto lineage = source.ForkLineage();
  std::shared_ptr<PendingVersion> joined;
  for (const auto& weak : lineage->Versions()) {
    auto version = weak.lock();
    if (version && version->Forked() == state && version->Join(copy)) {
      joined = std::move(version);
      break;
    }
  }
  if (!joined) {
    joined = std::make_shared<PendingVersion>(lineage,
                                              source.shared_from_this(), state);
    [[maybe_unused]] const bool fresh = joined->Join(copy);
    SDB_ASSERT(fresh);
    lineage->Add(joined);
  }
  copy->SetOrigin(std::move(joined));
}

void MaterializeUpTo(const std::shared_ptr<PendingVersion>& version) {
  for (const auto& weak : version->GetLineage().Versions()) {
    const auto older = weak.lock();
    if (older == version) {
      break;
    }
    if (older && !older->Committed()) {
      older->Materialize();
    }
  }
  version->Materialize();
}

void RebuildVersions(std::span<const std::shared_ptr<Store>> stores,
                     std::span<const RecoveredFork> forks,
                     const RecoveryShares& shares) {
  irs::containers::FlatHashMap<const ReplayVersion*,
                               std::vector<std::shared_ptr<Store>>>
    copies;
  std::vector<const ReplayVersion*> order;
  for (const auto& [copy, version] : forks) {
    auto [it, fresh] = copies.try_emplace(version.get());
    if (fresh) {
      order.push_back(version.get());
    }
    it->second.push_back(copy);
  }
  absl::c_sort(order, [](const ReplayVersion* lhs, const ReplayVersion* rhs) {
    return lhs->sequence < rhs->sequence;
  });
  irs::containers::FlatHashMap<SourceId, std::shared_ptr<Lineage>> orphaned;
  for (const auto* version : order) {
    auto& members = copies[version];
    const auto found = absl::c_find_if(stores, [&](const auto& store) {
      return store->GetDatabaseId() == version->catalog &&
             store->GetId() == version->table;
    });
    const auto source = found == stores.end() ? nullptr : *found;
    irs::containers::FlatHashSet<uint64_t> held;
    const auto hold = [&](const Store& store) {
      for (const auto& entry : store.State()->entries) {
        held.insert(entry->Id());
      }
    };
    if (source) {
      hold(*source);
    }
    for (const auto& copy : members) {
      hold(*copy);
    }
    const auto& builder = source ? *source : *members.front();
    const auto state = builder.RecoveredVersion(*version, shares, held);
    if (!state) {
      continue;
    }
    std::erase_if(state->entries, [&](const auto& entry) {
      return !held.contains(entry->Id());
    });
    if (!HasInputs(*state)) {
      continue;
    }
    state->Seal(nullptr);
    irs::containers::FlatHashSet<uint64_t> inputs;
    for (const auto& entry : state->entries) {
      if (entry->piece || Changed(*entry)) {
        inputs.insert(entry->Id());
      }
    }
    std::vector<std::shared_ptr<Store>> holders;
    for (auto& copy : members) {
      const auto held = copy->State();
      if (absl::c_any_of(held->entries, [&](const auto& entry) {
            return inputs.contains(entry->Id());
          })) {
        holders.push_back(std::move(copy));
      }
    }
    if (holders.empty()) {
      continue;
    }
    const auto lineage = [&] {
      if (source) {
        return source->ForkLineage();
      }
      auto& slot = orphaned[SourceId{
        .catalog = version->catalog,
        .table = version->table,
      }];
      if (!slot) {
        slot = std::make_shared<Lineage>();
      }
      return slot;
    }();
    const auto pending =
      std::make_shared<PendingVersion>(lineage, source, state);
    for (const auto& holder : holders) {
      [[maybe_unused]] const bool joined = pending->Join(holder);
      SDB_ASSERT(joined);
    }
    lineage->Add(pending);
    for (const auto& holder : holders) {
      holder->SetOrigin(pending);
    }
  }
}

}  // namespace sdb::search
