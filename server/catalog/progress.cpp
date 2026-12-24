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

#include "catalog/progress.h"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/utils/assert.hpp>
#include <tuple>
#include <utility>

#include "catalog/transactions.h"

namespace sdb::catalog {
namespace {

auto KeyOf(const PublishedTable& table) noexcept {
  return std::tie(table.schema, table.name);
}

auto PlaceOf(auto& tables, const PublishedTable& table) noexcept {
  return absl::c_lower_bound(
    tables, table, [](const TableProgress& progress, const PublishedTable& key) {
      return KeyOf(progress.table) < KeyOf(key);
    });
}

void PutTable(std::vector<TableProgress>& tables, TableProgress table) {
  const auto it = PlaceOf(tables, table.table);
  if (it != tables.end() && it->table == table.table) {
    *it = std::move(table);
  } else {
    tables.insert(it, std::move(table));
  }
}

template<typename T>
void MergeSwap(std::optional<ProgressSwap<T>>& swap,
               const std::optional<ProgressSwap<T>>& later) {
  if (!later) {
    return;
  }
  if (swap) {
    swap->value = later->value;
  } else {
    swap = later;
  }
}

template<typename T>
void DecideSwap(std::optional<ProgressSwap<T>>& swap, const T& now) {
  if (swap && swap->expected && *swap->expected != now) {
    swap.reset();
  }
  if (swap) {
    swap->expected.reset();
  }
}

}  // namespace

const TableProgress* ProgressValue::Find(
  const PublishedTable& table) const noexcept {
  if (!tables) {
    return nullptr;
  }
  const auto it = PlaceOf(*tables, table);
  return it != tables->end() && it->table == table ? &*it : nullptr;
}

void ProgressChange::Merge(ProgressChange&& later) {
  if (later.position) {
    position = later.assign || !position ? *later.position
                                         : std::max(*position, *later.position);
    assign = assign || later.assign;
  }
  MergeSwap(skip, later.skip);
  MergeSwap(enabled, later.enabled);
  for (auto& table : later.tables) {
    PutTable(tables, std::move(table));
  }
}

ProgressChange Decide(const ProgressValue& value, ProgressChange change) {
  DecideSwap(change.skip, value.skip);
  DecideSwap(change.enabled, value.enabled);
  return change;
}

ProgressValue Apply(const ProgressValue& value, const ProgressChange& change) {
  auto next = value;
  if (change.position) {
    next.position = change.assign ? *change.position
                                  : std::max(value.position, *change.position);
  }
  if (change.skip) {
    next.skip = change.skip->value;
  }
  if (change.enabled) {
    next.enabled = change.enabled->value;
  }
  if (!change.tables.empty()) {
    auto tables = value.tables
                    ? std::make_shared<std::vector<TableProgress>>(*value.tables)
                    : std::make_shared<std::vector<TableProgress>>();
    for (const auto& table : change.tables) {
      PutTable(*tables, table);
    }
    std::erase_if(*tables,
                  [](const TableProgress& table) { return table.gone; });
    next.tables = std::move(tables);
  }
  return next;
}

Progress::Progress(ProgressValue value) {
  _versions.emplace_back(Tick{0}, std::move(value));
}

ProgressValue Progress::Newest() const {
  return At(Transactions::Get().LastCommit());
}

ProgressValue Progress::At(Tick commit) const {
  absl::MutexLock lock{&_mutex};
  auto version = _versions.rbegin();
  while (version->commit > commit && std::next(version) != _versions.rend()) {
    ++version;
  }
  return version->value;
}

void Progress::Install(Tick commit, ProgressValue value) {
  SDB_ASSERT(commit > _versions.back().commit);
  if (_versions.size() >= _prune_at) {
    Prune();
  }
  _versions.emplace_back(commit, std::move(value));
}

void Progress::Prune() {
  const auto running = Transactions::Get().RunningSnapshots();
  size_t kept = 0;
  for (size_t i = 0; i != _versions.size(); ++i) {
    const auto next =
      i + 1 == _versions.size() ? kNoSnapshot : _versions[i + 1].commit;
    const auto seen =
      absl::c_lower_bound(running.snapshots, _versions[i].commit);
    if (next > running.published ||
        (seen != running.snapshots.end() && *seen < next)) {
      std::swap(_versions[kept++], _versions[i]);
    }
  }
  _versions.erase(_versions.begin() + kept, _versions.end());
  _prune_at = std::max(kPruneAt, 2 * kept);
}

}  // namespace sdb::catalog
