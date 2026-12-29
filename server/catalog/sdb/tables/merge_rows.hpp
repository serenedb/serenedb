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

#include <absl/algorithm/container.h>

#include <span>
#include <vector>

#include "server/catalog/kind.hpp"
#include "server/catalog/oid.hpp"
#include "server/storage/merge_registry.hpp"

namespace sdb::pg {

inline constexpr catalog::Kind kMergeStoreKinds[] = {catalog::Kind::Table,
                                                     catalog::Kind::Index};

template<typename Row>
struct RelationRow {
  const Row& row;
  catalog::Oid relation = 0;
};

inline uint64_t StoreOf(uint64_t store) { return store; }
inline uint64_t StoreOf(const search::RunningMergeRow& row) {
  return row.info.store;
}
inline uint64_t StoreOf(const search::FinishedMerge& row) {
  return row.info.store;
}
inline uint64_t StoreOf(const search::WaitingMerge& row) { return row.store; }

inline constexpr auto kByStore = [](const auto& lhs, const auto& rhs) {
  return StoreOf(lhs) < StoreOf(rhs);
};

template<typename Row>
std::vector<Row> SortedByStore(std::vector<Row> rows) {
  absl::c_stable_sort(rows, kByStore);
  return rows;
}

template<typename Row>
std::span<const Row> MergesOf(std::span<const Row> rows, uint64_t store) {
  const auto [first, last] = absl::c_equal_range(rows, store, kByStore);
  return {first, last};
}

}  // namespace sdb::pg
