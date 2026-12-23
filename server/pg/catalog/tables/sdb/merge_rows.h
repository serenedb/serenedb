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

#include <iresearch/common/enums/catalog_type.hpp>
#include <span>
#include <vector>

#include "search/merge_registry.h"

namespace sdb::pg {

inline constexpr duckdb::CatalogType kMergeStoreTypes[] = {
  duckdb::CatalogType::INDEX_ENTRY, duckdb::CatalogType::TABLE_ENTRY};

inline duckdb::idx_t RelationOf(duckdb::idx_t relation) { return relation; }
inline duckdb::idx_t RelationOf(const search::RunningMergeRow& row) {
  return row.info.relation;
}
inline duckdb::idx_t RelationOf(const search::FinishedMerge& row) {
  return row.info.relation;
}
inline duckdb::idx_t RelationOf(const search::WaitingMerge& row) {
  return row.relation;
}

inline constexpr auto kByRelation = [](const auto& lhs, const auto& rhs) {
  return RelationOf(lhs) < RelationOf(rhs);
};

template<typename Row>
std::vector<Row> SortedByRelation(std::vector<Row> rows) {
  absl::c_stable_sort(rows, kByRelation);
  return rows;
}

template<typename Row>
std::span<const Row> MergesOf(std::span<const Row> rows,
                              duckdb::idx_t relation) {
  const auto [first, last] = absl::c_equal_range(rows, relation, kByRelation);
  return {first, last};
}

}  // namespace sdb::pg
