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

#include <compare>
#include <cstdint>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/planner/filter/zonemap_checker.hpp>
#include <memory>
#include <string_view>
#include <vector>

namespace irs {

struct EntryRange {
  uint32_t lo;
  uint32_t hi;

  auto operator<=>(const EntryRange&) const noexcept = default;
};

using EntryRanges = std::vector<EntryRange>;

using EntryBound = absl::FunctionRef<uint32_t(std::string_view key, bool past)>;

EntryRanges Normalize(EntryRanges ranges);

EntryRanges Intersect(const EntryRanges& a, const EntryRanges& b);

bool ListsWindowRows(const duckdb::SelectionVector& sel, duckdb::idx_t count,
                     duckdb::idx_t span);

}  // namespace irs
namespace duckdb {

class ClientContext;
class TableFilter;

//! Thread-local state for executing a table filter
struct TableFilterState {
  TableFilterState() = default;
  TableFilterState(const TableFilterState&) = delete;
  TableFilterState& operator=(const TableFilterState&) = delete;
  virtual ~TableFilterState() = default;

  static std::unique_ptr<TableFilterState> Initialize(
    ClientContext& context, const TableFilter& filter);

  virtual idx_t FilterSelection(SelectionVector& sel, Vector& vector,
                                idx_t scan_count,
                                idx_t& approved_tuple_count) = 0;

  virtual bool ResolveEntries(uint32_t entries, bool sorted,
                              irs::EntryBound bound,
                              irs::EntryRanges& ranges) const = 0;

  virtual uint64_t Version() const = 0;

  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }

  //! The filter's statistics check compiled once with the state: every
  //! scan-time CheckStatistics probe routes through it instead of re-walking
  //! the expression
  std::unique_ptr<ZonemapChecker> zonemap_checker;
  //! Whether evaluating the filter can throw. Such a filter must only ever be
  //! evaluated on the rows that are still selected - evaluating it on the
  //! distinct values of a segment (a dictionary, the RLE runs) would raise
  //! errors for rows that another filter already removed
  bool can_throw = false;
};

}  // namespace duckdb
