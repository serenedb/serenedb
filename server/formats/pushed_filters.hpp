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

#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/column/filter/adaptive_filter.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/planner/filter/state.hpp"

namespace duckdb {

class ClientContext;
class DataChunk;
class TableFilterSet;

class PushedFilters {
 public:
  void Initialize(ClientContext& context,
                  optional_ptr<const TableFilterSet> filters);
  void UseOrder(optional_ptr<AdaptiveFilter> shared) { order = shared; }
  bool Empty() const { return columns.empty(); }
  idx_t Count() const { return columns.size(); }
  idx_t Column(idx_t i) const { return columns[i]; }
  bool Filters(idx_t column) const {
    return absl::c_linear_search(columns, column);
  }

  idx_t Apply(SelectionVector& selection, DataChunk& chunk, idx_t count,
              idx_t approved) {
    return Run<Layout::SOURCE, false>(selection, chunk, count, approved,
                                      NoDecode);
  }

  template<typename DECODE>
  idx_t Apply(SelectionVector& selection, DataChunk& chunk, idx_t count,
              idx_t approved, DECODE&& decode) {
    return Run<Layout::SOURCE, true>(selection, chunk, count, approved, decode);
  }

  template<typename DECODE>
  idx_t Scan(DataChunk& chunk, idx_t count, DECODE&& decode) {
    rows.Initialize(nullptr);
    return Run<Layout::COMPACT, true>(rows, chunk, count, count, decode);
  }

  idx_t Scan(DataChunk& chunk, idx_t count,
             const SelectionVector* initial = nullptr,
             idx_t initial_count = 0) {
    if (initial) {
      rows.Initialize(*initial);
      return Run<Layout::SOURCE, true>(rows, chunk, count, initial_count,
                                       NoDecode);
    }
    rows.Initialize(nullptr);
    return Run<Layout::SOURCE, true>(rows, chunk, count, count, NoDecode);
  }

  const SelectionVector& Rows() const { return rows; }

  template<typename SLICED>
  void SliceRest(DataChunk& chunk, idx_t kept, SLICED&& sliced) const {
    for (idx_t column = 0; column < chunk.ColumnCount(); column++) {
      if (!Filters(column) && sliced(column)) {
        chunk.data[column].Slice(rows, kept);
      }
    }
  }

  void SliceRest(DataChunk& chunk, idx_t kept) const {
    SliceRest(chunk, kept, [](idx_t) { return true; });
  }

  template<typename T>
  void Remap(std::span<T> survivors, idx_t kept) const {
    for (idx_t i = 0; i < kept; i++) {
      survivors[i] = survivors[rows.get_index(i)];
    }
  }

 private:
  enum class Layout : uint8_t {
    SOURCE,
    COMPACT,
  };

  static void NoDecode(idx_t, const SelectionVector*, idx_t) {}

  template<Layout LAYOUT, bool SLICE, typename DECODE>
  idx_t Run(SelectionVector& sel, DataChunk& chunk, idx_t count, idx_t approved,
            DECODE&& decode) {
    decoded.clear();
    levels.clear();
    bool owned = false;
    const auto step = [&](idx_t filter) {
      const auto column = columns[filter];
      decode(column, sel.IsSet() ? &sel : nullptr, approved);
      if constexpr (LAYOUT == Layout::SOURCE) {
        states[filter]->executor->FilterSelection(sel, chunk.data[column],
                                                  count, approved);
        if (approved == count) {
          sel.Initialize(nullptr);
        }
      } else {
        passed.Initialize(nullptr);
        idx_t kept = approved;
        states[filter]->executor->FilterSelection(passed, chunk.data[column],
                                                  approved, kept);
        decoded.push_back(column);
        if (kept == approved) {
          levels.emplace_back();
          return;
        }
        levels.push_back(passed);
        if (!owned) {
          SelectionVector next(STANDARD_VECTOR_SIZE);
          for (idx_t i = 0; i < kept; i++) {
            next.set_index(i, sel.get_index(passed.get_index(i)));
          }
          sel.Initialize(next);
          owned = true;
        } else {
          for (idx_t i = 0; i < kept; i++) {
            sel.set_index(i, sel.get_index(passed.get_index(i)));
          }
        }
        approved = kept;
      }
    };
    if (columns.size() < 2) {
      if (!columns.empty() && approved > 0) {
        step(0);
      }
    } else {
      auto& current = Order();
      auto state = current.BeginFilter();
      const auto& permutation = current.GetPermutation();
      for (idx_t i = 0; i < permutation.size() && approved != 0; i++) {
        const auto offered = approved;
        step(permutation[i]);
        current.Passed(state, i, offered, approved);
      }
      current.EndFilter(state);
    }
    if constexpr (SLICE) {
      if constexpr (LAYOUT == Layout::SOURCE) {
        if (approved != count) {
          for (const auto column : columns) {
            chunk.data[column].Slice(sel, approved);
          }
        }
      } else {
        SliceLevels(chunk, approved);
      }
    }
    return approved;
  }

  void SliceLevels(DataChunk& chunk, idx_t kept);

  std::vector<idx_t> columns;
  std::vector<std::unique_ptr<TableFilterState>> states;
  AdaptiveFilter& Order();

  optional_ptr<const TableFilterSet> filter_set;
  std::unique_ptr<AdaptiveFilter> own_order;
  optional_ptr<AdaptiveFilter> order;
  std::vector<idx_t> decoded;
  std::vector<SelectionVector> levels;
  SelectionVector passed;
  SelectionVector rows;
};

}  // namespace duckdb
