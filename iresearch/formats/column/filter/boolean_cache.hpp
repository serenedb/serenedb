////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/formats/column/filter/cache.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

class BooleanFilterCache final : public TableFilterCache {
 public:
  BooleanFilterCache(const SelectionVector& selected, idx_t selected_count,
                     idx_t count)
    : matches(irs::MakeTrackedArray<bool>(count)),
      match_count(selected_count),
      value_count(count) {
    for (idx_t i = 0; i < selected_count; i++) {
      matches[selected.get_index(i)] = true;
    }
  }

  bool CanAcceptAll() const final { return match_count == value_count; }

  void Filter(const SelectionVector& values, SelectionVector& sel,
              idx_t& count) final {
    if (count == 0 || match_count == value_count) {
      return;
    }
    if (result.Capacity() < count) {
      result.Initialize(count);
    }
    idx_t accepted = 0;
    if (!sel.IsSet()) {
      accepted = SelectionVector::SelectFromBoolean(
        matches.get(), &values, count, {result.data(), result.Capacity()});
    } else {
      for (idx_t i = 0; i < count; i++) {
        const auto row = sel.get_index(i);
        result.set_index(accepted, row);
        accepted += matches[values.get_index(row)];
      }
    }
    if (accepted != count) {
      sel.Initialize(result);
    }
    count = accepted;
  }

 private:
  bool MatchesNothing() const final { return match_count == 0; }

  irs::TrackedArray<bool> matches;
  idx_t match_count;
  idx_t value_count;
  SelectionVector result;
};

}  // namespace duckdb
