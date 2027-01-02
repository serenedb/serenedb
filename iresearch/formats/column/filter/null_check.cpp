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

#include "iresearch/formats/column/filter/filters.hpp"
#include "iresearch/vector/flat.hpp"

namespace duckdb {
namespace {

template<bool IS_NULL>
class NullFilterExecutor final : public FilterExecutor {
 public:
  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    if (current_capacity < approved_tuple_count) {
      result_sel.Initialize(approved_tuple_count);
      current_capacity = approved_tuple_count;
    }
    UnifiedVectorFormat vdata;
    vector.ToUnifiedFormat(vdata);
    if (vdata.validity.CannotHaveNull()) {
      if constexpr (IS_NULL) {
        approved_tuple_count = 0;
        sel.Initialize(result_sel);
      }
      return approved_tuple_count;
    }
    auto& current_sel =
      sel.IsSet() ? sel : *FlatVector::IncrementalSelectionVector();
    idx_t result_count = 0;
    for (idx_t i = 0; i < approved_tuple_count; i++) {
      const auto idx = current_sel.get_index(i);
      result_sel.set_index(result_count, idx);
      result_count +=
        vdata.validity.RowIsValid(vdata.sel->get_index(idx)) != IS_NULL;
    }
    if (result_count != approved_tuple_count) {
      sel.Initialize(result_sel);
      approved_tuple_count = result_count;
    }
    return approved_tuple_count;
  }

  bool FindEntries(TextLookup& lookup, irs::EntryRanges& out) final {
    if constexpr (IS_NULL) {
      out = irs::EntryRanges{{0, 1}};
    } else {
      out = irs::Normalize({{1, lookup.lookup_size}});
    }
    return true;
  }

  bool FindComparisons(TakeComparison take) final { return !IS_NULL; }

  bool FiltersValues() const final { return true; }

  bool FilterValue(const_data_ptr_t value, bool valid) final {
    return valid != IS_NULL;
  }

 private:
  SelectionVector result_sel;
  idx_t current_capacity = 0;
};

}  // namespace

std::unique_ptr<FilterExecutor> MakeNullFilter(bool is_null) {
  if (is_null) {
    return std::make_unique<NullFilterExecutor<true>>();
  }
  return std::make_unique<NullFilterExecutor<false>>();
}

}  // namespace duckdb
