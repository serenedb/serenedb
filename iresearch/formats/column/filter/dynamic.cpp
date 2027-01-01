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

#include "iresearch/formats/column/filter/comparison.hpp"
#include "iresearch/formats/column/filter/filters.hpp"

namespace duckdb {
namespace {

class DynamicFilterExecutor final : public FilterExecutor {
 public:
  DynamicFilterExecutor(std::shared_ptr<DynamicFilterData> filter_data_p,
                        LogicalType column_type_p)
    : filter_data(std::move(filter_data_p)),
      column_type(std::move(column_type_p)) {}

  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    Refresh();
    if (!comparison) {
      return approved_tuple_count;
    }
    return comparison->FilterSelection(sel, vector, scan_count,
                                       approved_tuple_count);
  }

  bool HasChanged() const final {
    return !constant.IsNewest(filter_data->Constant());
  }

  bool FindEntries(TextLookup& lookup, irs::EntryRanges& out) final {
    if (!lookup.sorted) {
      return false;
    }
    irs::Published<Value>::Reader newest;
    newest.TryRefresh(filter_data->Constant());
    if (!newest) {
      out = irs::Normalize({{0, lookup.lookup_size}});
    } else if (!FindComparedEntries(lookup, filter_data->comparison_type,
                                    *newest, out)) {
      return false;
    }
    lookup.bound = filter_data;
    lookup.bound_constant = std::move(newest);
    return true;
  }

  bool FindComparisons(TakeComparison take) final {
    Refresh();
    return !comparison || comparison->FindComparisons(take);
  }

  bool ComparisonsStay() const final { return false; }

  bool FiltersValues() const final { return true; }

  bool FilterValue(const_data_ptr_t value, bool valid) final {
    Refresh();
    return !comparison || comparison->FilterValue(value, valid);
  }

 private:
  void Refresh() {
    if (!constant.TryRefresh(filter_data->Constant())) {
      return;
    }
    if (!constant || constant->type() != column_type) {
      comparison.reset();
    } else if (comparison) {
      comparison->SetConstant(*constant);
    } else {
      comparison = std::make_unique<ComparisonFilterExecutor>(
        filter_data->comparison_type, *constant);
    }
  }

  std::shared_ptr<DynamicFilterData> filter_data;
  LogicalType column_type;
  irs::Published<Value>::Reader constant;
  std::unique_ptr<ComparisonFilterExecutor> comparison;
};

}  // namespace

std::unique_ptr<FilterExecutor> MakeDynamicFilter(
  std::shared_ptr<DynamicFilterData> filter_data, LogicalType column_type) {
  return std::make_unique<DynamicFilterExecutor>(std::move(filter_data),
                                                 std::move(column_type));
}

}  // namespace duckdb
