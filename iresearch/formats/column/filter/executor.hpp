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

#include <absl/functional/function_ref.h>

#include <memory>
#include <optional>
#include <string_view>

#include "iresearch/formats/column/filter/cache.hpp"
#include "iresearch/formats/column/filter/dynamic_filter_data.hpp"
#include "iresearch/formats/column/filter/entry_ranges.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/sync/published.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class TextLookup {
 public:
  virtual irs::EntryRange Equal(std::string_view key) = 0;
  virtual uint32_t Lower(std::string_view key) = 0;
  virtual uint32_t Upper(std::string_view key) = 0;

  std::optional<std::string_view> KeyOf(const Value& constant) const;

  bool BoundMoved() const noexcept {
    return bound && !bound_constant.IsNewest(bound->Constant());
  }

  uint32_t lookup_size = 0;
  bool sorted = false;
  bool compares_lengths = false;
  std::shared_ptr<DynamicFilterData> bound;
  irs::Published<Value>::Reader bound_constant;

 protected:
  ~TextLookup() = default;
};

struct TextNeedles {
  std::vector<std::string_view> texts;
  bool prefix = false;
  bool negated = false;
  bool decides = false;
};

using TakeComparison =
  absl::FunctionRef<void(ExpressionType type, const Value& constant)>;

class FilterExecutor {
 public:
  virtual ~FilterExecutor() = default;

  virtual idx_t FilterSelection(SelectionVector& sel, Vector& vector,
                                idx_t scan_count,
                                idx_t& approved_tuple_count) = 0;
  virtual bool HasChanged() const { return false; }
  virtual bool FiltersMasks() const { return false; }
  virtual void FilterMask(Vector& vector, idx_t count, uint64_t* mask);

  virtual bool FiltersValues() const { return false; }
  virtual bool FilterValue(const_data_ptr_t value, bool valid);
  virtual bool CanCache() const { return false; }
  virtual std::unique_ptr<TableFilterCache> CreateCache(Vector& values,
                                                        idx_t count);
  virtual bool FindEntries(TextLookup& lookup, irs::EntryRanges& out) {
    return false;
  }
  virtual bool FindNeedles(TextNeedles& out) { return false; }
  virtual bool FindComparisons(TakeComparison take) { return false; }
  virtual bool ComparisonsStay() const { return true; }
  virtual bool TakesResult(idx_t kept, idx_t judged) { return true; }

 protected:
  std::unique_ptr<TableFilterCache> CreateBooleanCache(Vector& values,
                                                       idx_t count);
};

}  // namespace duckdb
