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

#include <memory>
#include <string_view>

#include "iresearch/formats/column/codecs/text/entry_ranges.hpp"
#include "iresearch/formats/column/filter/cache.hpp"
#include "iresearch/formats/column/filter/dynamic_filter_data.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/sync/published.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class TextLookup {
 public:
  virtual uint32_t Lower(std::string_view key) = 0;
  virtual uint32_t Upper(std::string_view key) = 0;

  bool BoundMoved() const noexcept {
    return bound && !bound_constant.IsNewest(bound->Constant());
  }

  uint32_t lookup_size = 0;
  bool sorted = false;
  std::shared_ptr<DynamicFilterData> bound;
  irs::Published<Value>::Reader bound_constant;

 protected:
  ~TextLookup() = default;
};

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
  virtual bool FindEntries(TextLookup& lookup,
                           irs::codecs::text::EntryRanges& out) {
    return false;
  }

 protected:
  std::unique_ptr<TableFilterCache> CreateBooleanCache(Vector& values,
                                                       idx_t count);
};

}  // namespace duckdb
