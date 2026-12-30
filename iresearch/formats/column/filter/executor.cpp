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

#include "iresearch/formats/column/filter/executor.hpp"

#include "iresearch/formats/column/filter/boolean_cache.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

bool FilterExecutor::FilterValue(const_data_ptr_t value, bool valid) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("FilterValue called on a filter executor that does "
                          "not filter single values"));
}

void FilterExecutor::FilterMask(Vector& vector, idx_t count, uint64_t* mask) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG(
      "FilterMask called on a filter executor that does not filter masks"));
}

std::unique_ptr<TableFilterCache> FilterExecutor::CreateCache(Vector& values,
                                                              idx_t count) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Filter executor does not support cached evaluation"));
}

std::unique_ptr<TableFilterCache> FilterExecutor::CreateBooleanCache(
  Vector& values, idx_t count) {
  SelectionVector selected;
  auto selected_count = count;
  FilterSelection(selected, values, count, selected_count);
  return std::make_unique<BooleanFilterCache>(selected, selected_count, count);
}

}  // namespace duckdb
