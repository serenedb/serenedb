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

#include "server/planner/operator/filter.hpp"

#include <ranges>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/planner/operator/empty_result.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownFilter(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_FILTER);
  auto& filter = downCast<LogicalFilter>(*op);
  if (filter.HasProjectionMap()) {
    return FinishPushdown(std::move(op));
  }
  // filter: gather the filters and remove the filter from the set of operations
  filter.expressions.append_range(
    ExtractFilters([](const Filter& f) { return f.has_barrier; }) |
    std::views::as_rvalue);
  for (auto& expression : filter.expressions) {
    if (AddFilter(std::move(expression)) == FilterResult::UNSATISFIABLE) {
      // filter statically evaluates to false, strip tree
      return std::make_unique<LogicalEmptyResult>(std::move(op));
    }
  }
  GenerateFilters();
  return Rewrite(std::move(filter.children[0]));
}

}  // namespace duckdb
