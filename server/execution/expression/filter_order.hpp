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

#include <vector>

#include "iresearch/formats/column/filter/adaptive_filter.hpp"
#include "iresearch/runtime/filter_reorder.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/set.hpp"

namespace duckdb {

double PriceOf(const Expression& condition);
double PriceOf(const TableFilter& filter);

FilterOrder OrderOf(const Expression& conjunction, FilterReorder reorder);
FilterOrder OrderOf(const TableFilterSet& filters,
                    std::vector<idx_t> positions = {});

}  // namespace duckdb
