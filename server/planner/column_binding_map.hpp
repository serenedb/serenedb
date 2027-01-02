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
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/parser/tree_delete.hpp"
#include "server/planner/column_binding.hpp"

namespace duckdb {

template<typename T>
using column_binding_map_t = irs::containers::FlatHashMap<ColumnBinding, T>;

using column_binding_set_t = irs::containers::FlatHashSet<ColumnBinding>;

void RebindColumns(std::unique_ptr<Expression>& expr,
                   const column_binding_map_t<ColumnBinding>& bindings);
void RebindColumns(LogicalOperator& op,
                   const column_binding_map_t<ColumnBinding>& bindings);

void CollectColumns(const Expression& expr, column_binding_set_t& columns);
void CollectColumns(const Expression& expr,
                    std::vector<ColumnBinding>& columns);

}  // namespace duckdb
