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

#include "server/planner/operator/expression_get.hpp"

namespace duckdb {

std::vector<TableIndex> LogicalExpressionGet::GetTableIndex() const {
  return std::vector<TableIndex>{table_index};
}

}  // namespace duckdb
