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

#include <optional>

#include "iresearch/types/column_index.hpp"
#include "server/catalog/definition.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class Expression;
class LogicalAggregate;

struct TableColumnOrigin {
  const sdb::catalog::TableDefinition* table;
  ColumnIndex column;
};

optional_idx GetDirectReferenceIndex(const Expression& expression,
                                     LogicalOperator& input);
optional_idx GetInvertibleReferenceIndex(const Expression& expression,
                                         LogicalOperator& input);
std::optional<TableColumnOrigin> GetTableColumnOrigin(
  LogicalOperator& op, idx_t output_idx, bool allow_filtered = false);
std::optional<TableColumnOrigin> GetTableColumnOrigin(
  LogicalOperator& op, const Expression& expression,
  bool allow_filtered = false);
bool SameOrigin(const TableColumnOrigin& left, const TableColumnOrigin& right);
bool HasCompleteGrouping(const LogicalAggregate& aggregate);
optional_ptr<LogicalAggregate> FindUnaryAggregate(LogicalOperator& op);

}  // namespace duckdb
