#pragma once

#include "catalog/definition.h"
#include "iresearch/common/column_index.hpp"
#include <optional>
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class Expression;
class LogicalAggregate;

struct TableColumnOrigin {
	const sdb::catalog::TableDefinition *table;
	ColumnIndex column;
};

optional_idx GetDirectReferenceIndex(const Expression &expression, LogicalOperator &input);
optional_idx GetInvertibleReferenceIndex(const Expression &expression, LogicalOperator &input);
std::optional<TableColumnOrigin> GetTableColumnOrigin(LogicalOperator &op, idx_t output_idx, bool allow_filtered = false);
std::optional<TableColumnOrigin> GetTableColumnOrigin(LogicalOperator &op, const Expression &expression,
                                                 bool allow_filtered = false);
bool SameOrigin(const TableColumnOrigin &left, const TableColumnOrigin &right);
bool HasCompleteGrouping(const LogicalAggregate &aggregate);
optional_ptr<LogicalAggregate> FindUnaryAggregate(LogicalOperator &op);

} // namespace duckdb
