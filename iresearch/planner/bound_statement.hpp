//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/bound_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/identifier.hpp"
#include <string>
#include <memory>
#include <vector>
#include "iresearch/common/enums/set_operation_type.hpp"

namespace duckdb {

class LogicalOperator;
struct LogicalType;
struct BoundStatement;
class ParsedExpression;
class Binder;

struct ExtraBoundInfo {
	SetOperationType setop_type = SetOperationType::NONE;
	std::vector<std::shared_ptr<Binder>> child_binders;
	std::vector<BoundStatement> bound_children;
	std::vector<std::unique_ptr<ParsedExpression>> original_expressions;
};

struct BoundStatement {
	std::unique_ptr<LogicalOperator> plan;
	std::vector<LogicalType> types;
	std::vector<Identifier> names;
	ExtraBoundInfo extra_info;
};

} // namespace duckdb
