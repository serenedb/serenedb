//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/prepare_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/planner/expression/bound_parameter_data.hpp"

namespace duckdb {

class PrepareStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::PREPARE_STATEMENT;

public:
	PrepareStatement();

	std::unique_ptr<SQLStatement> statement;
	Identifier name;
	//! Type-only per-parameter hints (e.g. PG protocol Parse OIDs): they pin a parameter's bind type without
	//! constant-folding it, so the slot is re-bound at execute
	case_insensitive_map_t<LogicalType> parameter_type_hints;
	identifier_map_t<BoundParameterData> parameter_values;

protected:
	PrepareStatement(const PrepareStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};
} // namespace duckdb
