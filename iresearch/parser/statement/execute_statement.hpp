//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/execute_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/planner/expression/bound_parameter_data.hpp"

namespace duckdb {

class ExecuteStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::EXECUTE_STATEMENT;

public:
	ExecuteStatement();

	Identifier name;
	identifier_map_t<std::unique_ptr<ParsedExpression>> named_values;
	//! Parameter values that are already typed - set when executing a prepared statement through the C/C++ API
	//! instead of through SQL, where the values would have to be bound as literals first
	identifier_map_t<BoundParameterData> bound_values;

protected:
	ExecuteStatement(const ExecuteStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};
} // namespace duckdb
