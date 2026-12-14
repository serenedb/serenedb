//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/call_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class CallStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::CALL_STATEMENT;

public:
	CallStatement();

	std::unique_ptr<ParsedExpression> function;

protected:
	CallStatement(const CallStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};
} // namespace duckdb
