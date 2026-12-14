//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/multi_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class MultiStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::MULTI_STATEMENT;

public:
	MultiStatement();

	std::vector<std::unique_ptr<SQLStatement>> statements;
	idx_t written_statement = 0;

protected:
	MultiStatement(const MultiStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
