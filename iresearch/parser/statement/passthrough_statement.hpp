//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/passthrough_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

//! Unparsed SQL forwarded as-is to the CONNECT-ed database; the text lives in `query`
class PassthroughStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::PASSTHROUGH_STATEMENT;

public:
	PassthroughStatement();

protected:
	PassthroughStatement(const PassthroughStatement &other) = default;

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
