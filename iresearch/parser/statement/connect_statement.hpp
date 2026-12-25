//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/connect_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/connect_info.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class ConnectStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::CONNECT_STATEMENT;

public:
	ConnectStatement();

	std::unique_ptr<ConnectInfo> info;

protected:
	ConnectStatement(const ConnectStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
