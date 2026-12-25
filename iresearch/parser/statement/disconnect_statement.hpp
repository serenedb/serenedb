//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/disconnect_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/disconnect_info.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class DisconnectStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::DISCONNECT_STATEMENT;

public:
	DisconnectStatement();

	std::unique_ptr<DisconnectInfo> info;

protected:
	DisconnectStatement(const DisconnectStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
