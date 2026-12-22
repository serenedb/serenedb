//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/delete_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/parser/parsed_expression.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/parser/tableref.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/query_node/delete.hpp"

namespace duckdb {

class DeleteStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::DELETE_STATEMENT;

public:
	DeleteStatement();

	std::unique_ptr<DeleteQueryNode> node;

protected:
	DeleteStatement(const DeleteStatement &other);

public:
	std::string ToString() const override;
	std::unique_ptr<SQLStatement> Copy() const override;
};

} // namespace duckdb
