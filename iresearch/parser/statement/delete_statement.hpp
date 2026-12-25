//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/delete_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"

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
