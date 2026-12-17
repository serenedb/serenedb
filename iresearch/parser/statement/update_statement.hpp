//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/update_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/parser/tableref.hpp"
#include <vector>
#include "iresearch/parser/query_node.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

class UpdateSetInfo {
public:
	UpdateSetInfo();

public:
	std::unique_ptr<UpdateSetInfo> Copy() const;
	std::string ToString() const;
	static bool Equals(const std::unique_ptr<UpdateSetInfo> &left, const std::unique_ptr<UpdateSetInfo> &right);

	void Serialize(Serializer &serializer) const;
	static std::unique_ptr<UpdateSetInfo> Deserialize(Deserializer &deserializer);

public:
	// The condition that needs to be met to perform the update
	std::unique_ptr<ParsedExpression> condition;
	// The columns to update
	std::vector<Identifier> columns;
	std::vector<QueryLocation> column_locations;
	// The set expressions to execute
	std::vector<std::unique_ptr<ParsedExpression>> expressions;

protected:
	UpdateSetInfo(const UpdateSetInfo &other);
};

class UpdateQueryNode;

class UpdateStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::UPDATE_STATEMENT;

public:
	UpdateStatement();
	~UpdateStatement() override;

	std::unique_ptr<UpdateQueryNode> node;

protected:
	UpdateStatement(const UpdateStatement &other);

public:
	std::string ToString() const override;
	std::unique_ptr<SQLStatement> Copy() const override;
};

} // namespace duckdb
