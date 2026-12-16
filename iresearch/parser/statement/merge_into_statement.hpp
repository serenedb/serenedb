//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/statement/merge_into_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/parser/tableref.hpp"
#include <vector>
#include "iresearch/parser/query_node.hpp"
#include "iresearch/common/enums/merge_action_type.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"

namespace duckdb {
class Serializer;
class Deserializer;
class MergeQueryNode;

class MergeIntoAction {
public:
	//! The merge action type
	MergeActionType action_type;
	//! INSERT BY POSITION or INSERT BY NAME
	InsertColumnOrder column_order = InsertColumnOrder::INSERT_BY_POSITION;
	//! Whether or not this is a INSERT DEFAULT VALUES
	bool default_values = false;
	bool on_conflict_update = false;
	//! Condition - or NULL if this should always be performed for the given action
	std::unique_ptr<ParsedExpression> condition;
	//! The SET information (if action_type == MERGE_UPDATE)
	std::unique_ptr<UpdateSetInfo> update_info;
	//! Column names to insert into (if action_type == MERGE_INSERT)
	std::vector<Identifier> insert_columns;
	//! Set of expressions for INSERT
	std::vector<std::unique_ptr<ParsedExpression>> expressions;
	//! INSERT_BY_NAME exclude column list - columns to skip when generating the SET list
	identifier_set_t exclude_columns;

	std::string ToString() const;
	std::unique_ptr<MergeIntoAction> Copy() const;
	static bool Equals(const MergeIntoAction &left, const MergeIntoAction &right);

	void Serialize(Serializer &serializer) const;
	static std::unique_ptr<MergeIntoAction> Deserialize(Deserializer &deserializer);
};

class MergeIntoStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::MERGE_INTO_STATEMENT;

public:
	MergeIntoStatement();

	std::unique_ptr<MergeQueryNode> node;

protected:
	MergeIntoStatement(const MergeIntoStatement &other);

public:
	std::string ToString() const override;
	std::unique_ptr<SQLStatement> Copy() const override;
};

} // namespace duckdb
