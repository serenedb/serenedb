//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/query_node/delete_query_node.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {
class Serializer;
class Deserializer;

//! DeleteQueryNode represents a DELETE DML statement as a QueryNode,
//! enabling serialization and use as a CTE body.
class DeleteQueryNode : public QueryNode {
public:
	static constexpr const QueryNodeType TYPE = QueryNodeType::DELETE_QUERY_NODE;

public:
	DeleteQueryNode();

	//! The condition for the DELETE (WHERE clause)
	std::unique_ptr<ParsedExpression> condition;
	//! The table to delete from
	std::unique_ptr<TableRef> table;
	//! USING clauses
	std::vector<std::unique_ptr<TableRef>> using_clauses;
	//! keep track of optional returningList if statement contains a RETURNING keyword
	std::vector<std::unique_ptr<ParsedExpression>> returning_list;
	//! True iff this DeleteQueryNode was synthesized from a TRUNCATE TABLE
	//! statement. Carries the user's intent past the parser so downstream
	//! catalogs can dispatch to a truncate-specific physical operator
	//! (different transactional semantics than per-row DELETE).
	bool is_truncate = false;
	bool truncate_cascade = false;
	bool truncate_restart_identity = false;
	std::vector<std::unique_ptr<TableRef>> truncate_group;

public:
	std::string ToString() const override;
	bool Equals(const QueryNode *other) const override;
	std::unique_ptr<QueryNode> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<QueryNode> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
