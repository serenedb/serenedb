//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/query_node.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/tree_delete.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/common_table_expression_info.hpp"
#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

class Deserializer;
class Serializer;

enum class QueryNodeType : uint8_t {
	SELECT_NODE = 1,
	SET_OPERATION_NODE = 2,
	BOUND_SUBQUERY_NODE = 3,
	RECURSIVE_CTE_NODE = 4,
	UPDATE_QUERY_NODE = 7,
	DELETE_QUERY_NODE = 8,
	INSERT_QUERY_NODE = 9,
	MERGE_QUERY_NODE = 10,
	COPY_QUERY_NODE = 11
};

struct CommonTableExpressionInfo;

class CommonTableExpressionMap {
public:
	CommonTableExpressionMap();

	InsertionOrderPreservingMap<std::unique_ptr<CommonTableExpressionInfo>, Identifier, identifier_map_t<idx_t>> map;

public:
	std::string ToString() const;

	void Serialize(Serializer &serializer) const;
	static CommonTableExpressionMap Deserialize(Deserializer &deserializer);
};

class QueryNode {
public:
	explicit QueryNode(QueryNodeType type) : type(type) {
	}
	virtual ~QueryNode() {
	}

	//! The type of the query node, either SetOperation or Select
	QueryNodeType type;
	//! The set of result modifiers associated with this query node
	std::vector<std::unique_ptr<ResultModifier>> modifiers;
	//! CTEs (used by SelectNode and SetOperationNode)
	CommonTableExpressionMap cte_map;

public:
	//! Convert the query node to a string
	virtual std::string ToString() const = 0;

	virtual bool Equals(const QueryNode *other) const;

	//! Create a copy of this QueryNode
	virtual std::unique_ptr<QueryNode> Copy() const = 0;

	std::string ResultModifiersToString() const;
	static std::string SelectListToString(const std::vector<std::unique_ptr<ParsedExpression>> &select_list);

	virtual void Serialize(Serializer &serializer) const;
	static std::unique_ptr<QueryNode> Deserialize(Deserializer &deserializer);

protected:
	//! Copy base QueryNode properties from another expression to this one,
	//! used in Copy method
	void CopyProperties(QueryNode &other) const;

public:
	template <class TARGET>
	TARGET &Cast() {
		if (type != TARGET::TYPE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Failed to cast query node to type - query node type mismatch"));
		}
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		if (type != TARGET::TYPE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Failed to cast query node to type - query node type mismatch"));
		}
		return reinterpret_cast<const TARGET &>(*this);
	}
};

} // namespace duckdb
