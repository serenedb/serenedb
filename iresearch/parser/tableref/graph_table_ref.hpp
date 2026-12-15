//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/tableref/graph_table_ref.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {

enum class GraphElementPatternKind : uint8_t {
	VERTEX = 1,
	EDGE_LEFT = 2,
	EDGE_RIGHT = 3,
	EDGE_ANY = 4,
	NESTED_PATH = 5,
};

enum class GraphPathSearch : uint8_t {
	ALL = 0,
	ANY = 1,
	ANY_SHORTEST = 2,
	ALL_SHORTEST = 3,
	SHORTEST = 4,
	SHORTEST_GROUP = 5,
};

enum class GraphPathMode : uint8_t {
	WALK = 0,
	TRAIL = 1,
	ACYCLIC = 2,
	SIMPLE = 3,
};

struct GraphPathPrefix {
	GraphPathSearch search = GraphPathSearch::ALL;
	idx_t count = 1;
};

struct GraphPatternQuantifier {
	optional_idx min_count;
	optional_idx max_count;
	bool questioned = false;
};

struct GraphElementPattern {
	GraphElementPatternKind kind = GraphElementPatternKind::VERTEX;
	Identifier variable;
	std::vector<Identifier> labels;
	std::unique_ptr<ParsedExpression> where_clause;
	optional_idx min_count;
	optional_idx max_count;
	bool questioned = false;
	std::vector<GraphElementPattern> path;

	bool IsEdge() const {
		return kind == GraphElementPatternKind::EDGE_LEFT || kind == GraphElementPatternKind::EDGE_RIGHT ||
		       kind == GraphElementPatternKind::EDGE_ANY;
	}
	bool IsQuantified() const {
		return min_count.IsValid();
	}

	GraphElementPattern Copy() const;
	bool Equals(const GraphElementPattern &other) const;
	void Serialize(Serializer &serializer) const;
	static GraphElementPattern Deserialize(Deserializer &deserializer);
};

struct GraphPathPattern {
	GraphPathSearch search = GraphPathSearch::ALL;
	idx_t search_count = 1;
	GraphPathMode mode = GraphPathMode::WALK;
	std::vector<GraphElementPattern> elements;

	GraphPathPattern Copy() const;
	bool Equals(const GraphPathPattern &other) const;
	void Serialize(Serializer &serializer) const;
	static GraphPathPattern Deserialize(Deserializer &deserializer);
};

class GraphTableRef : public TableRef {
public:
	static constexpr TableReferenceType TYPE = TableReferenceType::GRAPH_TABLE;

	GraphTableRef();

	QualifiedName graph_name;
	std::vector<GraphPathPattern> path_patterns;
	std::unique_ptr<ParsedExpression> where_clause;
	std::vector<std::unique_ptr<ParsedExpression>> columns;

	std::string ToString() const final;
	bool Equals(const TableRef &other_p) const final;
	std::unique_ptr<TableRef> Copy() final;
	void Serialize(Serializer &serializer) const final;
	static std::unique_ptr<TableRef> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
