//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/column_binding.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/basics.hpp"
#include <string>
#include "server/planner/table_index.hpp"
#include "server/planner/projection_index.hpp"
#include "server/parser/tree_delete.hpp"

#include <functional>

namespace duckdb {
class Serializer;
class Deserializer;

struct ColumnBinding {
	ColumnBinding();
	ColumnBinding(TableIndex table, ProjectionIndex column);

	TableIndex table_index;
	ProjectionIndex column_index;

public:
	std::string ToString() const;

	bool operator==(const ColumnBinding &rhs) const;
	bool operator!=(const ColumnBinding &rhs) const;
	static ProjectionIndex PushExpression(std::vector<std::unique_ptr<Expression>> &expressions, std::unique_ptr<Expression> new_expr);

	void Serialize(Serializer &serializer) const;
	static ColumnBinding Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
