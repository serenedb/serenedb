//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/column_binding.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include <string>
#include "iresearch/common/table_index.hpp"
#include "iresearch/common/projection_index.hpp"

#include <functional>
#include <utility>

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
	template <typename H>
	friend H AbslHashValue(H state, const ColumnBinding &binding) {
		return H::combine(std::move(state), binding.table_index, binding.column_index);
	}
	static ProjectionIndex PushExpression(std::vector<std::unique_ptr<Expression>> &expressions, std::unique_ptr<Expression> new_expr);

	void Serialize(Serializer &serializer) const;
	static ColumnBinding Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
