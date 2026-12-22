//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression/window_range_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/expression/window_expression.hpp"

namespace duckdb {
class Expression;

//! A coercion inserted while binding a RANGE boundary, without executable bind data.
struct WindowRangeCast {
	LogicalType source_type;
	LogicalType target_type;
	bool try_cast;
	bool default_cast;

	void Serialize(Serializer &serializer) const;
	static WindowRangeCast Deserialize(Deserializer &deserializer);

	static bool Capture(const Expression &expression, optional_ptr<const Expression> input,
	                    std::vector<WindowRangeCast> &casts);
	static optional_ptr<const Expression> Match(const Expression &expression, const std::vector<WindowRangeCast> &casts);
};

//! Identifies the binder-produced call and its live operands; it owns no column bindings or expressions.
struct WindowRangeBoundary {
	WindowBoundary boundary = WindowBoundary::INVALID;
	OrderType direction = OrderType::INVALID;
	QualifiedName function_name;
	std::vector<LogicalType> arguments;
	LogicalType return_type;
	LogicalType order_type;
	LogicalType offset_type;
	std::vector<WindowRangeCast> order_casts;
	std::vector<WindowRangeCast> result_casts;

	void Serialize(Serializer &serializer) const;
	static std::unique_ptr<WindowRangeBoundary> Deserialize(Deserializer &deserializer);

	static std::unique_ptr<WindowRangeBoundary> Capture(const Expression &expression, optional_ptr<const Expression> order,
	                                               optional_ptr<const Expression> offset);
	optional_ptr<const Expression> Match(const Expression &expression, const Expression &order) const;
};
} // namespace duckdb
