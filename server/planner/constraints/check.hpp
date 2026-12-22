//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/constraints/bound_check_constraint.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/containers/node_hash_set.hpp"
#include "server/parser/constraints/check.hpp"
#include "server/planner/bound_constraint.hpp"
#include "server/planner/expression/expression.hpp"
#include "iresearch/utils/containers/index_map.hpp"

namespace duckdb {

//! The CheckConstraint contains an expression that must evaluate to TRUE for
//! every row in a table
class BoundCheckConstraint : public BoundConstraint {
public:
	static constexpr const ConstraintType TYPE = ConstraintType::CHECK;

public:
	explicit BoundCheckConstraint(const CheckConstraint &source)
	    : BoundConstraint(ConstraintType::CHECK), source(source) {
	}

	//! The expression
	std::unique_ptr<Expression> expression;
	//! The columns used by the CHECK constraint
	physical_index_set_t bound_columns;
	const CheckConstraint &source;

public:
	std::unique_ptr<BoundConstraint> Copy() const override {
		auto result = std::make_unique<BoundCheckConstraint>(source);
		result->expression = expression->Copy();
		result->bound_columns = bound_columns;
		return std::move(result);
	}
};

} // namespace duckdb
