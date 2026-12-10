//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression/bound_unnest_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/expression.hpp"

namespace duckdb {

//! Represents a function call that has been bound to a base function
class BoundUnnestExpression : public Expression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_UNNEST;

public:
	explicit BoundUnnestExpression(LogicalType return_type);

public:
	const unique_ptr<Expression> &Child() const {
		return child;
	}
	unique_ptr<Expression> &ChildMutable() {
		return child;
	}
	bool IsFoldable() const override;
	string ToString() const override;

	using Expression::Hash;
	bool Equals(const BaseExpression &other) const override;

	unique_ptr<Expression> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<Expression> Deserialize(Deserializer &deserializer);

protected:
	hash_t NodeHash() const override;

private:
	unique_ptr<Expression> child;
};
} // namespace duckdb
