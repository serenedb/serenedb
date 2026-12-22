//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression/bound_unnest_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! Represents a function call that has been bound to a base function
class BoundUnnestExpression : public Expression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_UNNEST;

public:
	explicit BoundUnnestExpression(LogicalType return_type);

public:
	const std::unique_ptr<Expression> &Child() const {
		return child;
	}
	std::unique_ptr<Expression> &ChildMutable() {
		return child;
	}
	bool IsFoldable() const override;
	std::string ToString() const override;

	using Expression::Hash;
	bool Equals(const BaseExpression &other) const override;

	std::unique_ptr<Expression> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<Expression> Deserialize(Deserializer &deserializer);

protected:
	hash_t NodeHash() const override;

private:
	std::unique_ptr<Expression> child;
};
} // namespace duckdb
