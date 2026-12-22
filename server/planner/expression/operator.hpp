//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression/bound_operator_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/planner/expression/expression.hpp"

namespace duckdb {

class BoundOperatorExpression : public Expression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_OPERATOR;

public:
	BoundOperatorExpression(ExpressionType type, LogicalType return_type);

public:
	const std::vector<std::unique_ptr<Expression>> &GetChildren() const {
		return children;
	}
	std::vector<std::unique_ptr<Expression>> &GetChildrenMutable() {
		return children;
	}
	std::string ToString() const override;

	bool Equals(const BaseExpression &other) const override;

	std::unique_ptr<Expression> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<Expression> Deserialize(Deserializer &deserializer);

private:
	std::vector<std::unique_ptr<Expression>> children;
};
} // namespace duckdb
