//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression/bound_default_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/planner/expression/expression.hpp"

namespace duckdb {

class BoundDefaultExpression : public Expression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_DEFAULT;

public:
	explicit BoundDefaultExpression(LogicalType type = LogicalType())
	    : Expression(ExpressionType::VALUE_DEFAULT, ExpressionClass::BOUND_DEFAULT, std::move(type)) {
	}

public:
	bool IsScalar() const override {
		return false;
	}
	bool IsFoldable() const override {
		return false;
	}

	std::string ToString() const override {
		return "DEFAULT";
	}

	std::unique_ptr<Expression> Copy() const override {
		return std::make_unique<BoundDefaultExpression>(return_type);
	}

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<Expression> Deserialize(Deserializer &deserializer);
};
} // namespace duckdb
