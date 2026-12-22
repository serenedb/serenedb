//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression/bound_parameter_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/planner/expression/expression.hpp"
#include "server/planner/bound_parameter_map.hpp"

namespace duckdb {

class BoundParameterExpression : public Expression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_PARAMETER;

public:
	explicit BoundParameterExpression(const duckdb::Identifier &identifier);

public:
	const duckdb::Identifier &Identifier() const {
		return identifier;
	}
	duckdb::Identifier &IdentifierMutable() {
		return identifier;
	}
	const std::shared_ptr<BoundParameterData> &ParameterData() const {
		return parameter_data;
	}
	std::shared_ptr<BoundParameterData> &ParameterDataMutable() {
		return parameter_data;
	}

	bool IsScalar() const override;
	bool HasParameter() const override;
	bool IsFoldable() const override;

	std::string ToString() const override;

	bool Equals(const BaseExpression &other) const override;
	using Expression::Hash;
	std::unique_ptr<Expression> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<Expression> Deserialize(Deserializer &deserializer);

protected:
	hash_t NodeHash() const override;

private:
	BoundParameterExpression(bound_parameter_map_t &global_parameter_set, duckdb::Identifier identifier,
	                         LogicalType return_type, std::shared_ptr<BoundParameterData> parameter_data);

private:
	duckdb::Identifier identifier;
	std::shared_ptr<BoundParameterData> parameter_data;
};

} // namespace duckdb
