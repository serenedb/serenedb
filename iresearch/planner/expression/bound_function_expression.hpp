//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression/bound_function_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/planner/expression.hpp"

namespace duckdb {
class ScalarFunctionCatalogEntry;

//! Represents a function call that has been bound to a base function
class BoundFunctionExpression : public Expression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_FUNCTION;

public:
	BoundFunctionExpression(BoundScalarFunction bound_function, std::vector<std::unique_ptr<Expression>> arguments,
	                        std::unique_ptr<FunctionData> bind_info, bool is_operator = false);

public:
	const BoundScalarFunction &Function() const {
		return function;
	}
	BoundScalarFunction &FunctionMutable() {
		return function;
	}
	const std::vector<std::unique_ptr<Expression>> &GetChildren() const {
		return children;
	}
	std::vector<std::unique_ptr<Expression>> &GetChildrenMutable() {
		return children;
	}
	const std::unique_ptr<FunctionData> &BindInfo() const {
		return bind_info;
	}
	std::unique_ptr<FunctionData> &BindInfoMutable() {
		return bind_info;
	}
	bool IsOperator() const {
		return is_operator;
	}
	bool &IsOperatorMutable() {
		return is_operator;
	}
	optional_idx BoundRole() const {
		return bound_role;
	}
	optional_idx &BoundRoleMutable() {
		return bound_role;
	}
	const std::shared_ptr<const std::vector<CatalogSearchEntry>> &BoundSearchPath() const {
		return bound_search_path;
	}
	std::shared_ptr<const std::vector<CatalogSearchEntry>> &BoundSearchPathMutable() {
		return bound_search_path;
	}

	using Expression::IsVolatile;
	bool IsConsistent() const override;
	bool IsFoldable() const override;
	bool CanThrow() const override;
	bool RequiresOrderedExecution() const override;
	bool IsParallelUnsafe() const override;
	std::string ToString() const override;
	bool PropagatesNullValues() const override;
	bool Equals(const BaseExpression &other) const override;

	std::unique_ptr<Expression> Copy() const override;
	std::unique_ptr<Expression> CopyWithChildren(std::vector<std::unique_ptr<Expression>> new_children) const;
	void Verify() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<Expression> Deserialize(Deserializer &deserializer);

protected:
	bool IsNodeVolatile() const override;
	hash_t NodeHash() const override;

private:
	static ExpressionType GetFunctionExpressionType(const BoundScalarFunction &bound_function,
	                                                const std::vector<std::unique_ptr<Expression>> &arguments,
	                                                optional_ptr<FunctionData> bind_info);

private:
	//! The bound function expression
	BoundScalarFunction function;
	//! List of child-expressions of the function
	std::vector<std::unique_ptr<Expression>> children;
	//! The bound function data (if any)
	std::unique_ptr<FunctionData> bind_info;
	//! Whether or not the function is an operator, only used for rendering
	bool is_operator;
	optional_idx bound_role;
	std::shared_ptr<const std::vector<CatalogSearchEntry>> bound_search_path;
};

} // namespace duckdb
