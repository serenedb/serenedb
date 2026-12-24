#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/function/function_serialization.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/planner/expression_iterator.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

namespace duckdb {

static optional_ptr<const Expression> GetLambdaExpression(const BoundFunctionExpression &expr) {
	if (!expr.Function().HasBindLambdaCallback()) {
		return nullptr;
	}
	D_ASSERT(expr.BindInfo());
	return expr.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
}

BoundFunctionExpression::BoundFunctionExpression(BoundScalarFunction bound_function,
                                                 std::vector<std::unique_ptr<Expression>> arguments,
                                                 std::unique_ptr<FunctionData> bind_info_p, bool is_operator)
    : Expression(GetFunctionExpressionType(bound_function, arguments, bind_info_p.get()),
                 ExpressionClass::BOUND_FUNCTION, bound_function.GetReturnType()),
      function(std::move(bound_function)), children(std::move(arguments)), bind_info(std::move(bind_info_p)),
      is_operator(is_operator) {
	D_ASSERT(!function.GetName().empty());
}

ExpressionType BoundFunctionExpression::GetFunctionExpressionType(const BoundScalarFunction &bound_function,
                                                                  const std::vector<std::unique_ptr<Expression>> &arguments,
                                                                  optional_ptr<FunctionData> bind_info_p) {
	FunctionToStringInput input(bound_function, bind_info_p.get(), arguments);
	return bound_function.GetExpressionType(input);
}

bool BoundFunctionExpression::IsNodeVolatile() const {
	auto lambda_expr = GetLambdaExpression(*this);
	return function.GetStability() == FunctionStability::VOLATILE || (lambda_expr && lambda_expr->IsVolatile());
}

bool BoundFunctionExpression::IsConsistent() const {
	auto lambda_expr = GetLambdaExpression(*this);
	return function.GetStability() == FunctionStability::CONSISTENT && (!lambda_expr || lambda_expr->IsConsistent()) &&
	       Expression::IsConsistent();
}

bool BoundFunctionExpression::IsFoldable() const {
	// functions with side effects cannot be folded: they have to be executed once for every row
	auto lambda_expr = GetLambdaExpression(*this);
	if (lambda_expr && lambda_expr->IsVolatile()) {
		return false;
	}
	return function.GetStability() == FunctionStability::VOLATILE ? false : Expression::IsFoldable();
}

bool BoundFunctionExpression::CanThrow() const {
	auto lambda_expr = GetLambdaExpression(*this);
	return function.GetErrorMode() == FunctionErrors::CAN_THROW_RUNTIME_ERROR ||
	       (lambda_expr && lambda_expr->CanThrow()) || Expression::CanThrow();
}

bool BoundFunctionExpression::RequiresOrderedExecution() const {
	auto lambda_expr = GetLambdaExpression(*this);
	return function.RequiresOrderedExecution() || (lambda_expr && lambda_expr->RequiresOrderedExecution()) ||
	       Expression::RequiresOrderedExecution();
}

bool BoundFunctionExpression::IsParallelUnsafe() const {
	auto lambda_expr = GetLambdaExpression(*this);
	return function.IsParallelUnsafe() || (lambda_expr && lambda_expr->IsParallelUnsafe()) ||
	       Expression::IsParallelUnsafe();
}

std::string BoundFunctionExpression::ToString() const {
	if (function.HasToStringCallback()) {
		FunctionToStringInput input(function, bind_info.get(), children);
		return function.FunctionToString(input);
	}
	auto &function_name = function.GetName().GetIdentifierName();

	if (is_operator) {
		// built-in operator
		if (children.size() == 1) {
			if (absl::StrContains(function_name, "__postfix")) {
				return absl::StrCat("((", children[0]->ToString(), ")",
				                    absl::StrReplaceAll(function_name, {{"__postfix", ""}}), ")");
			}
			return absl::StrCat(function_name, "(", children[0]->ToString(), ")");
		}
		if (children.size() == 2) {
			return absl::StrCat("(", children[0]->ToString(), " ", function_name, " ", children[1]->ToString(), ")");
		}
	}

	// standard function call
	return absl::StrCat(SQLBuiltinFunction::ToString(function.GetName()), "(",
	                    absl::StrJoin(children, ", ", ToStringFormatter()), ")");
}

bool BoundFunctionExpression::PropagatesNullValues() const {
	return function.GetNullHandling() == FunctionNullHandling::SPECIAL_HANDLING ? false
	                                                                            : Expression::PropagatesNullValues();
}

hash_t BoundFunctionExpression::NodeHash() const {
	return CombineHash(Expression::NodeHash(), function.Hash());
}

bool BoundFunctionExpression::Equals(const BaseExpression &other_p) const {
	if (!Expression::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<BoundFunctionExpression>();
	if (other.function != function) {
		return false;
	}
	if (!Expression::ListEquals(children, other.children)) {
		return false;
	}
	if (!FunctionData::Equals(bind_info.get(), other.bind_info.get())) {
		return false;
	}
	return bound_role == other.bound_role && bound_search_path == other.bound_search_path;
}

std::unique_ptr<Expression> BoundFunctionExpression::Copy() const {
	std::vector<std::unique_ptr<Expression>> new_children;
	new_children.reserve(children.size());
	for (auto &child : children) {
		new_children.push_back(child->Copy());
	}
	return CopyWithChildren(std::move(new_children));
}

std::unique_ptr<Expression> BoundFunctionExpression::CopyWithChildren(std::vector<std::unique_ptr<Expression>> new_children) const {
	std::unique_ptr<FunctionData> new_bind_info = bind_info ? bind_info->Copy() : nullptr;

	auto copy =
	    std::make_unique<BoundFunctionExpression>(function, std::move(new_children), std::move(new_bind_info), is_operator);
	copy->bound_role = bound_role;
	copy->bound_search_path = bound_search_path;
	copy->CopyProperties(*this);
	return std::move(copy);
}

void BoundFunctionExpression::Verify() const {
	D_ASSERT(!function.GetName().empty());
	D_ASSERT(function.GetDefinition());
}

void BoundFunctionExpression::Serialize(Serializer &serializer) const {
	Expression::Serialize(serializer);
	serializer.WriteProperty(200, "return_type", return_type);
	serializer.WriteProperty(201, "children", children);
	FunctionSerializer::Serialize(serializer, function, bind_info.get());
	serializer.WriteProperty(202, "is_operator", is_operator);
	serializer.WritePropertyWithDefault<optional_idx>(203, "bound_role", bound_role, optional_idx());
	serializer.WritePropertyWithDefault<bool>(204, "has_bound_search_path", static_cast<bool>(bound_search_path),
	                                          false);
	serializer.WritePropertyWithDefault<std::string>(
	    205, "bound_search_path", bound_search_path ? CatalogSearchEntry::ListToString(*bound_search_path) : std::string(),
	    std::string());
}

std::unique_ptr<Expression> BoundFunctionExpression::Deserialize(Deserializer &deserializer) {
	auto return_type = deserializer.ReadProperty<LogicalType>(200, "return_type");
	auto children = deserializer.ReadProperty<std::vector<std::unique_ptr<Expression>>>(201, "children");

	auto entry = FunctionSerializer::Deserialize<BoundScalarFunction, ScalarFunctionCatalogEntry>(
	    deserializer, CatalogType::SCALAR_FUNCTION_ENTRY, children, return_type);

	auto is_operator = deserializer.ReadProperty<bool>(202, "is_operator");
	auto bound_role = deserializer.ReadPropertyWithExplicitDefault<optional_idx>(203, "bound_role", optional_idx());
	auto has_bound_search_path =
	    deserializer.ReadPropertyWithExplicitDefault<bool>(204, "has_bound_search_path", false);
	auto bound_search_path = deserializer.ReadPropertyWithExplicitDefault<std::string>(205, "bound_search_path", std::string());

	if (entry.first.HasBindExpressionCallback()) {
		// bind the function expression
		auto &context = deserializer.Get<ClientContext &>();
		auto bind_input = FunctionBindExpressionInput(context, entry.first, entry.second, children);
		// replace the function expression with the bound expression
		auto bound_expression = entry.first.GetBindExpressionCallback()(bind_input);
		if (bound_expression) {
			if (bound_expression->GetReturnType() != return_type) {
				return BoundCastExpression::AddCastToType(context, std::move(bound_expression), return_type);
			}
			return Expression::PreserveReturnType(return_type, std::move(bound_expression));
		}
		// Otherwise, fall through and continue on normally
	}
	auto result =
	    std::make_unique<BoundFunctionExpression>(std::move(entry.first), std::move(children), std::move(entry.second));
	result->is_operator = is_operator;
	result->bound_role = bound_role;
	if (has_bound_search_path) {
		result->bound_search_path =
		    std::make_shared<const std::vector<CatalogSearchEntry>>(CatalogSearchEntry::ParseList(bound_search_path));
	}
	if (result->return_type != return_type) {
		// return type mismatch - push a cast
		auto &context = deserializer.Get<ClientContext &>();
		return BoundCastExpression::AddCastToType(context, std::move(result), return_type);
	}
	return Expression::PreserveReturnType(return_type, std::move(result));
}

} // namespace duckdb
