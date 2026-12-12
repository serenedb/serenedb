//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/expression/function_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/strings/str_cat.h>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

// An argument passed to a function, consisting of an optional name and an expression.
// The name is used for named arguments, and the expression is the value of the argument.
class FunctionArgument {
public:
	// NOLINTNEXTLINE (allow implicit conversions)
	FunctionArgument(unique_ptr<ParsedExpression> expression_p) : expression(std::move(expression_p)) {
	}

	FunctionArgument(Identifier name_p, unique_ptr<ParsedExpression> expression_p)
	    : name(std::move(name_p)), expression(std::move(expression_p)) {
	}

	const Identifier &GetName() const {
		return name;
	}

	bool HasName() const {
		return !name.empty();
	}

	unique_ptr<ParsedExpression> &GetExpressionMutable() {
		return expression;
	}
	const ParsedExpression &GetExpression() const {
		return *expression;
	}

	FunctionArgument Copy() const {
		return FunctionArgument(name, expression ? expression->Copy() : nullptr);
	}

	bool Equals(const FunctionArgument &other) const {
		if (name != other.name) {
			return false;
		}
		if (expression && other.expression) {
			return expression->Equals(*other.expression);
		}
		return !expression && !other.expression;
	}

	string ToString() const {
		if (name.empty()) {
			return expression->ToString();
		}
		return absl::StrCat(SQLIdentifier::ToString(name), " := ", expression->ToString());
	}

	void Serialize(Serializer &serializer) const;
	static FunctionArgument Deserialize(Deserializer &deserializer);

private:
	Identifier name;
	unique_ptr<ParsedExpression> expression;
};

//! Represents a function call
class FunctionExpression : public ParsedExpression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::FUNCTION;

public:
	DUCKDB_API FunctionExpression(const QualifiedName &function_name, vector<unique_ptr<ParsedExpression>> children,
	                              unique_ptr<ParsedExpression> filter = nullptr,
	                              unique_ptr<OrderModifier> order_bys = nullptr, bool distinct = false,
	                              bool is_operator = false, bool export_state = false);
	DUCKDB_API FunctionExpression(const Identifier &function_name, vector<unique_ptr<ParsedExpression>> children,
	                              unique_ptr<ParsedExpression> filter = nullptr,
	                              unique_ptr<OrderModifier> order_bys = nullptr, bool distinct = false,
	                              bool is_operator = false, bool export_state = false);
	DUCKDB_API FunctionExpression(const QualifiedName &function_name, vector<FunctionArgument> children,
	                              unique_ptr<ParsedExpression> filter = nullptr,
	                              unique_ptr<OrderModifier> order_bys = nullptr, bool distinct = false,
	                              bool is_operator = false, bool export_state = false);
	DUCKDB_API FunctionExpression(const Identifier &function_name, vector<FunctionArgument> children,
	                              unique_ptr<ParsedExpression> filter = nullptr,
	                              unique_ptr<OrderModifier> order_bys = nullptr, bool distinct = false,
	                              bool is_operator = false, bool export_state = false);

	DUCKDB_API static unique_ptr<FunctionExpression> Builtin(const Identifier &function_name,
	                                                         vector<unique_ptr<ParsedExpression>> children);
	DUCKDB_API static unique_ptr<FunctionExpression> Builtin(const Identifier &function_name,
	                                                         vector<FunctionArgument> arguments);
	DUCKDB_API static void SetBuiltinPrefix(string prefix);

public:
	const QualifiedName &GetQualifiedName() const {
		return qualified_name;
	}
	QualifiedName &GetQualifiedNameMutable() {
		return qualified_name;
	}
	void SetQualifiedName(QualifiedName name) {
		qualified_name = std::move(name);
	}
	void SetQualifiedName(Identifier catalog, Identifier schema, Identifier name) {
		qualified_name = QualifiedName(std::move(catalog), std::move(schema), std::move(name));
	}
	const Identifier &FunctionName() const {
		return qualified_name.Name();
	}
	void SetFunctionName(string function_name_p) {
		qualified_name = qualified_name.WithName(Identifier(std::move(function_name_p)));
	}
	bool IsOperator() const {
		return is_operator;
	}
	bool &IsOperatorMutable() {
		return is_operator;
	}
	//! Whether this call was produced from operator syntax (LIKE / SIMILAR TO / ~ / ~* / GLOB).
	//! Unlike is_operator (which drives operator rendering and must stay false for functions whose
	//! name is not a real infix symbol, e.g. regexp_full_match), this only marks the origin so
	//! PG-compatible target-list naming yields "?column?".
	bool IsFromOperator() const {
		return from_operator;
	}
	bool &FromOperatorMutable() {
		return from_operator;
	}
	bool IsBuiltin() const {
		return builtin;
	}
	bool &BuiltinMutable() {
		return builtin;
	}
	bool Distinct() const {
		return distinct;
	}
	bool &DistinctMutable() {
		return distinct;
	}
	const unique_ptr<ParsedExpression> &Filter() const {
		return filter;
	}
	unique_ptr<ParsedExpression> &FilterMutable() {
		return filter;
	}
	const unique_ptr<OrderModifier> &OrderBy() const {
		return order_bys;
	}
	unique_ptr<OrderModifier> &OrderByMutable() {
		return order_bys;
	}
	bool ExportState() const {
		return export_state;
	}
	bool &ExportStateMutable() {
		return export_state;
	}

	string ToString() const override;

	unique_ptr<ParsedExpression> Copy() const override;

	bool Equals(const ParsedExpression &other) const override;
	hash_t NodeHash() const override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<ParsedExpression> Deserialize(Deserializer &deserializer);

	void Verify() const override;

	//! Returns a pointer to the lambda expression, if the function has a lambda expression as a child, else nullptr.
	optional_ptr<ParsedExpression> IsLambdaFunction();

	bool IsLegacyFunctionCall() const {
		return is_legacy_function_call;
	}

	const vector<FunctionArgument> &GetArguments() const {
		return arguments;
	}
	vector<FunctionArgument> &GetArgumentsMutable() {
		return arguments;
	}
	idx_t PositionalArgumentCount() const;

private:
	//! Qualified name of the function (catalog.schema.name)
	QualifiedName qualified_name;
	//! Whether or not the function is an operator, only used for rendering
	bool is_operator;
	//! Whether this call originated from operator syntax; only used for "?column?" target-list naming
	bool from_operator = false;
	bool builtin = false;
	//! List of arguments to the function
	vector<FunctionArgument> arguments;
	//! Whether or not the aggregate function is distinct, only used for aggregates
	bool distinct;
	//! Expression representing a filter, only used for aggregates
	unique_ptr<ParsedExpression> filter;
	//! Modifier representing an ORDER BY, only used for aggregates
	unique_ptr<OrderModifier> order_bys;
	//! whether this function should export its state or not
	bool export_state;

	//! Whether this function is a legacy function call, which means it was parsed from a function call that does not
	//! use the new function argument syntax. This is used to determine how to handle named arguments during binding.
	bool is_legacy_function_call = false;

private:
	FunctionExpression();
};
} // namespace duckdb
