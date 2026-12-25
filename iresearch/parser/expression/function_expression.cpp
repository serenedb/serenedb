#include "iresearch/parser/expression/function_expression.hpp"

#include <span>
#include <utility>
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

std::string Infix(const FunctionArgument &left, std::string_view op, std::span<const FunctionArgument> right) {
	const bool has_escape = right.size() == 2;
	return absl::StrCat("(", left.ToString(), " ", op, " ", right[0].ToString(), has_escape ? " ESCAPE " : "",
	                    has_escape ? right[1].ToString() : std::string(), ")");
}

optional_ptr<const FunctionExpression> SimilarToPattern(const ParsedExpression &pattern) {
	const auto called = [](const ParsedExpression &expression, std::string_view name) {
		return expression.GetExpressionClass() == ExpressionClass::FUNCTION &&
		       expression.Cast<FunctionExpression>().FunctionName() == name;
	};
	if (!called(pattern, "||")) {
		return nullptr;
	}
	auto &parts = pattern.Cast<FunctionExpression>().GetArguments();
	if (parts.size() != 2 || !called(parts[1].GetExpression(), "similar_to_escape")) {
		return nullptr;
	}
	return parts[1].GetExpression().Cast<FunctionExpression>();
}

std::string OperatorAsWritten(const FunctionExpression &call) {
	auto &name = call.FunctionName();
	auto &arguments = call.GetArguments();
	if (arguments.size() < 2) {
		return {};
	}
	const auto right = std::span(arguments).subspan(1);
	if (name == "regexp_matches") {
		return Infix(arguments[0], right.size() == 1 ? "~" : "~*", right.first(1));
	}
	if (name == "pg_json_extract_path") {
		return Infix(arguments[0], "#>", right);
	}
	if (name == "pg_json_extract_path_text") {
		return Infix(arguments[0], "#>>", right);
	}
	if (name == "like_escape") {
		return Infix(arguments[0], "LIKE", right);
	}
	if (name == "ilike_escape") {
		return Infix(arguments[0], "ILIKE", right);
	}
	if (name == "regexp_full_match") {
		if (auto pattern = SimilarToPattern(right[0].GetExpression())) {
			return Infix(arguments[0], "SIMILAR TO", pattern->GetArguments());
		}
	}
	return {};
}

bool IsTrim(const QualifiedName &function) {
	return function.Name() == "trim" && (function.Schema().empty() || function.Schema() == "pg_catalog");
}

} // namespace

FunctionExpression::FunctionExpression() : ParsedExpression(ExpressionType::FUNCTION, ExpressionClass::FUNCTION) {
}

FunctionExpression::FunctionExpression(const QualifiedName &function_name,
                                       std::vector<std::unique_ptr<ParsedExpression>> children_p,
                                       std::unique_ptr<ParsedExpression> filter, std::unique_ptr<OrderModifier> order_bys_p,
                                       bool distinct, bool is_operator, bool export_state_p)
    : ParsedExpression(ExpressionType::FUNCTION, ExpressionClass::FUNCTION), is_operator(is_operator),
      distinct(distinct), export_state(export_state_p),
      qualified_name(
          function_name.WithName(Identifier(absl::AsciiStrToLower(function_name.Name().GetIdentifierName())))),
      filter(std::move(filter)), order_bys(std::move(order_bys_p)) {
	arguments.reserve(children_p.size());
	for (auto &child : children_p) {
		arguments.emplace_back(std::move(child));
	}
	D_ASSERT(!function_name.Name().empty());
	if (!order_bys) {
		order_bys = std::make_unique<OrderModifier>();
	}
}

FunctionExpression::FunctionExpression(const Identifier &function_name, std::vector<std::unique_ptr<ParsedExpression>> children_p,
                                       std::unique_ptr<ParsedExpression> filter, std::unique_ptr<OrderModifier> order_bys,
                                       bool distinct, bool is_operator, bool export_state_p)
    : FunctionExpression(QualifiedName(function_name), std::move(children_p), std::move(filter), std::move(order_bys),
                         distinct, is_operator, export_state_p) {
}

FunctionExpression::FunctionExpression(const QualifiedName &function_name, std::vector<FunctionArgument> children,
                                       std::unique_ptr<ParsedExpression> filter, std::unique_ptr<OrderModifier> order_bys_p,
                                       bool distinct, bool is_operator, bool export_state)
    : ParsedExpression(ExpressionType::FUNCTION, ExpressionClass::FUNCTION), is_operator(is_operator),
      distinct(distinct), export_state(export_state),
      qualified_name(
          function_name.WithName(Identifier(absl::AsciiStrToLower(function_name.Name().GetIdentifierName())))),
      arguments(std::move(children)), filter(std::move(filter)), order_bys(std::move(order_bys_p)) {
	D_ASSERT(!function_name.Name().empty());
	if (!order_bys) {
		this->order_bys = std::make_unique<OrderModifier>();
	}
}

FunctionExpression::FunctionExpression(const Identifier &function_name, std::vector<FunctionArgument> children,
                                       std::unique_ptr<ParsedExpression> filter, std::unique_ptr<OrderModifier> order_bys,
                                       bool distinct, bool is_operator, bool export_state)
    : FunctionExpression(QualifiedName(function_name), std::move(children), std::move(filter), std::move(order_bys),
                         distinct, is_operator, export_state) {
}

std::unique_ptr<FunctionExpression> FunctionExpression::Builtin(const Identifier &function_name,
                                                           std::vector<std::unique_ptr<ParsedExpression>> children) {
	auto result = std::make_unique<FunctionExpression>(function_name, std::move(children));
	result->builtin = true;
	return result;
}

std::unique_ptr<FunctionExpression> FunctionExpression::Builtin(const Identifier &function_name,
                                                           std::vector<FunctionArgument> arguments) {
	auto result = std::make_unique<FunctionExpression>(function_name, std::move(arguments));
	result->builtin = true;
	return result;
}

std::string FunctionExpression::ToString() const {
	if ((is_operator || from_operator) && absl::ascii_isalpha(FunctionName().GetIdentifierName().front())) {
		if (auto written = OperatorAsWritten(*this); !written.empty()) {
			return written;
		}
	}
	if (is_operator) {
		// built-in operator
		D_ASSERT(!distinct);
		if (arguments.size() == 1) {
			if (absl::StrContains(qualified_name.Name().GetIdentifierName(), "__postfix")) {
				return absl::StrCat("((", arguments[0].ToString(), ")",
				                    absl::StrReplaceAll(qualified_name.Name().GetIdentifierName(), {{"__postfix", ""}}),
				                    ")");
			}
			return absl::StrCat("(", qualified_name.Name().GetIdentifierName(), "(", arguments[0].ToString(), "))");
		}
		if (arguments.size() == 2) {
			return absl::StrCat("(", arguments[0].ToString(), " ", qualified_name.Name().GetIdentifierName(), " ",
			                    arguments[1].ToString(), ")");
		}
	}
	if (IsTrim(qualified_name) && (arguments.size() == 1 || arguments.size() == 2)) {
		const bool has_characters = arguments.size() == 2;
		return absl::StrCat("TRIM(BOTH ", has_characters ? arguments[1].ToString() : std::string(),
		                    has_characters ? " " : "", "FROM ", arguments[0].ToString(), ")");
	}
	// standard function call - render the full qualification, the schema path can be nested (e.g. s1.s2.s3.my_macro)
	auto result = builtin ? std::string() : qualified_name.QualificationToString();
	const bool count_star = arguments.empty() && FunctionName() == "count_star";
	if (count_star) {
		result += "count(*";
	} else {
		absl::StrAppend(&result, SQLIdentifier::ToString(qualified_name.Name()), "(", distinct ? "DISTINCT " : "");
	}
	std::string_view separator;
	for (auto &argument : arguments) {
		absl::StrAppend(&result, separator, argument.ToString());
		separator = ", ";
	}
	if (order_bys && !order_bys->orders.empty()) {
		absl::StrAppend(&result, arguments.empty() ? ") WITHIN GROUP (" : "", " ORDER BY ",
		                absl::StrJoin(order_bys->orders, ", ", ToStringFormatter()));
	}
	result += ')';
	if (filter) {
		absl::StrAppend(&result, " FILTER (WHERE ", filter->ToString(), ")");
	}
	if (export_state) {
		result += " EXPORT_STATE";
	}
	return result;
}

void FunctionExpression::Verify() const {
	D_ASSERT(!qualified_name.Name().empty());
}

optional_ptr<ParsedExpression> FunctionExpression::IsLambdaFunction() {
	// Check the children for lambda expressions.
	for (auto &child : arguments) {
		if (child.GetExpression().GetExpressionClass() == ExpressionClass::LAMBDA) {
			return *child.GetExpressionMutable();
		}
	}
	return nullptr;
}

idx_t FunctionExpression::PositionalArgumentCount() const {
	const bool named_or_star = absl::c_any_of(arguments, [](const FunctionArgument &argument) {
		return argument.HasName() || argument.GetExpression().GetExpressionClass() == ExpressionClass::STAR;
	});
	return named_or_star ? DConstants::INVALID_INDEX : arguments.size();
}

void FunctionExpression::Serialize(Serializer &serializer) const {
	ParsedExpression::Serialize(serializer);
	const bool serenedb = serializer.ShouldSerialize(StorageVersion::SDB_V1);
	const auto written = builtin && !serenedb ? QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(),
	                                                          qualified_name.Name())
	                                          : qualified_name;
	serializer.WritePropertyWithDefault<Identifier>(200, "function_name", written.Name());
	serializer.WritePropertyWithDefault<Identifier>(201, "schema", written.Schema());
	serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(203, "filter", filter);
	serializer.WritePropertyWithDefault<std::unique_ptr<OrderModifier>>(204, "order_bys", order_bys);
	serializer.WritePropertyWithDefault<bool>(205, "distinct", distinct);
	serializer.WritePropertyWithDefault<bool>(206, "is_operator", is_operator);
	serializer.WritePropertyWithDefault<bool>(207, "export_state", export_state);
	serializer.WritePropertyWithDefault<Identifier>(208, "catalog", written.Catalog());
	serializer.WritePropertyWithDefault<std::vector<FunctionArgument>>(209, "arguments", arguments);
	serializer.WriteProperty<QualifiedName>(210, "qualified_name", written);
	if (serenedb) {
		serializer.WritePropertyWithDefault<bool>(16584, "from_operator", from_operator);
		serializer.WritePropertyWithDefault<bool>(16585, "builtin", builtin);
	}
}

std::unique_ptr<ParsedExpression> FunctionExpression::Deserialize(Deserializer &deserializer) {
	auto result = std::unique_ptr<FunctionExpression>(new FunctionExpression());
	auto function_name = deserializer.ReadPropertyWithDefault<Identifier>(200, "function_name");
	auto schema = deserializer.ReadPropertyWithDefault<Identifier>(201, "schema");
	deserializer.ReadPropertyWithDefault<std::unique_ptr<ParsedExpression>>(203, "filter", result->filter);
	auto order_bys = deserializer.ReadPropertyWithDefault<std::unique_ptr<ResultModifier>>(204, "order_bys");
	result->order_bys = irs::utils::downCast<OrderModifier>(std::move(order_bys));
	deserializer.ReadPropertyWithDefault<bool>(205, "distinct", result->distinct);
	deserializer.ReadPropertyWithDefault<bool>(206, "is_operator", result->is_operator);
	deserializer.ReadPropertyWithDefault<bool>(207, "export_state", result->export_state);
	auto catalog = deserializer.ReadPropertyWithDefault<Identifier>(208, "catalog");
	result->SetQualifiedName(std::move(catalog), std::move(schema), std::move(function_name));
	deserializer.ReadPropertyWithDefault<std::vector<FunctionArgument>>(209, "arguments", result->arguments);

	auto qualified_name =
	    deserializer.ReadPropertyWithExplicitDefault<QualifiedName>(210, "qualified_name", QualifiedName());
	if (!qualified_name.Path().empty()) {
		result->SetQualifiedName(std::move(qualified_name));
	}
	deserializer.ReadPropertyWithDefault<bool>(16584, "from_operator", result->from_operator);
	deserializer.ReadPropertyWithDefault<bool>(16585, "builtin", result->builtin);
	auto &read_name = result->qualified_name;
	if (read_name.Path().size() == 3 && read_name.Catalog() == Identifier::SystemCatalog() &&
	    read_name.Schema() == Identifier::DefaultSchema()) {
		result->builtin = true;
		read_name = QualifiedName(read_name.Name());
	}

	return std::move(result);
}

} // namespace duckdb
