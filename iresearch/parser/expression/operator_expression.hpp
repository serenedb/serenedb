//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/expression/operator_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include <vector>

namespace duckdb {
//! Represents a built-in operator expression
class OperatorExpression : public ParsedExpression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::OPERATOR;

public:
	DUCKDB_API explicit OperatorExpression(ExpressionType type, std::unique_ptr<ParsedExpression> left = nullptr,
	                                       std::unique_ptr<ParsedExpression> right = nullptr);
	DUCKDB_API OperatorExpression(ExpressionType type, std::vector<std::unique_ptr<ParsedExpression>> children);

	//! The placeholder for an omitted slice bound (arr[:n], arr[n:]): an empty list constructor
	DUCKDB_API static std::unique_ptr<ParsedExpression> EmptySliceBound();
	//! Whether the rendered slice bound is the placeholder (parsed: list_value(), bound and folded: [])
	static bool IsEmptySliceBound(std::string_view rendered_bound) {
		return rendered_bound == "list_value()" || rendered_bound == "[]";
	}

public:
	const std::vector<std::unique_ptr<ParsedExpression>> &GetChildren() const {
		return children;
	}
	std::vector<std::unique_ptr<ParsedExpression>> &GetChildrenMutable() {
		return children;
	}
	std::string ToString() const override;

	bool Equals(const ParsedExpression &other) const override;

	std::unique_ptr<ParsedExpression> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParsedExpression> Deserialize(Deserializer &deserializer);

private:
	OperatorExpression();

public:
	template <typename T>
	static std::string ToString(const T &entry) {
		auto &children = entry.GetChildren();
		const auto op = ExpressionTypeToOperator(entry.GetExpressionType());
		if (!op.empty()) {
			// use the operator string to represent the operator
			D_ASSERT(children.size() == 2);
			return absl::StrCat(children[0]->ToString(), " ", op, " ", children[1]->ToString());
		}
		switch (entry.GetExpressionType()) {
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN:
			return absl::StrCat("(", children[0]->ToString(),
			                    entry.GetExpressionType() == ExpressionType::COMPARE_IN ? " IN (" : " NOT IN (",
			                    absl::StrJoin(children.begin() + 1, children.end(), ", ", ToStringFormatter()), "))");
		case ExpressionType::ARROW:
			return absl::StrCat("(", children[0]->ToString(), " -> ", children[1]->ToString(), ")");
		case ExpressionType::OPERATOR_UNPACK:
			return absl::StrCat("UNPACK(", children[0]->ToString(), ")");
		case ExpressionType::OPERATOR_TRY:
			return absl::StrCat("TRY(", children[0]->ToString(), ")");
		case ExpressionType::OPERATOR_NOT:
			return absl::StrCat("(", ExpressionTypeToString(entry.GetExpressionType()), " ",
			                    absl::StrJoin(children, ", ", ToStringFormatter()), ")");
		case ExpressionType::GROUPING_FUNCTION:
		case ExpressionType::OPERATOR_COALESCE:
			return absl::StrCat(ExpressionTypeToString(entry.GetExpressionType()), "(",
			                    absl::StrJoin(children, ", ", ToStringFormatter()), ")");
		case ExpressionType::OPERATOR_IS_NULL:
			return absl::StrCat("(", children[0]->ToString(), " IS NULL)");
		case ExpressionType::OPERATOR_IS_NOT_NULL:
			return absl::StrCat("(", children[0]->ToString(), " IS NOT NULL)");
		case ExpressionType::ARRAY_EXTRACT:
			return absl::StrCat(children[0]->ToString(), "[", children[1]->ToString(), "]");
		case ExpressionType::ARRAY_SLICE: {
			const bool has_step = children.size() == 4;
			const auto begin = children[1]->ToString();
			std::string_view begin_text = begin;
			if (IsEmptySliceBound(begin)) {
				begin_text = "";
			}
			const auto end = children[2]->ToString();
			std::string_view end_text = end;
			if (IsEmptySliceBound(end)) {
				end_text = has_step ? "-" : "";
			}
			return absl::StrCat(children[0]->ToString(), "[", begin_text, ":", end_text, has_step ? ":" : "",
			                    has_step ? children[3]->ToString() : "", "]");
		}
		case ExpressionType::STRUCT_EXTRACT: {
			if (children[1]->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
				return {};
			}
			const auto child_string = children[1]->ToString();
			D_ASSERT(child_string.size() >= 3);
			D_ASSERT(child_string[0] == '\'' && child_string[child_string.size() - 1] == '\'');
			const auto field = std::string_view(child_string).substr(1, child_string.size() - 2);
			return absl::StrCat("(", children[0]->ToString(), ").", SQLIdentifier::ToString(field));
		}
		case ExpressionType::ARRAY_CONSTRUCTOR:
			return absl::StrCat("(ARRAY[", absl::StrJoin(children, ", ", ToStringFormatter()), "])");
		default:
			throw InternalException("Unrecognized operator type");
		}
	}

private:
	std::vector<std::unique_ptr<ParsedExpression>> children;
};

} // namespace duckdb
