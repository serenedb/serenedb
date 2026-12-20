//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/sql_export_helpers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/collate_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/planner/logical_plan_verification_result.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {
struct SQLExportHelpers {
	template <class ARGUMENT>
	static std::unique_ptr<FunctionExpression> SystemFunction(Identifier name, std::vector<ARGUMENT> arguments) {
		return FunctionExpression::Builtin(name, std::move(arguments));
	}

	template <class ARGUMENT>
	static std::unique_ptr<FunctionExpression> Function(const QualifiedName &name, std::vector<ARGUMENT> arguments) {
		if (name.Path().size() == 1) {
			return FunctionExpression::Builtin(name.Name(), std::move(arguments));
		}
		return std::make_unique<FunctionExpression>(name, std::move(arguments));
	}

	static std::unique_ptr<ParsedExpression> Conjoin(std::unique_ptr<ParsedExpression> left, std::unique_ptr<ParsedExpression> right) {
		if (!left) {
			return right;
		}
		if (!right) {
			return left;
		}
		if (left->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			left->Cast<ConjunctionExpression>().AddExpression(std::move(right));
			return left;
		}
		if (right->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			auto &children = right->Cast<ConjunctionExpression>().GetChildrenMutable();
			children.insert(children.begin(), std::move(left));
			return right;
		}
		return std::make_unique<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(left), std::move(right));
	}

	static std::unique_ptr<ParsedExpression> Conjoin(std::vector<std::unique_ptr<ParsedExpression>> predicates) {
		if (predicates.empty()) {
			return nullptr;
		}
		if (predicates.size() == 1) {
			return std::move(predicates[0]);
		}
		return std::make_unique<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(predicates));
	}

	static LogicalPlanVerificationPath ChildPath(
	    const LogicalPlanVerificationPath &path, idx_t ordinal,
	    LogicalPlanVerificationPathComponentType type = LogicalPlanVerificationPathComponentType::EXPRESSION_CHILD) {
		auto result = path;
		result.components.push_back({type, ordinal});
		return result;
	}

	static LogicalPlanVerificationIssue MakeIssue(LogicalPlanVerificationIssueCode code,
	                                              LogicalPlanVerificationPhase phase,
	                                              std::optional<LogicalPlanVerificationPath> path,
	                                              std::optional<LogicalPlanVerificationConstructIdentity> construct,
	                                              std::string message) {
		LogicalPlanVerificationIssue issue;
		issue.code = code;
		issue.phase = phase;
		issue.path = std::move(path);
		issue.construct = std::move(construct);
		issue.message = std::move(message);
		return issue;
	}

	static std::unique_ptr<ParsedExpression> OrderExpression(const LogicalType &type,
	                                                    std::unique_ptr<ParsedExpression> expression) {
		if (type.id() == LogicalTypeId::VARCHAR) {
			if (type.HasAlias()) {
				expression = std::make_unique<CastExpression>(LogicalType::VARCHAR, std::move(expression));
			}
			return std::make_unique<CollateExpression>("C", std::move(expression));
		}
		return expression;
	}

	static bool IsValidIdentifier(const Identifier &identifier) {
		auto &name = identifier.GetIdentifierName();
		return !name.empty() && name.find('\0') == std::string::npos && Value::StringIsValid(name);
	}

	static bool IsSQLExportType(LogicalTypeId id) {
		return TypeExpression::IsSQLType(id);
	}

	static bool IsSQLRepresentableType(const LogicalType &type) {
		return TypeExpression::CanRepresent(type);
	}

	static bool IsSQLValueType(const LogicalType &type) {
		return type.IsComplete() &&
		       !TypeVisitor::Contains(type, [](const LogicalType &child) { return !IsSQLExportType(child.id()); });
	}

	static std::string TypeCollationSignature(const LogicalType &type) {
		std::string result;
		TypeVisitor::Contains(type, [&](const LogicalType &child) {
			if (child.id() == LogicalTypeId::VARCHAR) {
				const auto collation = StringType::GetCollation(child);
				absl::StrAppend(&result, collation.size(), ":", collation, ";");
			}
			return false;
		});
		return result;
	}
};
} // namespace duckdb
