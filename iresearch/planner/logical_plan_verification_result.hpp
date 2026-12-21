//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/logical_plan_verification_result.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/enums/logical_operator_type.hpp"
#include <optional>
#include "iresearch/common/types/value.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

namespace duckdb {

enum class LogicalPlanVerificationPathRoot { LOGICAL_PLAN, STANDALONE_EXPRESSION };

enum class LogicalPlanVerificationPathComponentType : int32_t { OPERATOR_CHILD, OPERATOR_EXPRESSION, EXPRESSION_CHILD };

struct LogicalPlanVerificationPathComponent {
	LogicalPlanVerificationPathComponentType type;
	idx_t ordinal;

	DUCKDB_API bool operator==(const LogicalPlanVerificationPathComponent &other) const;
};

struct LogicalPlanVerificationPath {
	LogicalPlanVerificationPathRoot root = LogicalPlanVerificationPathRoot::LOGICAL_PLAN;
	std::vector<LogicalPlanVerificationPathComponent> components;

	DUCKDB_API bool IsValid() const;
	DUCKDB_API bool operator==(const LogicalPlanVerificationPath &other) const;
	DUCKDB_API bool operator<(const LogicalPlanVerificationPath &other) const;
};

enum class LogicalPlanVerificationConstructType {
	LOGICAL_OPERATOR,
	EXPRESSION,
	FUNCTION,
	SOURCE_FUNCTION,
	LOGICAL_TYPE,
	BINDING_TYPE_MISMATCH,
	EXTENSION,
	EXPORT_FEATURE
};

struct LogicalPlanVerificationFunctionIdentity {
	std::string catalog;
	std::string schema;
	std::string name;
	std::vector<LogicalType> arguments;
	LogicalType return_type;

	DUCKDB_API bool IsValid() const;
	DUCKDB_API bool operator==(const LogicalPlanVerificationFunctionIdentity &other) const;
};

struct LogicalPlanVerificationTypeMismatch {
	LogicalType expected_type;
	LogicalType actual_type;

	DUCKDB_API bool IsValid() const;
	DUCKDB_API bool operator==(const LogicalPlanVerificationTypeMismatch &other) const;
};

struct LogicalPlanVerificationConstructIdentity {
	LogicalPlanVerificationConstructType type = LogicalPlanVerificationConstructType::LOGICAL_OPERATOR;
	std::optional<LogicalOperatorType> logical_operator;
	std::optional<ExpressionClass> expression;
	std::optional<LogicalPlanVerificationFunctionIdentity> function;
	std::optional<LogicalType> logical_type;
	std::optional<LogicalPlanVerificationTypeMismatch> type_mismatch;
	std::optional<std::string> identifier;

	DUCKDB_API static LogicalPlanVerificationConstructIdentity LogicalOperator(LogicalOperatorType type);
	DUCKDB_API static LogicalPlanVerificationConstructIdentity Expression(ExpressionClass expression_class);
	DUCKDB_API static LogicalPlanVerificationConstructIdentity
	Function(LogicalPlanVerificationFunctionIdentity identity);
	DUCKDB_API static LogicalPlanVerificationConstructIdentity
	SourceFunction(LogicalPlanVerificationFunctionIdentity identity);
	DUCKDB_API static LogicalPlanVerificationConstructIdentity BindingTypeMismatch(LogicalType expected_type,
	                                                                               LogicalType actual_type);
	DUCKDB_API static LogicalPlanVerificationConstructIdentity Extension(std::string identifier);
	DUCKDB_API static LogicalPlanVerificationConstructIdentity ExportFeature(std::string identifier);

	DUCKDB_API bool IsValid() const;
	DUCKDB_API bool operator==(const LogicalPlanVerificationConstructIdentity &other) const;
	DUCKDB_API bool operator<(const LogicalPlanVerificationConstructIdentity &other) const;
};

enum class LogicalPlanVerificationIssueCode : int32_t {
	INVALID_BINDING,
	TYPE_MISMATCH,
	UNSUPPORTED_OPERATOR,
	UNSUPPORTED_EXPRESSION,
	UNSUPPORTED_FUNCTION,
	UNSUPPORTED_SOURCE,
	UNSUPPORTED_EXTENSION,
	MALFORMED_EXTENSION_RESULT,
	UNSUPPORTED_EXPORT_FEATURE,
	INTERNAL_INVARIANT
};

enum class LogicalPlanVerificationPhase : int32_t { VERIFY, EXPRESSION_EXPORT, PLAN_EXPORT };

struct LogicalPlanVerificationIssue {
	LogicalPlanVerificationIssueCode code = LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT;
	LogicalPlanVerificationPhase phase = LogicalPlanVerificationPhase::VERIFY;
	std::optional<LogicalPlanVerificationPath> path;
	std::optional<LogicalPlanVerificationConstructIdentity> construct;
	std::vector<std::pair<std::string, Value>> facts;
	std::string message;

	DUCKDB_API bool IsValid() const;
	DUCKDB_API void Normalize();
	DUCKDB_API bool operator==(const LogicalPlanVerificationIssue &other) const;
	DUCKDB_API bool operator<(const LogicalPlanVerificationIssue &other) const;
};

struct LogicalPlanVerificationSuccess {
	bool operator==(const LogicalPlanVerificationSuccess &other) const {
		return true;
	}
};

template <class T>
class LogicalPlanVerificationResult {
public:
	static LogicalPlanVerificationResult Success(T value) {
		return LogicalPlanVerificationResult(std::optional<T>(std::move(value)), {});
	}

	//! Propagate the normalized issues of a failed result carrying a different value type
	template <class U>
	static LogicalPlanVerificationResult Failure(const LogicalPlanVerificationResult<U> &failed) {
		D_ASSERT(failed.HasError());
		return LogicalPlanVerificationResult(std::optional<T>(), failed.GetIssues());
	}

	static LogicalPlanVerificationResult Failure(std::vector<LogicalPlanVerificationIssue> issues) {
		for (auto &issue : issues) {
			if (!issue.IsValid()) {
				return LogicalPlanVerificationResult(std::optional<T>(), std::move(issues));
			}
		}
		for (auto &issue : issues) {
			issue.Normalize();
		}
		absl::c_sort(issues);
		issues.erase(std::ranges::unique(issues).begin(), issues.end());
		return LogicalPlanVerificationResult(std::optional<T>(), std::move(issues));
	}

	bool IsSuccess() const {
		return value.has_value();
	}

	bool HasError() const {
		return !IsSuccess();
	}

	T &GetValue() {
		if (!value) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Cannot get the value of a failed logical plan verification result"));
		}
		return *value;
	}

	const T &GetValue() const {
		if (!value) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Cannot get the value of a failed logical plan verification result"));
		}
		return *value;
	}

	const std::vector<LogicalPlanVerificationIssue> &GetIssues() const {
		return issues;
	}

	bool IsValid() const {
		if (IsSuccess()) {
			return issues.empty();
		}
		if (issues.empty()) {
			return false;
		}
		for (auto &issue : issues) {
			if (!issue.IsValid()) {
				return false;
			}
		}
		return true;
	}

private:
	LogicalPlanVerificationResult(std::optional<T> value_p, std::vector<LogicalPlanVerificationIssue> issues_p)
	    : value(std::move(value_p)), issues(std::move(issues_p)) {
	}

private:
	std::optional<T> value;
	std::vector<LogicalPlanVerificationIssue> issues;
};

} // namespace duckdb
