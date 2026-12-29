////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include <algorithm>
#include <optional>
#include <vector>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/planner/operator/type.hpp"

namespace duckdb {

enum class LogicalPlanVerificationPathRoot {
  LOGICAL_PLAN,
  STANDALONE_EXPRESSION,
};

enum class LogicalPlanVerificationPathComponentType : int32_t {
  OPERATOR_CHILD,
  OPERATOR_EXPRESSION,
  EXPRESSION_CHILD,
};

struct LogicalPlanVerificationPathComponent {
  LogicalPlanVerificationPathComponentType type;
  idx_t ordinal;

  bool operator==(const LogicalPlanVerificationPathComponent& other) const =
    default;
};

struct LogicalPlanVerificationPath {
  LogicalPlanVerificationPathRoot root =
    LogicalPlanVerificationPathRoot::LOGICAL_PLAN;
  std::vector<LogicalPlanVerificationPathComponent> components;

  bool IsValid() const;
  bool operator==(const LogicalPlanVerificationPath& other) const = default;
  bool operator<(const LogicalPlanVerificationPath& other) const;
};

enum class LogicalPlanVerificationConstructType {
  LOGICAL_OPERATOR,
  EXPRESSION,
  FUNCTION,
  SOURCE_FUNCTION,
  LOGICAL_TYPE,
  BINDING_TYPE_MISMATCH,
  EXTENSION,
  EXPORT_FEATURE,
};

struct LogicalPlanVerificationFunctionIdentity {
  std::string name;
  std::vector<LogicalType> arguments;
  LogicalType return_type;

  bool IsValid() const;
  bool operator==(const LogicalPlanVerificationFunctionIdentity& other) const =
    default;
};

struct LogicalPlanVerificationTypeMismatch {
  LogicalType expected_type;
  LogicalType actual_type;

  bool IsValid() const;
  bool operator==(const LogicalPlanVerificationTypeMismatch& other) const =
    default;
};

struct LogicalPlanVerificationConstructIdentity {
  LogicalPlanVerificationConstructType type =
    LogicalPlanVerificationConstructType::LOGICAL_OPERATOR;
  std::optional<LogicalOperatorType> logical_operator;
  std::optional<ExpressionClass> expression;
  std::optional<LogicalPlanVerificationFunctionIdentity> function;
  std::optional<LogicalType> logical_type;
  std::optional<LogicalPlanVerificationTypeMismatch> type_mismatch;
  std::optional<std::string> identifier;

  static LogicalPlanVerificationConstructIdentity LogicalOperator(
    LogicalOperatorType type);
  static LogicalPlanVerificationConstructIdentity Expression(
    ExpressionClass expression_class);
  static LogicalPlanVerificationConstructIdentity Function(
    LogicalPlanVerificationFunctionIdentity identity);
  static LogicalPlanVerificationConstructIdentity SourceFunction(
    LogicalPlanVerificationFunctionIdentity identity);
  static LogicalPlanVerificationConstructIdentity BindingTypeMismatch(
    LogicalType expected_type, LogicalType actual_type);
  static LogicalPlanVerificationConstructIdentity Extension(
    std::string identifier);
  static LogicalPlanVerificationConstructIdentity ExportFeature(
    std::string identifier);

  bool IsValid() const;
  bool operator==(const LogicalPlanVerificationConstructIdentity& other) const =
    default;
  bool operator<(const LogicalPlanVerificationConstructIdentity& other) const;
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
  INTERNAL_INVARIANT,
};

enum class LogicalPlanVerificationPhase : int32_t {
  VERIFY,
  EXPRESSION_EXPORT,
  PLAN_EXPORT,
};

struct LogicalPlanVerificationIssue {
  LogicalPlanVerificationIssueCode code =
    LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT;
  LogicalPlanVerificationPhase phase = LogicalPlanVerificationPhase::VERIFY;
  std::optional<LogicalPlanVerificationPath> path;
  std::optional<LogicalPlanVerificationConstructIdentity> construct;
  std::vector<std::pair<std::string, Value>> facts;
  std::string message;

  bool IsValid() const;
  void Normalize();
  bool operator==(const LogicalPlanVerificationIssue& other) const;
  bool operator<(const LogicalPlanVerificationIssue& other) const;
};

struct LogicalPlanVerificationSuccess {
  bool operator==(const LogicalPlanVerificationSuccess& other) const = default;
};

template<typename T>
class LogicalPlanVerificationResult {
 public:
  static LogicalPlanVerificationResult Success(T value) {
    return LogicalPlanVerificationResult(std::optional<T>(std::move(value)),
                                         {});
  }

  //! Propagate the normalized issues of a failed result carrying a different
  //! value type
  template<typename U>
  static LogicalPlanVerificationResult Failure(
    const LogicalPlanVerificationResult<U>& failed) {
    D_ASSERT(failed.HasError());
    return LogicalPlanVerificationResult(std::optional<T>(),
                                         failed.GetIssues());
  }

  static LogicalPlanVerificationResult Failure(
    std::vector<LogicalPlanVerificationIssue> issues) {
    for (auto& issue : issues) {
      if (!issue.IsValid()) {
        return LogicalPlanVerificationResult(std::optional<T>(),
                                             std::move(issues));
      }
    }
    for (auto& issue : issues) {
      issue.Normalize();
    }
    absl::c_sort(issues);
    issues.erase(std::ranges::unique(issues).begin(), issues.end());
    return LogicalPlanVerificationResult(std::optional<T>(), std::move(issues));
  }

  bool IsSuccess() const { return value.has_value(); }

  bool HasError() const { return !IsSuccess(); }

  T& GetValue() {
    if (!value) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Cannot get the value of a failed logical plan verification result"));
    }
    return *value;
  }

  const T& GetValue() const {
    if (!value) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Cannot get the value of a failed logical plan verification result"));
    }
    return *value;
  }

  const std::vector<LogicalPlanVerificationIssue>& GetIssues() const {
    return issues;
  }

  bool IsValid() const {
    if (IsSuccess()) {
      return issues.empty();
    }
    if (issues.empty()) {
      return false;
    }
    for (auto& issue : issues) {
      if (!issue.IsValid()) {
        return false;
      }
    }
    return true;
  }

 private:
  LogicalPlanVerificationResult(
    std::optional<T> value_p,
    std::vector<LogicalPlanVerificationIssue> issues_p)
    : value(std::move(value_p)), issues(std::move(issues_p)) {}

 private:
  std::optional<T> value;
  std::vector<LogicalPlanVerificationIssue> issues;
};

}  // namespace duckdb
