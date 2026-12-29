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

#include "server/planner/operator/comparison_join.hpp"

#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/planner/expression/comparison.hpp"

namespace duckdb {

LogicalComparisonJoin::LogicalComparisonJoin(JoinType join_type,
                                             LogicalOperatorType logical_type)
  : LogicalJoin(join_type, logical_type) {}

InsertionOrderPreservingMap<std::string> LogicalComparisonJoin::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["Join Type"] = magic_enum::enum_name(join_type);

  result["Conditions"] = absl::StrJoin(
    conditions, "\n", [](std::string* out, const JoinCondition& condition) {
      if (condition.IsComparison()) {
        out->append(BoundComparisonExpression::Create(
                      condition.GetComparisonType(), condition.GetLHS().Copy(),
                      condition.GetRHS().Copy())
                      ->ToString());
      } else {
        out->append(condition.GetJoinExpression().ToString());
      }
    });
  SetParamsEstimatedCardinality(result);

  return result;
}

bool LogicalComparisonJoin::HasEquality(idx_t& range_count) const {
  bool result = false;
  for (size_t c = 0; c < conditions.size(); ++c) {
    auto& cond = conditions[c];
    if (cond.IsComparison()) {
      switch (cond.GetComparisonType()) {
        case ExpressionType::COMPARE_EQUAL:
        case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
          result = true;
          break;
        case ExpressionType::COMPARE_LESSTHAN:
        case ExpressionType::COMPARE_GREATERTHAN:
        case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
          ++range_count;
          break;
        case ExpressionType::COMPARE_NOTEQUAL:
        case ExpressionType::COMPARE_DISTINCT_FROM:
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("Unimplemented comparison join"));
      }
    }
  }
  return result;
}

bool LogicalComparisonJoin::HasArbitraryConditions() const {
  for (size_t c = 0; c < conditions.size(); ++c) {
    auto& cond = conditions[c];
    if (!cond.IsComparison()) {
      return true;
    }
  }
  return false;
}

static bool MarkJoinTypesMatch(const LogicalType& left,
                               const LogicalType& right) {
  if (left != right) {
    return false;
  }
  std::vector<std::string_view> collations;
  TypeVisitor::Contains(left, [&](const LogicalType& type) {
    if (type.id() == LogicalTypeId::VARCHAR) {
      collations.push_back(StringType::GetCollation(type));
    }
    return false;
  });
  idx_t index = 0;
  const auto mismatch =
    TypeVisitor::Contains(right, [&](const LogicalType& type) {
      if (type.id() != LogicalTypeId::VARCHAR) {
        return false;
      }
      if (index >= collations.size()) {
        return true;
      }
      const auto& collation = collations[index];
      index++;
      return collation != StringType::GetCollation(type);
    });
  return !mismatch && index == collations.size();
}

bool LogicalComparisonJoin::TryGetMarkJoinGroupTypes(
  std::vector<LogicalType>& group_types) const {
  group_types.clear();
  if (join_type != JoinType::MARK || conditions.size() < 2) {
    return false;
  }
  std::vector<LogicalType> result;
  for (idx_t i = 0; i < conditions.size(); i++) {
    auto& condition = conditions[i];
    // Reconstruct matching bound types only; SQL binding may first insert
    // casts.
    if (!condition.IsComparison() || condition.GetLHS().GetReturnType() !=
                                       condition.GetRHS().GetReturnType()) {
      return false;
    }
    if (i + 1 < conditions.size()) {
      if (condition.GetComparisonType() !=
            ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
          !MarkJoinTypesMatch(condition.GetLHS().GetReturnType(),
                              condition.GetRHS().GetReturnType())) {
        return false;
      }
      result.push_back(condition.GetLHS().GetReturnType());
      continue;
    }
    auto type_id = condition.GetLHS().GetReturnType().id();
    // Native UNION quantifiers are supported, but grouped SQL reconstruction is
    // not yet supported.
    if (type_id == LogicalTypeId::TUPLE || type_id == LogicalTypeId::UNION) {
      return false;
    }
    switch (condition.GetComparisonType()) {
      case ExpressionType::COMPARE_EQUAL:
      case ExpressionType::COMPARE_NOTEQUAL:
        break;
      case ExpressionType::COMPARE_LESSTHAN:
      case ExpressionType::COMPARE_GREATERTHAN:
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        if (condition.GetLHS().GetReturnType().IsNested()) {
          return false;
        }
        break;
      default:
        return false;
    }
  }
  group_types = std::move(result);
  return true;
}

}  // namespace duckdb
