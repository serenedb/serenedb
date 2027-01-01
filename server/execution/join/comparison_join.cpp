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

#include "server/execution/join/comparison_join.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <ranges>

namespace duckdb {

PhysicalComparisonJoin::PhysicalComparisonJoin(
  PhysicalPlan& physical_plan, LogicalOperator& op, PhysicalOperatorType type,
  std::vector<JoinCondition> conditions_p, JoinType join_type,
  idx_t estimated_cardinality)
  : PhysicalJoin(physical_plan, op, type, join_type, estimated_cardinality) {
  std::vector<JoinCondition> comparison_conditions;
  std::vector<JoinCondition> arbitrary_conditions;

  for (auto& cond : conditions_p) {
    if (cond.IsComparison()) {
      comparison_conditions.push_back(std::move(cond));
    } else {
      arbitrary_conditions.push_back(std::move(cond));
    }
  }
  conditions = std::move(comparison_conditions);
  ReorderConditions(conditions);

  if (!arbitrary_conditions.empty()) {
    predicate =
      JoinCondition::CreateExpression(std::move(arbitrary_conditions));
  }
}

std::unique_ptr<JoinFilterGlobalState>
PhysicalComparisonJoin::GlobalFilterState(ClientContext& context) const {
  if (!filter_pushdown || filter_pushdown->probe_info.empty()) {
    return nullptr;
  }
  return filter_pushdown->GetGlobalState(context, *this);
}

std::unique_ptr<JoinFilterLocalState> PhysicalComparisonJoin::LocalFilterState(
  optional_ptr<JoinFilterGlobalState> global) const {
  return global ? filter_pushdown->GetLocalState(*global) : nullptr;
}

InsertionOrderPreservingMap<std::string>
PhysicalComparisonJoin::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["Join Type"] = magic_enum::enum_name(join_type);
  result["Conditions"] = absl::StrCat(
    absl::StrJoin(
      conditions, "\n",
      [](std::string* out, const JoinCondition& join_condition) {
        D_ASSERT(join_condition.IsComparison());
        absl::StrAppend(
          out, join_condition.GetLHS().GetName().GetIdentifierName(), " ",
          ExpressionTypeToOperator(join_condition.GetComparisonType()), " ",
          join_condition.GetRHS().GetName().GetIdentifierName());
      }),
    predicate && !conditions.empty() ? "\n" : "",
    predicate ? predicate->ToString() : std::string());
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

void PhysicalComparisonJoin::ClearStates() {
  PhysicalJoin::ClearStates();
  if (filter_pushdown) {
    filter_pushdown->ClearFilters(*this);
  }
}

void PhysicalComparisonJoin::ReorderConditions(
  std::vector<JoinCondition>& conditions) {
  // we reorder conditions so the ones with COMPARE_EQUAL occur first
  // check if this is already the case
  bool is_ordered = true;
  bool seen_non_equal = false;
  bool seen_non_comparison = false;

  for (auto& cond : conditions) {
    if (!cond.IsComparison()) {
      seen_non_comparison = true;
    } else if (cond.GetComparisonType() == ExpressionType::COMPARE_EQUAL ||
               cond.GetComparisonType() ==
                 ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
      if (seen_non_equal || seen_non_comparison) {
        is_ordered = false;
        break;
      }
    } else {
      if (seen_non_comparison) {
        is_ordered = false;
        break;
      }
      seen_non_equal = true;
    }
  }

  if (is_ordered) {
    // no need to re-order
    return;
  }

  std::vector<JoinCondition> equal_conditions;
  std::vector<JoinCondition> non_equi_conditions;
  std::vector<JoinCondition> arbitrary_conditions;

  for (auto& cond : conditions) {
    if (!cond.IsComparison()) {
      arbitrary_conditions.push_back(std::move(cond));
    } else if (cond.GetComparisonType() == ExpressionType::COMPARE_EQUAL ||
               cond.GetComparisonType() ==
                 ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
      equal_conditions.push_back(std::move(cond));
    } else {
      non_equi_conditions.push_back(std::move(cond));
    }
  }

  conditions.clear();
  // reconstruct the sorted conditions
  conditions.append_range(std::views::as_rvalue(equal_conditions));
  conditions.append_range(std::views::as_rvalue(non_equi_conditions));
  conditions.append_range(std::views::as_rvalue(arbitrary_conditions));
}

}  // namespace duckdb
