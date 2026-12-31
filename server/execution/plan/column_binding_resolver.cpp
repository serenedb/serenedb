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

#include "server/execution/plan/column_binding_resolver.hpp"

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/subquery_value.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/extension_operator.hpp"
#include "server/planner/operator/merge_into.hpp"
#include "server/planner/operator/spatial_join.hpp"

namespace duckdb {

//! Combine the types of both join sides for resolving expressions against the
//! combined bindings. An empty type vector for a non-empty binding set means
//! type verification was skipped for that side (e.g., legacy extension
//! operators), in which case we skip it for the combined set too.
static std::vector<LogicalType> CombineJoinTypes(
  std::span<const ColumnBinding> left_bindings,
  const std::vector<LogicalType>& left_types,
  std::span<const ColumnBinding> right_bindings,
  std::span<const LogicalType> right_types) {
  if ((left_types.empty() && !left_bindings.empty()) ||
      (right_types.empty() && !right_bindings.empty())) {
    return std::vector<LogicalType>();
  }
  auto result = left_types;
  result.append_range(right_types);
  return result;
}

void ColumnBindingResolver::VisitOperator(LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& comp_join = downCast<LogicalComparisonJoin>(op);

      VisitOperator(*comp_join.children[0]);
      auto left_bindings = bindings;
      auto left_types = types;
      for (auto& cond : comp_join.conditions) {
        if (cond.IsComparison()) {
          VisitExpression(&cond.LeftReference());
        }
      }

      VisitOperator(*comp_join.children[1]);
      auto right_bindings = bindings;
      auto right_types = types;
      for (auto& cond : comp_join.conditions) {
        if (cond.IsComparison()) {
          VisitExpression(&cond.RightReference());
        }
      }

      // combine bindings to resolve predicate
      auto combined_bindings = left_bindings;
      combined_bindings.append_range(right_bindings);
      auto combined_types = CombineJoinTypes(left_bindings, left_types,
                                             right_bindings, right_types);

      SetBindings(std::move(combined_bindings), std::move(combined_types));
      for (auto& cond : comp_join.conditions) {
        if (!cond.IsComparison()) {
          VisitExpression(&cond.JoinExpressionReference());
        }
      }

      // update to join output bindings
      SetBindings(op.GetColumnBindings(), op.types);

      return;
    }
    case LogicalOperatorType::LOGICAL_LOOKUP_JOIN: {
      VisitOperator(*op.children[0]);
      VisitOperatorExpressions(op);
      VisitOperator(*op.children[1]);
      SetBindings(op.GetColumnBindings(), op.types);
      return;
    }
    case LogicalOperatorType::LOGICAL_SPATIAL_JOIN: {
      auto& predicate = downCast<BoundFunctionExpression>(
        *downCast<LogicalSpatialJoin>(op).spatial_predicate);
      for (idx_t side = 0; side < op.children.size(); side++) {
        VisitOperator(*op.children[side]);
        VisitExpression(&predicate.GetChildrenMutable()[side]);
      }
      SetBindings(op.GetColumnBindings(), op.types);
      return;
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN: {
      // ANY join, this join is different because we evaluate the expression on
      // the bindings of BOTH join sides at once i.e. we set the bindings first
      // to the full bindings of both children, and then resolve the expressions
      // of this operator
      auto& any_join = downCast<LogicalAnyJoin>(op);
      if (any_join.join_type == JoinType::RIGHT_SEMI ||
          any_join.join_type == JoinType::RIGHT_ANTI) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("RIGHT SEMI/ANTI any join not supported yet"));
      }
      VisitOperator(*op.children[0]);
      auto left_bindings = bindings;
      auto left_types = types;
      VisitOperator(*op.children[1]);
      auto combined_bindings = left_bindings;
      combined_bindings.append_range(bindings);
      auto combined_types =
        CombineJoinTypes(left_bindings, left_types, bindings, types);
      SetBindings(std::move(combined_bindings), std::move(combined_types));
      VisitOperatorExpressions(op);

      // Restore bindings for the caller
      SetBindings(op.GetColumnBindings(), op.types);
      return;
    }
    case LogicalOperatorType::LOGICAL_GET: {
      //! The expressions of an in-out function are its arguments, evaluated
      //! over its input
      if (!op.children.empty()) {
        SetBindings(op.children[0]->GetColumnBindings(), op.children[0]->types);
        VisitOperatorExpressions(op);
        SetBindings(op.GetColumnBindings(), op.types);
        return;
      }
      //! We first need to update the current set of bindings and then visit
      //! operator expressions
      SetBindings(op.GetColumnBindings(), op.types);
      VisitOperatorExpressions(op);
      return;
    }
    case LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR: {
      auto& ext_op = downCast<LogicalExtensionOperator>(op);
      // Just to be very sure, we clear before and after resolving extension
      // operator column bindings This skips checks, but makes sure we don't
      // break any extension operators with type verification
      types.clear();
      external_binding_updates++;
      ext_op.ResolveColumnBindings(*this, bindings);
      external_binding_updates--;
      binding_positions_valid = false;
      types.clear();
      return;
    }
    case LogicalOperatorType::LOGICAL_MERGE_INTO: {
      VisitOperatorChildren(op);
      const auto row_bindings = bindings;
      const auto row_types = types;
      const auto resolve =
        [&](std::vector<std::unique_ptr<Expression>>& values) {
          for (auto& value : values) {
            VisitExpression(&value);
          }
        };
      for (auto& [_, actions] : downCast<LogicalMergeInto>(op).actions) {
        for (auto& action : actions) {
          if (action->condition) {
            VisitExpression(&action->condition);
          }
          if (action->shared.empty()) {
            resolve(action->expressions);
            continue;
          }
          resolve(action->shared);
          std::vector<LogicalType> shared_types;
          shared_types.reserve(action->shared.size());
          for (const auto& value : action->shared) {
            shared_types.push_back(value->GetReturnType());
          }
          SetBindings(LogicalOperator::GenerateColumnBindings(
                        action->shared_index, action->shared.size()),
                      std::move(shared_types));
          resolve(action->expressions);
          SetBindings(row_bindings, row_types);
        }
      }
      SetBindings(op.GetColumnBindings(), op.types);
      return;
    }
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE: {
      VisitOperatorChildren(op);
      SetBindings(op.GetColumnBindings(), {});
      VisitOperatorExpressions(op);
      types = op.types;
      return;
    }
    default:
      break;
  }

  // general case
  // first visit the children of this operator
  VisitOperatorChildren(op);
  // now visit the expressions of this operator to resolve any bound column
  // references
  VisitOperatorExpressions(op);
  // finally update the current set of bindings to the current set of column
  // bindings
  SetBindings(op.GetColumnBindings(), op.types);
}

void ColumnBindingResolver::SetBindings(std::vector<ColumnBinding> new_bindings,
                                        std::vector<LogicalType> new_types) {
  bindings = std::move(new_bindings);
  types = std::move(new_types);
  binding_positions_valid = false;
}

optional_idx ColumnBindingResolver::FindBinding(ColumnBinding binding) {
  static constexpr idx_t LINEAR_SCAN_BINDINGS = 16;
  if (bindings.size() <= LINEAR_SCAN_BINDINGS || external_binding_updates > 0) {
    for (idx_t i = 0; i < bindings.size(); i++) {
      if (bindings[i] == binding) {
        return i;
      }
    }
    return optional_idx();
  }
  if (!binding_positions_valid) {
    binding_positions.clear();
    binding_positions.reserve(bindings.size());
    for (idx_t i = 0; i < bindings.size(); i++) {
      binding_positions.emplace(bindings[i], i);
    }
    binding_positions_valid = true;
  }
  auto entry = binding_positions.find(binding);
  if (entry == binding_positions.end()) {
    return optional_idx();
  }
  return entry->second;
}

std::unique_ptr<Expression> ColumnBindingResolver::VisitReplace(
  BoundFunctionExpression& expr, std::unique_ptr<Expression>*) {
  if (verify_only || !SubqueryValue::IsValue(expr)) {
    return nullptr;
  }
  auto value = SubqueryValue::Unwrap(expr);
  VisitExpression(&value);
  return value;
}

std::unique_ptr<Expression> ColumnBindingResolver::VisitReplace(
  BoundColumnRefExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  D_ASSERT(expr.Depth() == 0);
  // check the current set of column bindings to see which index corresponds to
  // the column reference
  auto position = FindBinding(expr.Binding());
  if (position.IsValid()) {
    auto i = position.GetIndex();
    if (!types.empty()) {
      // LCOV_EXCL_START
      if (bindings.size() != types.size()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to bind column reference ",
                                SQLQuotedIdentifier::ToString(expr.GetAlias()),
                                " [", expr.Binding().table_index.index, ".",
                                expr.Binding().column_index.GetIndex(),
                                "]: inequal num bindings/types (",
                                bindings.size(), " != ", types.size(), ")"));
      }
      if (expr.GetReturnType() != types[i]) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Failed to bind column reference ",
                  SQLQuotedIdentifier::ToString(expr.GetAlias()), " [",
                  expr.Binding().table_index.index, ".",
                  expr.Binding().column_index.GetIndex(), "]: inequal types (",
                  expr.GetReturnType().ToString(), " != ", types[i].ToString(),
                  ")"));
      }
      // LCOV_EXCL_STOP
    }
    if (verify_only) {
      // in verification mode
      return nullptr;
    }
    return std::make_unique<BoundReferenceExpression>(expr.GetAlias(),
                                                      expr.GetReturnType(), i);
  }
  // LCOV_EXCL_START
  // could not bind the column reference, this should never happen and indicates
  // a bug in the code generate an error message
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Failed to bind column reference ",
            SQLQuotedIdentifier::ToString(expr.GetAlias()), " [",
            expr.Binding().table_index.index, ".",
            expr.Binding().column_index.GetIndex(), "] (bindings: ",
            LogicalOperator::ColumnBindingsToString(bindings), ")"));
  // LCOV_EXCL_STOP
}

}  // namespace duckdb
