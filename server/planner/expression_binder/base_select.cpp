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

#include "server/planner/expression_binder/base_select.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/binder.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/window.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression_binder/select_bind_state.hpp"
#include "server/planner/query_node/select.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

std::unique_ptr<Expression> BaseSelectBinder::BindAggregateInput(
  const ParsedExpression& input, idx_t depth,
  std::unique_ptr<irs::pg::SqlErrorData>& error) {
  const bool aggregate = inside_aggregate;
  const auto bound_columns = GetBoundColumns().size();
  inside_aggregate = true;
  absl::Cleanup restore = [&] {
    inside_aggregate = aggregate;
    TruncateBoundColumns(bound_columns);
  };
  return ExpressionBinder::BindAggregateInput(input, depth, error);
}

BindResult BaseSelectBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  // check if the expression binds to one of the groups
  auto group_index = TryBindGroup(expr);
  if (group_index.IsValid()) {
    return BindGroup(expr, depth, group_index);
  }
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF:
      if (inside_aggregate) {
        return ExpressionBinder::BindExpression(expr_ptr, depth,
                                                root_expression);
      }
      return BindColumnRef(expr_ptr, depth, root_expression);
    case ExpressionClass::DEFAULT:
      return BIND_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("SELECT clause cannot contain DEFAULT clause"),
                        CURSOR_POS(expr));
    case ExpressionClass::WINDOW:
      return BindWindowExpression(downCast<WindowExpression>(expr), depth);
    default:
      return ExpressionBinder::BindExpression(expr_ptr, depth, root_expression);
  }
}

bool BaseSelectBinder::ClaimsAlias(ColumnRefExpression& colref) {
  return ExpressionBinder::IsPotentialAlias(colref) &&
         node.bind_state.HasAlias(binder, colref);
}

bool BaseSelectBinder::ReadsRows() const {
  return inside_aggregate || node.bind_state.group_map.empty();
}

bool BaseSelectBinder::MatchesGroup(ParsedExpression& expr) {
  if (ReadsRows()) {
    return false;
  }
  // the groups are keyed by the qualified form, so qualify against this scope
  // before matching
  auto qualified = expr.Copy();
  ExpressionBinder::QualifyColumnNames(binder, qualified);
  return TryBindGroup(*qualified).IsValid();
}

ProjectionIndex BaseSelectBinder::TryBindGroup(ParsedExpression& expr) {
  if (inside_aggregate) {
    return ProjectionIndex();
  }
  // first check the group alias map, if expr is a ColumnRefExpression
  if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
    auto& colref = downCast<ColumnRefExpression>(expr);
    if (!colref.IsQualified() && !colref.MacroParameter().IsValid() &&
        !IsLambdaParameter(colref.ColumnNames()[0])) {
      const auto alias =
        node.bind_state.group_alias_map.Find(colref.ColumnNames()[0]);
      if (alias && !binder.KnowsFurtherOut(colref)) {
        // found entry!
        if (auto recorder = binder.GetRecorder();
            recorder && colref.node != 0) {
          recorder->Name(colref.node, 0, Identifier(alias.name));
        }
        return ProjectionIndex(alias.position);
      }
    }
  }
  // no alias reference found
  // check the list of group columns for a match
  const auto group = node.bind_state.group_map.Find(expr);
  if (!group) {
    return ProjectionIndex();
  }
  if (auto recorder = binder.GetRecorder()) {
    recorder->SameAs(expr, group->first.Get());
  }
  return group->second;
}

BindResult BaseSelectBinder::BindColumnRef(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  const auto bound_columns = GetBoundColumns().size();
  auto result = ExpressionBinder::BindExpression(expr_ptr, depth);
  if (result.HasError() || GetBoundColumns().size() == bound_columns ||
      !IsDeterminedByGroups(*result.expression)) {
    return result;
  }
  TruncateBoundColumns(bound_columns);
  auto name = result.expression->GetName();
  auto type = result.expression->GetReturnType();
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    result.expression,
    [](BoundColumnRefExpression& column, std::unique_ptr<Expression>&) {
      column.DepthMutable() = 0;
    });
  auto value = FunctionBinder{binder}.BindFirst(std::move(result.expression));
  value->FunctionMutable().SetNeedsOrder(false);
  const auto place =
    ColumnBinding::PushExpression(node.aggregates, std::move(value));
  return BindResult(std::make_unique<BoundColumnRefExpression>(
    std::move(name), std::move(type),
    ColumnBinding(node.aggregate_index, place), depth));
}

bool BaseSelectBinder::IsDeterminedByGroups(const Expression& value) {
  const auto& [groups, grouping_sets] = node.groups;
  if (groups.empty()) {
    return false;
  }
  TableIndex index;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    value, [&](const BoundColumnRefExpression& column) {
      index = column.Binding().table_index;
    });
  const auto binding = binder.bind_context.GetBinding(index);
  if (!binding || binding->GetBindingType() != BindingType::TABLE ||
      !binding->GetRelation()) {
    return false;
  }
  const auto& table = downCast<TableBinding>(*binding);
  const auto is_grouped = [&](uint32_t key_column) {
    return absl::c_any_of(
      ProjectionIndex::GetIndexes(groups.size()), [&](ProjectionIndex i) {
        if (groups[i]->GetExpressionType() !=
            ExpressionType::BOUND_COLUMN_REF) {
          return false;
        }
        const auto& group =
          downCast<BoundColumnRefExpression>(*groups[i]).Binding();
        if (group.table_index != index) {
          return false;
        }
        const auto& column = table.bound_column_ids[group.column_index];
        return column.HasPrimaryIndex() && !column.HasChildren() &&
               column.GetPrimaryIndex() == key_column &&
               absl::c_all_of(grouping_sets, [&](const GroupingSet& set) {
                 return set.contains(i);
               });
      });
  };
  return absl::c_any_of(sdb::connector::KeysOf(*table.relation),
                        [&](const sdb::connector::RelationKey& key) {
                          if (!key.primary || key.deferrable ||
                              !absl::c_all_of(key.columns, is_grouped)) {
                            return false;
                          }
                          if (auto recorder = binder.GetRecorder()) {
                            recorder->GroupedBy(table.node, key.constraint);
                          }
                          return true;
                        });
}

BindResult BaseSelectBinder::BindGroupingFunction(OperatorExpression& op,
                                                  idx_t depth) {
  if (node.groups.group_expressions.empty()) {
    return BIND_ERROR(
      ERR_CODE(ERRCODE_GROUPING_ERROR),
      ERR_MSG("GROUPING statement cannot be used without groups"),
      CURSOR_POS(op));
  }
  std::vector<ProjectionIndex> group_indexes;
  if (op.GetChildren().empty()) {
    // No arguments provided - use all group columns
    for (idx_t i = 0; i < node.groups.group_expressions.size(); i++) {
      group_indexes.emplace_back(i);
    }
  } else {
    for (auto& child : op.GetChildrenMutable()) {
      ExpressionBinder::QualifyColumnNames(binder, child);
      auto idx = TryBindGroup(*child);
      if (!idx.IsValid()) {
        return BIND_ERROR(
          ERR_CODE(ERRCODE_GROUPING_ERROR),
          ERR_MSG("GROUPING child ",
                  SQLQuotedIdentifier::ToString(child->GetName()),
                  " must be a grouping column"),
          CURSOR_POS(op));
      }
      group_indexes.push_back(idx);
    }
  }
  if (group_indexes.size() >= 64) {
    return BIND_ERROR(
      ERR_CODE(ERRCODE_TOO_MANY_ARGUMENTS),
      ERR_MSG("GROUPING statement cannot have more than 64 groups"),
      CURSOR_POS(op));
  }
  auto name = op.HasAlias()
                ? op.GetAlias()
                : Identifier(absl::StrCat(
                    "GROUPING(",
                    absl::StrJoin(group_indexes, ", ",
                                  [&](std::string* out, ProjectionIndex index) {
                                    const auto& group =
                                      *node.groups.group_expressions[index];
                                    absl::StrAppend(
                                      out, group.GetName().GetIdentifierName());
                                  }),
                    ")"));
  ProjectionIndex col_idx(node.grouping_functions.size());
  node.grouping_functions.push_back(std::move(group_indexes));
  return BindResult(std::make_unique<BoundColumnRefExpression>(
    std::move(name), LogicalType::BIGINT,
    ColumnBinding(node.groupings_index, col_idx), depth));
}

BindResult BaseSelectBinder::BindGroup(ParsedExpression& expr, idx_t depth,
                                       ProjectionIndex group_index) {
  const auto name_of = [&](const Expression& bound) {
    return expr.HasAlias() ? expr.GetAlias() : bound.GetName();
  };
  auto& collated_groups = node.bind_state.collated_groups;
  auto it = collated_groups.find(group_index);
  if (it != collated_groups.end()) {
    // This is an implicitly collated group, so we need to refer to the first()
    // aggregate
    const auto& aggr_index = it->second;
    const auto& uncollated_first =
      downCast<BoundAggregateExpression>(*node.aggregates[aggr_index]);
    const auto return_type = uncollated_first.GetReturnType();
    auto uncollated_first_expression =
      std::make_unique<BoundColumnRefExpression>(
        name_of(*uncollated_first.GetChildren().front()), return_type,
        ColumnBinding(node.aggregate_index, aggr_index), depth);

    if (node.groups.grouping_sets.size() <= 1) {
      // if there are no more than two grouping sets, you can return the
      // uncollated first expression. "first" meaning the aggregate function.
      return BindResult(std::move(uncollated_first_expression));
    }

    // otherwise we insert a case statement to return NULL when the collated
    // group expression is NULL otherwise you can return the "first" of the
    // uncollated expression.
    auto& group = node.groups.group_expressions[group_index];
    auto collated_group_expression = std::make_unique<BoundColumnRefExpression>(
      name_of(*group), group->GetReturnType(),
      ColumnBinding(node.group_index, group_index), depth);

    auto sql_null =
      std::make_unique<BoundConstantExpression>(Value(return_type));
    auto when_expr = std::make_unique<BoundOperatorExpression>(
      ExpressionType::OPERATOR_IS_NULL, std::move(collated_group_expression));
    auto then_expr =
      std::make_unique<BoundConstantExpression>(Value(return_type));
    auto else_expr = std::move(uncollated_first_expression);
    auto case_expr = std::make_unique<BoundCaseExpression>(
      std::move(when_expr), std::move(then_expr), std::move(else_expr));
    return BindResult(std::move(case_expr));
  } else {
    auto& group = node.groups.group_expressions[group_index];
    return BindResult(std::make_unique<BoundColumnRefExpression>(
      name_of(*group), group->GetReturnType(),
      ColumnBinding(node.group_index, group_index), depth));
  }
}

}  // namespace duckdb
