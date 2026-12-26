////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/optimizer/unnest_rewriter.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iterator>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_unnest_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_delim_get.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_unnest.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool IsSupportedUnnestTop(LogicalOperatorType type) {
  return type == LogicalOperatorType::LOGICAL_PROJECTION ||
         type == LogicalOperatorType::LOGICAL_WINDOW ||
         type == LogicalOperatorType::LOGICAL_FILTER ||
         type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
         type == LogicalOperatorType::LOGICAL_UNNEST;
}

static optional_idx FindBindingIndex(const std::vector<ColumnBinding>& bindings,
                                     const ColumnBinding& binding) {
  auto entry = absl::c_find(bindings, binding);
  if (entry == bindings.end()) {
    return optional_idx();
  }
  return NumericCast<idx_t>(entry - bindings.begin());
}

static idx_t CountUniqueBindings(const std::vector<ColumnBinding>& bindings) {
  std::vector<ColumnBinding> unique_bindings;
  for (auto& binding : bindings) {
    if (!FindBindingIndex(unique_bindings, binding).IsValid()) {
      unique_bindings.push_back(binding);
    }
  }
  return unique_bindings.size();
}

static idx_t CountCTERefs(LogicalOperator& op, TableIndex cte_index) {
  idx_t result = 0;
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF &&
      downCast<LogicalCTERef>(op).cte_index == cte_index) {
    result++;
  }
  for (auto& child : op.children) {
    result += CountCTERefs(*child, cte_index);
  }
  return result;
}

static bool IsCTERef(LogicalOperator& op, TableIndex cte_index) {
  return op.type == LogicalOperatorType::LOGICAL_CTE_REF &&
         downCast<LogicalCTERef>(op).cte_index == cte_index;
}

static optional_idx FindCTERefSide(LogicalComparisonJoin& join,
                                   TableIndex cte_index) {
  if (IsCTERef(*join.children[0], cte_index)) {
    return optional_idx(0);
  }
  if (IsCTERef(*join.children[1], cte_index)) {
    return optional_idx(1);
  }
  return optional_idx();
}

void UnnestRewriterPlanUpdater::VisitOperator(LogicalOperator& op) {
  VisitOperatorChildren(op);
  VisitOperatorExpressions(op);
}

void UnnestRewriterPlanUpdater::VisitExpression(
  std::unique_ptr<Expression>* expression) {
  auto& expr = *expression;

  if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& bound_column_ref = downCast<BoundColumnRefExpression>(*expr);
    for (idx_t i = 0; i < replace_bindings.size(); i++) {
      if (bound_column_ref.Binding() == replace_bindings[i].old_binding) {
        bound_column_ref.BindingMutable() = replace_bindings[i].new_binding;
        break;
      }
    }
  }

  VisitExpressionChildren(**expression);
}

std::unique_ptr<LogicalOperator> UnnestRewriter::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  UnnestRewriterPlanUpdater updater;
  std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>
    candidates;
  FindCandidates(op, op, candidates);

  // rewrite the plan and update the bindings
  for (auto& candidate : candidates) {
    // rearrange the logical operators
    if (RewriteCandidate(candidate)) {
      updater.overwritten_tbl_idx = overwritten_tbl_idx;
      // update the bindings of the BOUND_UNNEST expression
      UpdateBoundUnnestBindings(updater, candidate);
      // update the sequence of LOGICAL_PROJECTION(s)
      UpdateRHSBindings(op, candidate, updater);
      // reset
      delim_columns.clear();
      lhs_bindings.clear();
    }
  }

  RewriteCTECandidates(op, op, updater);
  return op;
}

static bool UnnestBelowProjection(ClientContext& context, LogicalOperator& root,
                                  std::unique_ptr<LogicalOperator>& call) {
  const auto index = call->GetTableIndex()[0];
  const auto lists = downCast<LogicalGet>(*call).input_table_types.size();
  auto& proj = downCast<LogicalProjection>(*call->children[0]);
  D_ASSERT(lists <= proj.expressions.size());
  for (idx_t i = 0; i < lists; i++) {
    if (proj.expressions[i]->GetExpressionClass() !=
        ExpressionClass::BOUND_COLUMN_REF) {
      return false;
    }
  }

  const auto get = std::move(call);
  call = std::move(get->children[0]);
  auto unnest = std::make_unique<LogicalUnnest>(index);
  unnest->children.push_back(std::move(proj.children[0]));
  proj.children[0] = std::move(unnest);
  auto& unnested = proj.children[0]->expressions;

  auto input = std::move(proj.expressions);
  auto& shown = proj.expressions;
  shown.clear();
  for (idx_t i = 0; i < lists; i++) {
    const auto alias = input[i]->GetAlias();
    const auto& list = input[i]->GetReturnType();
    const auto type = list.id() == LogicalTypeId::LIST
                        ? ListType::GetChildType(list)
                        : ArrayType::GetChildType(list);
    auto value = std::make_unique<BoundUnnestExpression>(type);
    value->ChildMutable() =
      BoundCastExpression::AddArrayCastToList(context, std::move(input[i]));
    const ColumnBinding binding(
      index, ColumnBinding::PushExpression(unnested, std::move(value)));
    const BoundColumnRefExpression row(alias, type, binding);
    if (!IsRowType(type)) {
      shown.push_back(row.Copy());
      continue;
    }
    for (idx_t field = 0; field < StructType::GetChildCount(type); field++) {
      shown.push_back(ExtractField(row.Copy(), field));
    }
  }

  ColumnBindingReplacer replacer;
  const auto columns = shown.size();
  for (idx_t i = input.size(); columns != lists && i > lists; i--) {
    replacer.replacement_bindings.emplace_back(
      ColumnBinding(proj.table_index, ProjectionIndex(i - 1)),
      ColumnBinding(proj.table_index,
                    ProjectionIndex(i - 1 - lists + columns)));
  }
  for (idx_t i = 0; i < columns; i++) {
    replacer.replacement_bindings.emplace_back(
      ColumnBinding(index, ProjectionIndex(i)),
      ColumnBinding(proj.table_index, ProjectionIndex(i)),
      shown[i]->GetReturnType());
  }
  std::move(input.begin() + static_cast<ptrdiff_t>(lists), input.end(),
            std::back_inserter(shown));
  proj.ResolveOperatorTypes();
  replacer.stop_operator = proj;
  replacer.VisitOperator(root);
  return true;
}

void UnnestRewriter::FindCandidates(
  std::unique_ptr<LogicalOperator>& root, std::unique_ptr<LogicalOperator>& op,
  std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>&
    candidates) {
  // search children before adding, so that we add candidates bottom-up
  for (auto& child : op->children) {
    FindCandidates(root, child, candidates);
  }

  // search for operator that has a LOGICAL_DELIM_JOIN as its child
  if (op->children.size() != 1) {
    return;
  }
  if (op->children[0]->type != LogicalOperatorType::LOGICAL_DELIM_JOIN) {
    return;
  }

  // found a delim join
  auto& delim_join = downCast<LogicalComparisonJoin>(*op->children[0]);
  // only support INNER delim joins
  if (delim_join.join_type != JoinType::INNER) {
    return;
  }
  // INNER delim join must have exactly one condition
  if (delim_join.conditions.size() != 1) {
    return;
  }

  // LHS child is a window
  idx_t delim_idx = delim_join.delim_flipped ? 1 : 0;
  idx_t other_idx = 1 - delim_idx;
  if (delim_join.children[delim_idx]->type !=
      LogicalOperatorType::LOGICAL_WINDOW) {
    return;
  }

  // RHS child must be projection(s) followed by an UNNEST
  auto curr_op = &delim_join.children[other_idx];
  while (curr_op->get()->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    if (curr_op->get()->children.size() != 1) {
      break;
    }
    curr_op = &curr_op->get()->children[0];
  }

  // pattern1: delim_get -> unnest-> projection
  if (curr_op->get()->type == LogicalOperatorType::LOGICAL_UNNEST &&
      curr_op->get()->children[0]->type ==
        LogicalOperatorType::LOGICAL_DELIM_GET) {
    candidates.push_back(op);
    return;
  }

  curr_op = &delim_join.children[other_idx];
  if (curr_op->get()->type == LogicalOperatorType::LOGICAL_GET) {
    auto& get = downCast<LogicalGet>(*curr_op->get());
    if (!ExpressionBinder::IsUnnestFunction(get.function.GetName())) {
      return;
    }
    // pattern2: delim_get -> projection -> table_in_out(unnest)
    auto& unnest_get_ref = downCast<LogicalGet>(*curr_op->get());
    if (unnest_get_ref.ordinality_idx.IsValid()) {
      // we also unnest delim_index so cannot rewrite it
      return;
    }
    curr_op = &curr_op->get()->children[0];

    // find pattern2 and convert to pattern1
    if (curr_op->get()->type == LogicalOperatorType::LOGICAL_PROJECTION &&
        curr_op->get()->children[0]->type ==
          LogicalOperatorType::LOGICAL_DELIM_GET) {
      if (UnnestBelowProjection(context, *root,
                                delim_join.children[other_idx])) {
        candidates.push_back(op);
      }
    }
  }
}

static bool ConvertCTETableInOutUnnest(ClientContext& context,
                                       std::unique_ptr<LogicalOperator>& root,
                                       std::unique_ptr<LogicalOperator>& op,
                                       TableIndex input_cte_index,
                                       bool require_input_cte_ref = true) {
  if (op->type != LogicalOperatorType::LOGICAL_GET) {
    return false;
  }
  auto& get = downCast<LogicalGet>(*op);
  if (!ExpressionBinder::IsUnnestFunction(get.function.GetName()) ||
      get.ordinality_idx.IsValid()) {
    return false;
  }
  if (op->children.size() != 1 ||
      op->children[0]->type != LogicalOperatorType::LOGICAL_PROJECTION) {
    return false;
  }
  auto& proj = downCast<LogicalProjection>(*op->children[0]);
  if (proj.children.size() != 1) {
    return false;
  }
  if (require_input_cte_ref && !IsCTERef(*proj.children[0], input_cte_index)) {
    return false;
  }
  return UnnestBelowProjection(context, *root, op);
}

static bool GetInlineDedupColumns(LogicalMaterializedCTE& domain_cte,
                                  LogicalOperator& dedup_op,
                                  std::vector<ColumnBinding>& dedup_columns) {
  // An earlier CTE inlining pass can remove the explicit dedup CTE. Trace the
  // bindings emitted below UNNEST back through projections and the aggregate
  // groups to recover the original delimiter columns from the domain producer.
  domain_cte.children[0]->ResolveOperatorTypes();
  auto source_bindings = domain_cte.children[0]->GetColumnBindings();
  std::vector<ColumnBinding> traced_bindings = dedup_op.GetColumnBindings();

  std::reference_wrapper<LogicalOperator> current_op(dedup_op);
  while (current_op.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& projection = downCast<LogicalProjection>(current_op.get());
    if (projection.children.size() != 1) {
      return false;
    }
    auto current_bindings = projection.GetColumnBindings();
    for (auto& binding : traced_bindings) {
      auto binding_idx = FindBindingIndex(current_bindings, binding);
      if (!binding_idx.IsValid()) {
        continue;
      }
      if (binding_idx.GetIndex() >= projection.expressions.size()) {
        return false;
      }
      auto& expr =
        projection.GetExpression(ProjectionIndex(binding_idx.GetIndex()));
      if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
        return false;
      }
      auto& colref = downCast<BoundColumnRefExpression>(expr);
      if (colref.Depth() != 0) {
        return false;
      }
      binding = colref.Binding();
    }
    current_op = *projection.children[0];
  }

  if (current_op.get().type !=
      LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return false;
  }
  auto& aggregate = downCast<LogicalAggregate>(current_op.get());
  if (aggregate.children.size() != 1 ||
      !IsCTERef(*aggregate.children[0], domain_cte.table_index)) {
    return false;
  }
  auto aggregate_bindings = aggregate.GetColumnBindings();
  auto aggregate_child_bindings = aggregate.children[0]->GetColumnBindings();
  for (auto& binding : traced_bindings) {
    auto aggregate_idx = FindBindingIndex(aggregate_bindings, binding);
    optional_idx source_idx;
    if (!aggregate_idx.IsValid()) {
      source_idx = FindBindingIndex(aggregate_child_bindings, binding);
    } else {
      if (aggregate_idx.GetIndex() >= aggregate.groups.size()) {
        return false;
      }
      auto& group = aggregate.groups[aggregate_idx.GetIndex()];
      if (group->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
        return false;
      }
      auto& colref = downCast<BoundColumnRefExpression>(*group);
      if (colref.Depth() != 0) {
        return false;
      }
      source_idx = FindBindingIndex(aggregate_child_bindings, colref.Binding());
    }
    if (!source_idx.IsValid() ||
        source_idx.GetIndex() >= source_bindings.size()) {
      return false;
    }
    dedup_columns.push_back(source_bindings[source_idx.GetIndex()]);
  }
  return !dedup_columns.empty();
}

bool UnnestRewriter::RewriteCTECandidates(
  std::unique_ptr<LogicalOperator>& root, std::unique_ptr<LogicalOperator>& op,
  UnnestRewriterPlanUpdater& updater) {
  bool changed = false;
  for (auto& child : op->children) {
    changed = RewriteCTECandidates(root, child, updater) || changed;
  }
  return RewriteCTECandidate(root, op, updater) || changed;
}

bool UnnestRewriter::RewriteInlineCTEDedupCandidate(
  std::unique_ptr<LogicalOperator>& root,
  std::unique_ptr<LogicalOperator>& candidate,
  UnnestRewriterPlanUpdater& updater) {
  auto& domain_cte = downCast<LogicalMaterializedCTE>(*candidate);
  if (CountCTERefs(*candidate, domain_cte.table_index) != 2) {
    return false;
  }

  idx_t topmost_depth = 0;
  auto topmost_ptr = &domain_cte.children[1];
  while (topmost_ptr->get()->type == LogicalOperatorType::LOGICAL_PROJECTION &&
         topmost_ptr->get()->children.size() == 1 &&
         topmost_ptr->get()->children[0]->type !=
           LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    topmost_ptr = &topmost_ptr->get()->children[0];
    topmost_depth++;
  }
  auto& topmost_op = *topmost_ptr->get();
  if (!IsSupportedUnnestTop(topmost_op.type) ||
      topmost_op.children.size() != 1 ||
      topmost_op.children[0]->type !=
        LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return false;
  }

  auto& join = downCast<LogicalComparisonJoin>(*topmost_op.children[0]);
  if (join.join_type != JoinType::INNER || join.conditions.size() != 1 ||
      join.children.size() != 2) {
    return false;
  }

  auto domain_side = FindCTERefSide(join, domain_cte.table_index);
  if (!domain_side.IsValid()) {
    return false;
  }
  idx_t other_side = 1 - domain_side.GetIndex();
  auto domain_ref_bindings =
    join.children[domain_side.GetIndex()]->GetColumnBindings();
  if (join.children[other_side]->type == LogicalOperatorType::LOGICAL_GET &&
      !ConvertCTETableInOutUnnest(context, root, join.children[other_side],
                                  domain_cte.table_index, false)) {
    return false;
  }

  std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>
    path_to_unnest;
  std::reference_wrapper<std::unique_ptr<LogicalOperator>> current_op =
    join.children[other_side];
  while (current_op.get()->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    if (current_op.get()->children.size() != 1) {
      return false;
    }
    path_to_unnest.push_back(current_op);
    current_op = current_op.get()->children[0];
  }
  if (current_op.get()->type != LogicalOperatorType::LOGICAL_UNNEST) {
    return false;
  }
  auto& unnest = downCast<LogicalUnnest>(*current_op.get());
  if (unnest.children.size() != 1) {
    return false;
  }

  std::vector<ColumnBinding> candidate_delim_columns;
  if (!GetInlineDedupColumns(domain_cte, *unnest.children[0],
                             candidate_delim_columns)) {
    return false;
  }
  auto dedup_bindings = unnest.children[0]->GetColumnBindings();
  if (dedup_bindings.size() != candidate_delim_columns.size()) {
    return false;
  }

  delim_columns = std::move(candidate_delim_columns);
  GetLHSExpressions(*domain_cte.children[0]);
  if (domain_ref_bindings.size() != lhs_bindings.size()) {
    delim_columns.clear();
    lhs_bindings.clear();
    return false;
  }

  // After replacing the CTE refs by the shared domain producer, expressions in
  // the continuation must read directly from the producer bindings. Projection
  // pullup can leave projections above a pushed filter/join; those still
  // reference the domain CTE scan and must be rewritten with the join subtree.
  // The dedup bindings are retargeted to their original delimiter columns.
  ColumnBindingReplacer domain_ref_replacer;
  for (idx_t binding_idx = 0; binding_idx < lhs_bindings.size();
       binding_idx++) {
    domain_ref_replacer.replacement_bindings.emplace_back(
      domain_ref_bindings[binding_idx], lhs_bindings[binding_idx].binding,
      lhs_bindings[binding_idx].type);
  }
  for (idx_t binding_idx = 0; binding_idx < dedup_bindings.size();
       binding_idx++) {
    domain_ref_replacer.replacement_bindings.emplace_back(
      dedup_bindings[binding_idx], delim_columns[binding_idx]);
  }
  domain_ref_replacer.VisitOperator(*domain_cte.children[1]);
  overwritten_tbl_idx = dedup_bindings[0].table_index;
  // Inline CTE dedup inputs can contain repeated source columns, e.g.
  // table-in-out UNNEST can project an input column and carry it again as a
  // delimiter column. The RHS projection path only has the unique delimiter
  // columns at its tail.
  distinct_unnest_count = CountUniqueBindings(delim_columns);

  unnest.children[0] = std::move(domain_cte.children[0]);
  if (path_to_unnest.empty()) {
    updater.replace_bindings.clear();
    for (idx_t binding_idx = 0; binding_idx < dedup_bindings.size();
         binding_idx++) {
      updater.replace_bindings.emplace_back(dedup_bindings[binding_idx],
                                            delim_columns[binding_idx]);
    }
    for (auto& unnest_expr : unnest.expressions) {
      updater.VisitExpression(&unnest_expr);
    }
    updater.replace_bindings.clear();
    topmost_op.children[0] = std::move(current_op.get());
    candidate = std::move(domain_cte.children[1]);
    delim_columns.clear();
    lhs_bindings.clear();
    return true;
  }
  topmost_op.children[0] = std::move(path_to_unnest.front().get());

  candidate = std::move(domain_cte.children[1]);
  std::reference_wrapper<std::unique_ptr<LogicalOperator>>
    rewritten_topmost_ptr = candidate;
  for (idx_t depth = 0; depth < topmost_depth; depth++) {
    rewritten_topmost_ptr = rewritten_topmost_ptr.get()->children[0];
  }

  updater.overwritten_tbl_idx = overwritten_tbl_idx;
  UpdateBoundUnnestBindings(updater, rewritten_topmost_ptr.get());
  UpdateRHSBindings(root, rewritten_topmost_ptr.get(), updater);

  delim_columns.clear();
  lhs_bindings.clear();
  return true;
}

bool UnnestRewriter::RewriteCTECandidate(
  std::unique_ptr<LogicalOperator>& root,
  std::unique_ptr<LogicalOperator>& candidate,
  UnnestRewriterPlanUpdater& updater) {
  if (candidate->type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    return false;
  }
  auto& domain_cte = downCast<LogicalMaterializedCTE>(*candidate);
  if (domain_cte.materialize != CTEMaterialize::CTE_MATERIALIZE_DEFAULT ||
      domain_cte.children.size() != 2) {
    return false;
  }
  if (RewriteInlineCTEDedupCandidate(root, candidate, updater)) {
    return true;
  }
  if (domain_cte.children[1]->type != LogicalOperatorType::LOGICAL_PROJECTION ||
      domain_cte.children[1]->children.size() != 1 ||
      domain_cte.children[1]->children[0]->type !=
        LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    return false;
  }

  auto& outer_projection = downCast<LogicalProjection>(*domain_cte.children[1]);
  auto& dedup_cte =
    downCast<LogicalMaterializedCTE>(*outer_projection.children[0]);
  if (dedup_cte.materialize != CTEMaterialize::CTE_MATERIALIZE_DEFAULT ||
      dedup_cte.children.size() != 2) {
    return false;
  }
  if (dedup_cte.children[0]->type !=
      LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return false;
  }
  auto& dedup = downCast<LogicalAggregate>(*dedup_cte.children[0]);
  if (dedup.children.size() != 1 ||
      !IsCTERef(*dedup.children[0], domain_cte.table_index)) {
    return false;
  }

  domain_cte.children[0]->ResolveOperatorTypes();
  auto source_bindings = domain_cte.children[0]->GetColumnBindings();
  auto dedup_child_bindings = dedup.children[0]->GetColumnBindings();
  std::vector<ColumnBinding> candidate_delim_columns;
  for (auto& group : dedup.groups) {
    if (group->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
      return false;
    }
    auto& colref = downCast<BoundColumnRefExpression>(*group);
    if (colref.Depth() != 0) {
      return false;
    }
    auto source_idx = FindBindingIndex(dedup_child_bindings, colref.Binding());
    if (!source_idx.IsValid() ||
        source_idx.GetIndex() >= source_bindings.size()) {
      return false;
    }
    candidate_delim_columns.push_back(source_bindings[source_idx.GetIndex()]);
  }
  if (candidate_delim_columns.empty() ||
      candidate_delim_columns.size() != dedup_cte.column_count) {
    return false;
  }

  if (CountCTERefs(*candidate, domain_cte.table_index) != 2 ||
      CountCTERefs(*candidate, dedup_cte.table_index) != 1) {
    return false;
  }

  auto& topmost_op = *dedup_cte.children[1];
  if (!IsSupportedUnnestTop(topmost_op.type) ||
      topmost_op.children.size() != 1 ||
      topmost_op.children[0]->type !=
        LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return false;
  }
  auto& join = downCast<LogicalComparisonJoin>(*topmost_op.children[0]);
  if (join.join_type != JoinType::INNER || join.conditions.size() != 1 ||
      join.children.size() != 2) {
    return false;
  }

  auto domain_side = FindCTERefSide(join, domain_cte.table_index);
  if (!domain_side.IsValid()) {
    return false;
  }
  idx_t other_side = 1 - domain_side.GetIndex();

  if (join.children[other_side]->type == LogicalOperatorType::LOGICAL_GET &&
      !ConvertCTETableInOutUnnest(context, root, join.children[other_side],
                                  dedup_cte.table_index)) {
    return false;
  }

  std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>
    path_to_unnest;
  std::reference_wrapper<std::unique_ptr<LogicalOperator>> current_op =
    join.children[other_side];
  while (current_op.get()->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    if (current_op.get()->children.size() != 1) {
      return false;
    }
    path_to_unnest.push_back(current_op);
    current_op = current_op.get()->children[0];
  }
  if (path_to_unnest.empty() ||
      current_op.get()->type != LogicalOperatorType::LOGICAL_UNNEST) {
    return false;
  }
  auto& unnest = downCast<LogicalUnnest>(*current_op.get());
  if (unnest.children.size() != 1 ||
      !IsCTERef(*unnest.children[0], dedup_cte.table_index)) {
    return false;
  }
  auto& dedup_ref = downCast<LogicalCTERef>(*unnest.children[0]);
  if (dedup_ref.chunk_types.size() != candidate_delim_columns.size()) {
    return false;
  }

  delim_columns = std::move(candidate_delim_columns);
  GetLHSExpressions(*domain_cte.children[0]);
  overwritten_tbl_idx = dedup_ref.table_index;
  distinct_unnest_count = dedup_ref.chunk_types.size();

  unnest.children[0] = std::move(domain_cte.children[0]);
  topmost_op.children[0] = std::move(path_to_unnest.front().get());

  updater.overwritten_tbl_idx = overwritten_tbl_idx;
  UpdateBoundUnnestBindings(updater, dedup_cte.children[1]);
  UpdateRHSBindings(root, dedup_cte.children[1], updater);

  auto replacement = std::move(domain_cte.children[1]);
  auto& replacement_projection = downCast<LogicalProjection>(*replacement);
  auto& replacement_dedup_cte =
    downCast<LogicalMaterializedCTE>(*replacement_projection.children[0]);
  replacement_projection.children[0] =
    std::move(replacement_dedup_cte.children[1]);
  candidate = std::move(replacement);

  delim_columns.clear();
  lhs_bindings.clear();
  return true;
}

bool UnnestRewriter::RewriteCandidate(
  std::unique_ptr<LogicalOperator>& candidate) {
  auto& topmost_op = *candidate;
  if (!IsSupportedUnnestTop(topmost_op.type)) {
    return false;
  }

  // get the LOGICAL_DELIM_JOIN, which is a child of the candidate
  D_ASSERT(topmost_op.children.size() == 1);
  auto& delim_join = downCast<LogicalComparisonJoin>(*topmost_op.children[0]);
  D_ASSERT(delim_join.type == LogicalOperatorType::LOGICAL_DELIM_JOIN);
  GetDelimColumns(delim_join);

  // LHS of the LOGICAL_DELIM_JOIN is a LOGICAL_WINDOW that contains a
  // LOGICAL_PROJECTION/LOGICAL_CROSS_JOIN this lhs_proj later becomes the child
  // of the UNNEST

  idx_t delim_idx = delim_join.delim_flipped ? 1 : 0;
  idx_t other_idx = 1 - delim_idx;
  auto& window = *delim_join.children[delim_idx];
  auto& lhs_op = window.children[0];
  GetLHSExpressions(*lhs_op);

  // find the LOGICAL_UNNEST
  // and get the path down to the LOGICAL_UNNEST
  std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>
    path_to_unnest;
  std::reference_wrapper<std::unique_ptr<LogicalOperator>> curr_op =
    delim_join.children[other_idx];
  while (curr_op.get()->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    path_to_unnest.push_back(curr_op);
    curr_op = curr_op.get()->children[0];
  }

  // store the table index of the child of the LOGICAL_UNNEST
  // then update the plan by making the lhs_proj the child of the LOGICAL_UNNEST
  D_ASSERT(curr_op.get()->type == LogicalOperatorType::LOGICAL_UNNEST);
  auto& unnest = downCast<LogicalUnnest>(*curr_op.get());
  D_ASSERT(unnest.children[0]->type == LogicalOperatorType::LOGICAL_DELIM_GET);
  overwritten_tbl_idx =
    downCast<LogicalDelimGet>(*unnest.children[0]).table_index;

  D_ASSERT(!unnest.children.empty());
  auto& delim_get = downCast<LogicalDelimGet>(*unnest.children[0]);
  D_ASSERT(delim_get.chunk_types.size() > 1);
  distinct_unnest_count = delim_get.chunk_types.size();
  unnest.children[0] = std::move(lhs_op);

  // replace the LOGICAL_DELIM_JOIN with its RHS child operator
  topmost_op.children[0] = std::move(path_to_unnest.front().get());
  return true;
}

void UnnestRewriter::UpdateRHSBindings(
  std::unique_ptr<LogicalOperator>& plan,
  std::unique_ptr<LogicalOperator>& candidate,
  UnnestRewriterPlanUpdater& updater) {
  auto& topmost_op = *candidate;
  idx_t shift = lhs_bindings.size();

  std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>
    path_to_unnest;
  std::reference_wrapper<std::unique_ptr<LogicalOperator>> curr_op =
    topmost_op.children[0];
  while (curr_op.get()->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    path_to_unnest.push_back(curr_op);
    D_ASSERT(curr_op.get()->type == LogicalOperatorType::LOGICAL_PROJECTION);
    auto& proj = downCast<LogicalProjection>(*curr_op.get());
    D_ASSERT(proj.expressions.size() > distinct_unnest_count);
    auto tbl_idx = proj.table_index;
    auto payload_count = proj.expressions.size() - distinct_unnest_count;

    // The trailing columns are duplicate-eliminated delimiter columns.
    // References to those slots should point at the prepended LHS columns after
    // the rewrite, not at shifted payload columns.
    for (idx_t i = payload_count; i < proj.expressions.size(); i++) {
      auto& expr = proj.expressions[i];
      if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
        continue;
      }
      auto& colref = downCast<BoundColumnRefExpression>(*expr);
      auto removed_binding = colref.Binding();
      if (removed_binding.table_index == overwritten_tbl_idx &&
          removed_binding.column_index.GetIndex() < delim_columns.size()) {
        // CTE-based rewrites can still reference the deduplicated input here;
        // translate it back to the corresponding domain producer column before
        // finding the new LHS projection slot.
        removed_binding =
          delim_columns[removed_binding.column_index.GetIndex()];
      }
      for (idx_t lhs_idx = 0; lhs_idx < lhs_bindings.size(); lhs_idx++) {
        if (removed_binding == lhs_bindings[lhs_idx].binding) {
          ColumnBinding source_binding(tbl_idx, ProjectionIndex(i));
          ColumnBinding target_binding(tbl_idx, ProjectionIndex(lhs_idx));
          updater.replace_bindings.emplace_back(source_binding, target_binding);
          break;
        }
      }
    }
    proj.expressions.resize(payload_count);

    // store all shifted current bindings
    for (idx_t i = 0; i < proj.expressions.size(); i++) {
      ColumnBinding source_binding(tbl_idx, ProjectionIndex(i));
      ColumnBinding target_binding(tbl_idx, ProjectionIndex(i + shift));
      updater.replace_bindings.emplace_back(source_binding, target_binding);
    }

    curr_op = curr_op.get()->children[0];
  }

  // update all bindings by shifting them
  updater.VisitOperator(*plan);
  updater.replace_bindings.clear();

  // update all bindings coming from the LHS to RHS bindings
  D_ASSERT(topmost_op.children[0]->type ==
           LogicalOperatorType::LOGICAL_PROJECTION);
  auto& top_proj = downCast<LogicalProjection>(*topmost_op.children[0]);
  std::vector<ColumnBinding> source_lhs_bindings;
  source_lhs_bindings.reserve(lhs_bindings.size());
  for (idx_t i = 0; i < lhs_bindings.size(); i++) {
    source_lhs_bindings.push_back(lhs_bindings[i].binding);
  }
  // References above the RHS projection path should point at the LHS columns
  // exposed by the top projection. Expressions inside the path itself still
  // need to bind against their child; those are repaired below as each
  // projection gets the LHS columns prepended.
  ColumnBindingReplacer lhs_replacer;
  lhs_replacer.stop_operator = topmost_op.children[0];
  for (idx_t i = 0; i < lhs_bindings.size(); i++) {
    lhs_replacer.replacement_bindings.emplace_back(
      lhs_bindings[i].binding,
      ColumnBinding(top_proj.table_index, ProjectionIndex(i)),
      lhs_bindings[i].type);
  }
  lhs_replacer.VisitOperator(*plan);

  // add the LHS expressions to each LOGICAL_PROJECTION
  for (idx_t i = path_to_unnest.size(); i > 0; i--) {
    D_ASSERT(path_to_unnest[i - 1].get()->type ==
             LogicalOperatorType::LOGICAL_PROJECTION);
    auto& proj = downCast<LogicalProjection>(*path_to_unnest[i - 1].get());

    // temporarily store the existing expressions
    auto existing_expressions = std::move(proj.expressions);
    proj.expressions.clear();

    ColumnBindingReplacer child_lhs_replacer;
    for (idx_t expr_idx = 0; expr_idx < lhs_bindings.size(); expr_idx++) {
      if (source_lhs_bindings[expr_idx] == lhs_bindings[expr_idx].binding) {
        continue;
      }
      child_lhs_replacer.replacement_bindings.emplace_back(
        source_lhs_bindings[expr_idx], lhs_bindings[expr_idx].binding,
        lhs_bindings[expr_idx].type);
    }
    for (auto& expr : existing_expressions) {
      child_lhs_replacer.VisitExpression(&expr);
    }

    // add the new expressions
    for (idx_t expr_idx = 0; expr_idx < lhs_bindings.size(); expr_idx++) {
      auto new_expr = std::make_unique<BoundColumnRefExpression>(
        lhs_bindings[expr_idx].alias, lhs_bindings[expr_idx].type,
        lhs_bindings[expr_idx].binding);
      proj.expressions.push_back(std::move(new_expr));

      // update the table index
      lhs_bindings[expr_idx].binding.table_index = proj.table_index;
      lhs_bindings[expr_idx].binding.column_index = ProjectionIndex(expr_idx);
    }

    // add the existing expressions again
    for (auto& expr : existing_expressions) {
      proj.expressions.push_back(std::move(expr));
    }

    proj.ResolveOperatorTypes();
  }
}

void UnnestRewriter::UpdateBoundUnnestBindings(
  UnnestRewriterPlanUpdater& updater,
  std::unique_ptr<LogicalOperator>& candidate) {
  auto& topmost_op = *candidate;

  // traverse LOGICAL_PROJECTION(s)
  std::reference_wrapper<std::unique_ptr<LogicalOperator>> curr_op =
    topmost_op.children[0];
  while (curr_op.get()->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    curr_op = curr_op.get()->children[0];
  }

  // found the LOGICAL_UNNEST
  D_ASSERT(curr_op.get()->type == LogicalOperatorType::LOGICAL_UNNEST);
  auto& unnest = downCast<LogicalUnnest>(*curr_op.get());

  D_ASSERT(unnest.children.size() == 1);
  auto unnest_cols = unnest.children[0]->GetColumnBindings();

  for (idx_t i = 0; i < delim_columns.size(); i++) {
    auto delim_binding = delim_columns[i];

    auto unnest_it = unnest_cols.begin();
    while (unnest_it != unnest_cols.end()) {
      auto unnest_binding = *unnest_it;

      if (delim_binding.table_index == unnest_binding.table_index) {
        unnest_binding.table_index = overwritten_tbl_idx;
        unnest_binding.column_index = ProjectionIndex(i);
        updater.replace_bindings.emplace_back(unnest_binding, delim_binding);
        unnest_cols.erase(unnest_it);
        break;
      }
      unnest_it++;
    }
  }

  // update bindings
  for (auto& unnest_expr : unnest.expressions) {
    updater.VisitExpression(&unnest_expr);
  }
  updater.replace_bindings.clear();
}

void UnnestRewriter::GetDelimColumns(LogicalOperator& op) {
  D_ASSERT(op.type == LogicalOperatorType::LOGICAL_DELIM_JOIN);
  auto& delim_join = downCast<LogicalComparisonJoin>(op);
  for (idx_t i = 0; i < delim_join.duplicate_eliminated_columns.size(); i++) {
    auto& expr = *delim_join.duplicate_eliminated_columns[i];
    D_ASSERT(expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF);
    auto& bound_colref_expr = downCast<BoundColumnRefExpression>(expr);
    delim_columns.push_back(bound_colref_expr.Binding());
  }
}

void UnnestRewriter::GetLHSExpressions(LogicalOperator& op) {
  op.ResolveOperatorTypes();
  auto col_bindings = op.GetColumnBindings();
  D_ASSERT(op.types.size() == col_bindings.size());

  bool set_alias = false;
  // we can easily extract the alias for LOGICAL_PROJECTION(s)
  if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& proj = downCast<LogicalProjection>(op);
    if (proj.expressions.size() == op.types.size()) {
      set_alias = true;
    }
  }

  for (idx_t i = 0; i < op.types.size(); i++) {
    lhs_bindings.emplace_back(col_bindings[i], op.types[i]);
    if (set_alias) {
      auto& proj = downCast<LogicalProjection>(op);
      lhs_bindings.back().alias = proj.expressions[i]->GetAlias();
    }
  }
}

}  // namespace duckdb
