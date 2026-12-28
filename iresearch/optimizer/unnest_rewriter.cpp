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
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_unnest_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_unnest.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/planner/unique_keys.hpp"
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
  RewriteCandidates(op, op, updater);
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

static bool ConvertTableInOutUnnest(ClientContext& context,
                                    std::unique_ptr<LogicalOperator>& root,
                                    std::unique_ptr<LogicalOperator>& op) {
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

  return UnnestBelowProjection(context, *root, op);
}

using operator_path_t =
  std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>;

//! Returns the operator below the projections and filters and collects the
//! projections
static std::reference_wrapper<std::unique_ptr<LogicalOperator>> FindUnnest(
  std::unique_ptr<LogicalOperator>& op, operator_path_t& projections) {
  std::reference_wrapper<std::unique_ptr<LogicalOperator>> current = op;
  while (current.get()->children.size() == 1 &&
         (current.get()->type == LogicalOperatorType::LOGICAL_PROJECTION ||
          (current.get()->type == LogicalOperatorType::LOGICAL_FILTER &&
           !current.get()->HasProjectionMap()))) {
    if (current.get()->type == LogicalOperatorType::LOGICAL_PROJECTION) {
      projections.push_back(current);
    }
    current = current.get()->children[0];
  }
  return current;
}

static bool GetInlineDedupColumns(LogicalMaterializedCTE& domain_cte,
                                  LogicalOperator& dedup_op,
                                  std::vector<ColumnBinding>& dedup_columns) {
  // An earlier CTE inlining pass can remove the explicit dedup CTE. Trace the
  // bindings emitted below UNNEST back through projections and the aggregate
  // groups to recover the original columns from the domain producer.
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

static bool JoinsEachRowWithItself(
  const LogicalComparisonJoin& join, idx_t domain_side,
  const std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>&
    path,
  const std::vector<ColumnBinding>& dedup_bindings,
  const std::vector<ColumnBinding>& domain_columns, LogicalOperator& domain,
  bool can_repeat) {
  auto& condition = join.conditions[0];
  if (!condition.IsComparison() ||
      condition.GetComparisonType() !=
        ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
    return false;
  }
  auto& domain_key = domain_side == 0 ? condition.GetLHS() : condition.GetRHS();
  auto& unnest_key = domain_side == 0 ? condition.GetRHS() : condition.GetLHS();
  if (domain_key.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
      unnest_key.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  auto binding = downCast<BoundColumnRefExpression>(unnest_key).Binding();
  for (auto& op : path) {
    auto& projection = downCast<LogicalProjection>(*op.get());
    const auto column =
      FindBindingIndex(projection.GetColumnBindings(), binding);
    if (!column.IsValid() ||
        projection.expressions[column.GetIndex()]->GetExpressionType() !=
          ExpressionType::BOUND_COLUMN_REF) {
      return false;
    }
    binding = downCast<BoundColumnRefExpression>(
                *projection.expressions[column.GetIndex()])
                .Binding();
  }
  const auto key = FindBindingIndex(dedup_bindings, binding);
  const auto column =
    FindBindingIndex(join.children[domain_side]->GetColumnBindings(),
                     downCast<BoundColumnRefExpression>(domain_key).Binding());
  const auto domain_bindings = domain.GetColumnBindings();
  if (!key.IsValid() || !column.IsValid() ||
      column.GetIndex() >= domain_bindings.size() ||
      domain_bindings[column.GetIndex()] != domain_columns[key.GetIndex()]) {
    return false;
  }
  return (can_repeat && CountUniqueBindings(domain_columns) == 1) ||
         KeysAreUnique(domain, {domain_columns[key.GetIndex()]});
}

void UnnestRewriter::RewriteCandidates(std::unique_ptr<LogicalOperator>& root,
                                       std::unique_ptr<LogicalOperator>& op,
                                       UnnestRewriterPlanUpdater& updater) {
  for (auto& child : op->children) {
    RewriteCandidates(root, child, updater);
  }
  RewriteCandidate(root, op, updater);
}

void UnnestRewriter::RewriteCandidate(
  std::unique_ptr<LogicalOperator>& root,
  std::unique_ptr<LogicalOperator>& candidate,
  UnnestRewriterPlanUpdater& updater) {
  if (candidate->type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    return;
  }
  auto& domain_cte = downCast<LogicalMaterializedCTE>(*candidate);
  if (domain_cte.materialize != CTEMaterialize::CTE_MATERIALIZE_DEFAULT ||
      CountCTERefs(*candidate, domain_cte.table_index) != 2) {
    return;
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
    return;
  }

  auto& join = downCast<LogicalComparisonJoin>(*topmost_op.children[0]);
  if (join.join_type != JoinType::INNER || join.conditions.size() != 1 ||
      join.children.size() != 2) {
    return;
  }

  auto domain_side = FindCTERefSide(join, domain_cte.table_index);
  if (!domain_side.IsValid()) {
    return;
  }
  idx_t other_side = 1 - domain_side.GetIndex();
  auto domain_ref_bindings =
    join.children[domain_side.GetIndex()]->GetColumnBindings();

  operator_path_t path_to_unnest;
  auto current_op = FindUnnest(join.children[other_side], path_to_unnest);
  if (path_to_unnest.empty() &&
      current_op.get()->type == LogicalOperatorType::LOGICAL_GET) {
    if (!ConvertTableInOutUnnest(context, root, current_op.get())) {
      return;
    }
    current_op = FindUnnest(current_op.get(), path_to_unnest);
  }
  if (current_op.get()->type != LogicalOperatorType::LOGICAL_UNNEST) {
    return;
  }
  auto& unnest = downCast<LogicalUnnest>(*current_op.get());
  if (unnest.children.size() != 1) {
    return;
  }

  std::vector<ColumnBinding> candidate_domain_columns;
  if (!GetInlineDedupColumns(domain_cte, *unnest.children[0],
                             candidate_domain_columns)) {
    return;
  }
  // the join checks a condition on the elements once for every distinct list,
  // so lists that can repeat stay there
  bool has_condition = false;
  for (optional_ptr<LogicalOperator> op = join.children[other_side];
       op != &unnest; op = op->children[0]) {
    has_condition =
      has_condition || op->type == LogicalOperatorType::LOGICAL_FILTER;
  }
  auto dedup_bindings = unnest.children[0]->GetColumnBindings();
  if (dedup_bindings.size() != candidate_domain_columns.size() ||
      !JoinsEachRowWithItself(join, domain_side.GetIndex(), path_to_unnest,
                              dedup_bindings, candidate_domain_columns,
                              *domain_cte.children[0], !has_condition)) {
    return;
  }

  domain_columns = std::move(candidate_domain_columns);
  GetLHSExpressions(*domain_cte.children[0]);
  if (domain_ref_bindings.size() != lhs_bindings.size()) {
    domain_columns.clear();
    lhs_bindings.clear();
    return;
  }

  // After replacing the CTE refs by the shared domain producer, expressions in
  // the continuation must read directly from the producer bindings. Projection
  // pullup can leave projections above a pushed filter/join; those still
  // reference the domain CTE scan and must be rewritten with the join subtree.
  // The dedup bindings are retargeted to their original columns.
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
      dedup_bindings[binding_idx], domain_columns[binding_idx]);
  }
  domain_ref_replacer.VisitOperator(*domain_cte.children[1]);
  overwritten_tbl_idx = dedup_bindings[0].table_index;
  // The deduplicated input can contain repeated source columns, e.g.
  // table-in-out UNNEST can project an input column and carry it again as a
  // domain column. The RHS projection path only has the unique domain columns
  // at its tail.
  distinct_unnest_count = CountUniqueBindings(domain_columns);

  unnest.children[0] = std::move(domain_cte.children[0]);
  if (path_to_unnest.empty()) {
    updater.replace_bindings.clear();
    for (idx_t binding_idx = 0; binding_idx < dedup_bindings.size();
         binding_idx++) {
      updater.replace_bindings.emplace_back(dedup_bindings[binding_idx],
                                            domain_columns[binding_idx]);
    }
    for (auto& unnest_expr : unnest.expressions) {
      updater.VisitExpression(&unnest_expr);
    }
    updater.replace_bindings.clear();
    topmost_op.children[0] = std::move(join.children[other_side]);
    candidate = std::move(domain_cte.children[1]);
    domain_columns.clear();
    lhs_bindings.clear();
    return;
  }
  topmost_op.children[0] = std::move(join.children[other_side]);

  candidate = std::move(domain_cte.children[1]);
  std::reference_wrapper<std::unique_ptr<LogicalOperator>>
    rewritten_topmost_ptr = candidate;
  for (idx_t depth = 0; depth < topmost_depth; depth++) {
    rewritten_topmost_ptr = rewritten_topmost_ptr.get()->children[0];
  }

  updater.overwritten_tbl_idx = overwritten_tbl_idx;
  UpdateBoundUnnestBindings(updater, rewritten_topmost_ptr.get());
  UpdateRHSBindings(root, rewritten_topmost_ptr.get(), updater);

  domain_columns.clear();
  lhs_bindings.clear();
}

void UnnestRewriter::UpdateRHSBindings(
  std::unique_ptr<LogicalOperator>& plan,
  std::unique_ptr<LogicalOperator>& candidate,
  UnnestRewriterPlanUpdater& updater) {
  auto& topmost_op = *candidate;
  idx_t shift = lhs_bindings.size();

  operator_path_t path_to_unnest;
  FindUnnest(topmost_op.children[0], path_to_unnest);

  // The trailing columns are the domain columns. References to those slots
  // should point at the prepended LHS columns after the rewrite, not at shifted
  // payload columns. Upper projections in the path reference the trailing slots
  // of the projection below them, so resolve bottom-up through the chain of
  // trailing slots.
  column_binding_map_t<idx_t> trailing_slot_to_lhs;
  for (idx_t path_idx = path_to_unnest.size(); path_idx > 0; path_idx--) {
    auto& proj =
      downCast<LogicalProjection>(*path_to_unnest[path_idx - 1].get());
    D_ASSERT(proj.expressions.size() > distinct_unnest_count);
    auto payload_count = proj.expressions.size() - distinct_unnest_count;
    for (idx_t i = payload_count; i < proj.expressions.size(); i++) {
      auto& expr = proj.expressions[i];
      if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
        continue;
      }
      auto removed_binding =
        downCast<BoundColumnRefExpression>(*expr).Binding();
      optional_idx found_lhs_idx;
      auto chained = trailing_slot_to_lhs.find(removed_binding);
      if (chained != trailing_slot_to_lhs.end()) {
        found_lhs_idx = chained->second;
      } else {
        if (removed_binding.table_index == overwritten_tbl_idx &&
            removed_binding.column_index.GetIndex() < domain_columns.size()) {
          // The deduplicated input can still be referenced here; translate it
          // back to the corresponding domain producer column before finding the
          // new LHS projection slot.
          removed_binding =
            domain_columns[removed_binding.column_index.GetIndex()];
        }
        for (idx_t lhs_idx = 0; lhs_idx < lhs_bindings.size(); lhs_idx++) {
          if (removed_binding == lhs_bindings[lhs_idx].binding) {
            found_lhs_idx = lhs_idx;
            break;
          }
        }
      }
      if (found_lhs_idx.IsValid()) {
        ColumnBinding source_binding(proj.table_index, ProjectionIndex(i));
        ColumnBinding target_binding(proj.table_index,
                                     ProjectionIndex(found_lhs_idx.GetIndex()));
        updater.replace_bindings.emplace_back(source_binding, target_binding);
        trailing_slot_to_lhs[source_binding] = found_lhs_idx.GetIndex();
      }
    }
  }

  // drop the trailing domain columns and store all shifted payload bindings
  for (auto& path_op : path_to_unnest) {
    auto& proj = downCast<LogicalProjection>(*path_op.get());
    auto payload_count = proj.expressions.size() - distinct_unnest_count;
    proj.expressions.resize(payload_count);
    for (idx_t i = 0; i < proj.expressions.size(); i++) {
      ColumnBinding source_binding(proj.table_index, ProjectionIndex(i));
      ColumnBinding target_binding(proj.table_index,
                                   ProjectionIndex(i + shift));
      updater.replace_bindings.emplace_back(source_binding, target_binding);
    }
  }

  // update all bindings by shifting them
  updater.VisitOperator(*plan);
  updater.replace_bindings.clear();

  // update all bindings coming from the LHS to RHS bindings
  auto& top_proj = downCast<LogicalProjection>(*path_to_unnest.front().get());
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
  lhs_replacer.stop_operator = path_to_unnest.front().get();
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

  operator_path_t projections;
  auto curr_op = FindUnnest(topmost_op.children[0], projections);

  // found the LOGICAL_UNNEST
  D_ASSERT(curr_op.get()->type == LogicalOperatorType::LOGICAL_UNNEST);
  auto& unnest = downCast<LogicalUnnest>(*curr_op.get());

  D_ASSERT(unnest.children.size() == 1);
  auto unnest_cols = unnest.children[0]->GetColumnBindings();

  for (idx_t i = 0; i < domain_columns.size(); i++) {
    auto domain_binding = domain_columns[i];

    auto unnest_it = unnest_cols.begin();
    while (unnest_it != unnest_cols.end()) {
      auto unnest_binding = *unnest_it;

      if (domain_binding.table_index == unnest_binding.table_index) {
        unnest_binding.table_index = overwritten_tbl_idx;
        unnest_binding.column_index = ProjectionIndex(i);
        updater.replace_bindings.emplace_back(unnest_binding, domain_binding);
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
