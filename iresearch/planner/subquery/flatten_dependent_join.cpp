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

#include "iresearch/planner/subquery/flatten_dependent_join.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include <algorithm>
#include <optional>
#include <utility>

#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/core_functions/scalar/date_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/aggregate/distributive_function_utils.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/aggregate/minmax_n_helpers.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/scalar/struct_utils.hpp"
#include "iresearch/function/window/rows_functions.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression_nullability.hpp"
#include "iresearch/planner/logical_plan_verifier.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/operator/logical_dependent_join.hpp"
#include "iresearch/planner/subquery/column_binding_layout.hpp"
#include "iresearch/planner/subquery/dependent_join_cte_rewriter.hpp"
#include "iresearch/planner/subquery/equal_outer_values.hpp"
#include "iresearch/planner/subquery/rewrite_correlated_expressions.hpp"
#include "iresearch/planner/unique_keys.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool HasCTEAccessor(LogicalOperator& op, TableIndex table_index) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    if (downCast<LogicalCTERef>(op).cte_index == table_index) {
      return true;
    }
  }
  for (auto& child : op.children) {
    if (HasCTEAccessor(*child, table_index)) {
      return true;
    }
  }
  return false;
}

FlattenDependentJoins::FlattenDependentJoins(
  Binder& binder, const CorrelatedColumns& correlated, bool deduplicate,
  bool any_join, optional_ptr<FlattenDependentJoins> parent)
  : binder(binder),
    correlated_columns(correlated),
    deduplicate(deduplicate),
    any_join(any_join),
    parent(parent) {
  for (idx_t i = 0; i < correlated_columns.size(); i++) {
    auto& col = correlated_columns[i];
    ColumnBinding base_binding = col.binding;
    if (parent) {
      auto parent_base = parent->GetCorrelatedBase(col.binding);
      if (parent_base) {
        base_binding = *parent_base;
      }
    }
    correlated_aliases[col.binding] = base_binding;
  }
  if (!correlated_columns.empty()) {
    domain_index = binder.GenerateTableIndex();
  }
  if (parent) {
    MergeCorrelatedAliases(*parent);
  }
}

std::vector<ColumnBinding> FlattenDependentJoins::CreateContiguousState(
  ColumnBinding base_binding) const {
  std::vector<ColumnBinding> state;
  state.reserve(correlated_columns.size());
  for (idx_t i = 0; i < correlated_columns.size(); i++) {
    state.push_back(
      ColumnBinding(base_binding.table_index,
                    ProjectionIndex(base_binding.column_index + i)));
  }
  return state;
}

column_binding_map_t<ColumnBinding> FlattenDependentJoins::GetCurrentBindings(
  const std::vector<ColumnBinding>& state) const {
  D_ASSERT(state.size() == correlated_columns.size());
  column_binding_map_t<ColumnBinding> current_binding_map;
  for (idx_t i = 0; i < correlated_columns.size(); i++) {
    auto base_binding = GetCorrelatedBase(correlated_columns[i].binding);
    D_ASSERT(base_binding);
    current_binding_map[*base_binding] = state[i];
  }
  return current_binding_map;
}

void FlattenDependentJoins::RewriteCorrelatedBindings(
  LogicalOperator& op, const std::vector<ColumnBinding>& state) {
  if (!correlated_aliases.empty()) {
    RewriteCorrelatedExpressions::Rewrite(op, GetCurrentBindings(state),
                                          correlated_aliases);
  }
  InvalidateAccessCache();
}

bool FlattenDependentJoins::IsCorrelated(const Expression& expr) const {
  bool correlated = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& column) {
      correlated = correlated || (column.Depth() > 0 &&
                                  correlated_aliases.find(column.Binding()) !=
                                    correlated_aliases.end());
    });
  return correlated;
}

void FlattenDependentJoins::InvalidateAccessCache() { access_cache.clear(); }

FlattenDependentJoins::SubtreeAccess FlattenDependentJoins::GetSubtreeAccess(
  LogicalOperator& op) const {
  auto entry = access_cache.find(op);
  if (entry != access_cache.end()) {
    return entry->second;
  }
  SubtreeAccess result;
  if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    auto& dependent_join = downCast<LogicalDependentJoin>(op);
    for (auto& column : dependent_join.correlated_columns) {
      if (correlated_aliases.find(column.binding) != correlated_aliases.end()) {
        result.correlated = true;
        break;
      }
    }
  }
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto& cteref = downCast<LogicalCTERef>(op);
    if (cteref.correlated_columns > 0) {
      auto rec_cte = binder.recursive_ctes.find(cteref.cte_index);
      if (rec_cte != binder.recursive_ctes.end()) {
        auto& cte_corr_cols =
          downCast<LogicalCTE>(*rec_cte->second).correlated_columns;
        auto cte_corr_start = cte_corr_cols.size() - cteref.correlated_columns;
        for (idx_t i = cte_corr_start; i < cte_corr_cols.size(); i++) {
          if (correlated_aliases.find(cte_corr_cols[i].binding) !=
              correlated_aliases.end()) {
            result.correlated = true;
            break;
          }
        }
      }
    }
  }
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* expr_ptr) {
      result.volatile_expression =
        result.volatile_expression || (*expr_ptr)->IsVolatile();
      result.correlated = result.correlated || IsCorrelated(**expr_ptr);
    });
  for (auto& child : op.children) {
    result.Merge(GetSubtreeAccess(*child));
  }
  if (op.type == LogicalOperatorType::LOGICAL_SAMPLE ||
      op.type == LogicalOperatorType::LOGICAL_POSITIONAL_JOIN) {
    result.volatile_expression = false;
  }
  access_cache.emplace(op, result);
  return result;
}

bool FlattenDependentJoins::RequiresDomain(LogicalOperator& op) const {
  auto access = GetSubtreeAccess(op);
  return access.correlated || (!deduplicate && access.volatile_expression);
}

bool FlattenDependentJoins::JoinOperandRequiresDomain(LogicalOperator& op,
                                                      idx_t side) const {
  // condition operands keep their computation at the join for evaluation-timing
  // reasons, so a volatile operand is invisible to RequiresDomain on the owning
  // child subtree; it still pins that child to the domain under the same rule
  // as a volatile child expression
  if (deduplicate) {
    return false;
  }
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      op.type != LogicalOperatorType::LOGICAL_ASOF_JOIN) {
    return false;
  }
  auto& join = downCast<LogicalComparisonJoin>(op);
  for (auto& cond : join.conditions) {
    if (!cond.IsComparison()) {
      continue;
    }
    auto& operand = side == 0 ? cond.GetLHS() : cond.GetRHS();
    if (operand.IsVolatile()) {
      return true;
    }
  }
  return false;
}

optional_ptr<const ColumnBinding> FlattenDependentJoins::GetCorrelatedBase(
  const ColumnBinding& binding) const {
  auto entry = correlated_aliases.find(binding);
  if (entry == correlated_aliases.end()) {
    return nullptr;
  }
  return entry->second;
}

optional_idx FlattenDependentJoins::GetCorrelatedIndex(
  const ColumnBinding& binding) const {
  auto base_binding = GetCorrelatedBase(binding);
  auto target_binding = base_binding ? *base_binding : binding;
  for (idx_t i = 0; i < correlated_columns.size(); i++) {
    auto local_base = GetCorrelatedBase(correlated_columns[i].binding);
    D_ASSERT(local_base);
    if (*local_base == target_binding) {
      return i;
    }
  }
  return optional_idx();
}

void FlattenDependentJoins::MergeCorrelatedAliases(
  const FlattenDependentJoins& source) {
  bool changed = false;
  for (auto& entry : source.correlated_aliases) {
    if (!GetCorrelatedIndex(entry.second).IsValid()) {
      continue;
    }
    auto result = correlated_aliases.emplace(entry);
    changed |= result.second;
    if (!result.second) {
      D_ASSERT(result.first->second == entry.second);
    }
  }
  if (changed) {
    InvalidateAccessCache();
  }
}

void FlattenDependentJoins::AddReplacementAliases(
  const BindingReplacementGraph& replacements) {
  bool changed = false;
  for (auto& replacement : replacements) {
    auto current_binding = replacements.Resolve(replacement.old_binding);
    auto base_binding = GetCorrelatedBase(current_binding);
    if (base_binding) {
      auto entry = correlated_aliases.find(replacement.old_binding);
      if (entry == correlated_aliases.end() || entry->second != *base_binding) {
        correlated_aliases[replacement.old_binding] = *base_binding;
        changed = true;
      }
    }
  }
  if (changed) {
    InvalidateAccessCache();
  }
}

idx_t FlattenDependentJoins::GetDomainKeyIndex(idx_t index) const {
  D_ASSERT(index < (deduplicate ? correlated_columns.size() : 1));
  if (deduplicate) {
    return index;
  }
  auto key_index = correlated_columns.GetRowNumberIndex();
  D_ASSERT(key_index < correlated_columns.size());
  return key_index;
}

void FlattenDependentJoins::PatchAccessingOperators(
  LogicalOperator& subtree_root, TableIndex table_index,
  const CorrelatedColumns& correlated_columns) {
  // patch CTE_REF nodes that access the given CTE
  if (subtree_root.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto& reader = downCast<LogicalCTERef>(subtree_root);
    if (reader.cte_index == table_index && reader.correlated_columns == 0) {
      for (auto& column : correlated_columns) {
        reader.chunk_types.push_back(column.type);
        reader.bound_columns.emplace_back(column.name);
      }
      reader.correlated_columns += correlated_columns.size();
    }
  }
  // patch DEPENDENT_JOIN nodes that have a child accessing the given CTE
  if (subtree_root.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    auto& join = downCast<LogicalDependentJoin>(subtree_root);
    bool has_cte_ref_child = false;
    for (auto& child : join.children) {
      if (HasCTEAccessor(*child, table_index)) {
        has_cte_ref_child = true;
        break;
      }
    }
    if (has_cte_ref_child) {
      for (auto& column : correlated_columns) {
        if (!absl::c_linear_search(join.correlated_columns, column)) {
          join.correlated_columns.AddColumnToBack(column);
        }
      }
    }
  }
  // recurse into children
  for (auto& child : subtree_root.children) {
    PatchAccessingOperators(*child, table_index, correlated_columns);
  }
}

void FlattenDependentJoins::CreateDomainConditions(
  std::vector<JoinCondition>& conditions,
  const CorrelatedColumns& correlated_columns,
  const std::vector<ColumnBinding>& state, bool deduplicate) {
  D_ASSERT(state.size() == correlated_columns.size());
  auto key_count = deduplicate ? correlated_columns.size() : 1;
  for (idx_t i = 0; i < key_count; i++) {
    auto key_index = deduplicate ? i : correlated_columns.GetRowNumberIndex();
    D_ASSERT(key_index < correlated_columns.size());
    auto& col = correlated_columns[key_index];
    JoinCondition cond(std::make_unique<BoundColumnRefExpression>(
                         col.name, col.type, col.binding),
                       std::make_unique<BoundColumnRefExpression>(
                         col.name, col.type, state[key_index]),
                       ExpressionType::COMPARE_NOT_DISTINCT_FROM);
    conditions.push_back(std::move(cond));
  }
}

static void FinalizeAnyJoins(std::unique_ptr<LogicalOperator>& plan) {
  for (auto& child : plan->children) {
    FinalizeAnyJoins(child);
  }
  LogicalAnyJoin::TrySpecialize(plan);
}

static bool HasSubqueryJoin(const LogicalOperator& op) {
  StackDepth::Check();
  return op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN ||
         (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
          downCast<LogicalComparisonJoin>(op).join_type == JoinType::MARK) ||
         absl::c_any_of(op.children, [](const auto& child) {
           return HasSubqueryJoin(*child);
         });
}

std::unique_ptr<LogicalOperator> FlattenDependentJoins::DecorrelateIndependent(
  Binder& binder, std::unique_ptr<LogicalOperator> plan) {
  if (HasSubqueryJoin(*plan)) {
    CorrelatedColumns correlated;
    FlattenDependentJoins flatten(binder, correlated);
    flatten.DecorrelateSubtree(plan, true, {});
    DependentJoinCTERewriter::Rewrite(binder, plan);
  }
  // ANY joins must retain their general shape until enclosing decorrelation and
  // binding rewrites are complete.
  FinalizeAnyJoins(plan);
  return plan;
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::DecorrelateIndependentSubtree(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values) {
  CorrelatedColumns correlated;
  FlattenDependentJoins flatten(binder, correlated);
  auto result = flatten.DecorrelateSubtree(plan, propagate_null_values, {});
  MergeCorrelatedAliases(flatten);
  return result;
}

static void RemoveDummyScanBindings(LogicalOperator& op,
                                    std::vector<ColumnBinding>& bindings) {
  if (op.type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
    auto dummy_binding = op.GetColumnBindings()[0];
    std::erase(bindings, dummy_binding);
  }
  for (auto& child : op.children) {
    RemoveDummyScanBindings(*child, bindings);
  }
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::DecorrelateSubtree(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  auto result =
    DecorrelateSubtreeInternal(plan, propagate_null_values, std::move(state));
  InvalidateAccessCache();
  D_ASSERT(VerifyUnnestingState(*plan, result));
  return result;
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::DecorrelateSubtreeInternal(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  StackDepth::Check();
  if (plan->type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    auto& op = downCast<LogicalDependentJoin>(*plan);
    DependentJoinOutput output;
    auto left_output = ColumnBindingLayout(op.children[0]->GetColumnBindings());
    auto right_output =
      ColumnBindingLayout(op.children[1]->GetColumnBindings());
    switch (op.join_type) {
      case JoinType::SEMI:
      case JoinType::ANTI:
      case JoinType::MARK:
        output.left_payload =
          left_output.ProjectBindings(op.left_projection_map);
        break;
      case JoinType::RIGHT_SEMI:
      case JoinType::RIGHT_ANTI:
        output.right_payload =
          right_output.ProjectBindings(op.right_projection_map);
        break;
      default:
        output.left_payload =
          left_output.ProjectBindings(op.left_projection_map);
        output.right_payload =
          right_output.ProjectBindings(op.right_projection_map);
        break;
    }
    RemoveDummyScanBindings(*op.children[0], output.left_payload);
    RemoveDummyScanBindings(*op.children[1], output.right_payload);
    for (auto& binding : state) {
      auto left_entry = absl::c_find(output.left_payload, binding);
      if (left_entry != output.left_payload.end()) {
        output.left_payload.erase(left_entry);
      }
      auto right_entry = absl::c_find(output.right_payload, binding);
      if (right_entry != output.right_payload.end()) {
        output.right_payload.erase(right_entry);
      }
    }
    // Phase 1: prepare the left side in the current flattener context.
    auto outer_state =
      PrepareDependentJoinLeft(plan, propagate_null_values, std::move(state));
    NarrowStructKeys(op, outer_state);
    KeyByRepresentation(op, outer_state);
    // Phase 2: push the active correlated state through the right subtree in a
    // child flattener.
    FlattenDependentJoins child_flatten(binder, op.correlated_columns,
                                        op.deduplicate, op.any_join, this);
    child_flatten.per_outer_row = per_outer_row || op.right_per_outer_row;
    child_flatten.AddReplacementAliases(outer_state.replacement_graph);

    std::unique_ptr<LogicalOperator> detached_cte = nullptr;
    if (plan->children[1]->type ==
        LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
      auto& cte_ref = downCast<LogicalMaterializedCTE>(*plan->children[1]);
      if (!child_flatten.RequiresDomain(*cte_ref.children[0])) {
        detached_cte = std::move(plan->children[1]);
        plan->children[1] = std::move(detached_cte->children[1]);
        // the definition is outside this join's domain, but may contain
        // dependent joins of its own
        auto old_definition_bindings =
          detached_cte->children[0]->GetColumnBindings();
        auto definition_state =
          DecorrelateIndependentSubtree(detached_cte->children[0]);
        ColumnBindingRewrite::ApplyToChild(detached_cte, 0,
                                           std::move(old_definition_bindings),
                                           definition_state.replacement_graph);
        // the domain probe above cached access entries for definition operators
        // this replaced
        child_flatten.InvalidateAccessCache();
      }
    }

    auto old_right_bindings = plan->children[1]->GetColumnBindings();
    auto right_state = child_flatten.PushDownCorrelatedNode(
      plan->children[1], op.propagate_null_values);
    MergeCorrelatedAliases(child_flatten);
    ColumnBindingRewrite::ApplyToChild(plan, 1, std::move(old_right_bindings),
                                       right_state.replacement_graph);

    if (!parent && !correlated_columns.empty()) {
      outer_state.bindings = right_state.bindings;
    }

    // Phase 3: finalize the current dependent join using the state produced on
    // the right.
    auto result =
      FinalizeDependentJoin(plan, std::move(outer_state), right_state,
                            std::move(output), child_flatten.domain_index);

    if (detached_cte) {
      detached_cte->children[1] = std::move(plan);
      plan = std::move(detached_cte);
    }
    return result;
  }

  UnnestingState result(std::move(state));
  for (idx_t child_index = 0; child_index < plan->children.size();
       child_index++) {
    auto old_child_bindings =
      ColumnBindingRewrite::CaptureChildBindings(*plan, child_index);
    auto child_state =
      DecorrelateSubtree(plan->children[child_index], propagate_null_values,
                         std::move(result.bindings));
    ColumnBindingRewrite::ApplyToChild(plan, child_index,
                                       std::move(old_child_bindings),
                                       child_state.replacement_graph);
    result.bindings = child_state.bindings;
    result.replacement_graph.Merge(child_state.replacement_graph);
    RewriteCorrelatedBindings(*plan, result.bindings);
  }
  return result;
}

// General-purpose Row Number Window Builder
static std::unique_ptr<LogicalWindow> CreateRowNumberWindow(
  Binder& binder, std::unique_ptr<LogicalOperator> child,
  TableIndex table_index,
  std::vector<std::unique_ptr<Expression>> partitions = {},
  std::vector<BoundOrderByNode> orders = {}) {
  auto window = std::make_unique<LogicalWindow>(table_index);

  auto row_number =
    GetBuiltinWindowFunction(binder.context, RowNumberFun::Name, {})
      ->Bind(binder.context);
  row_number->PartitionsMutable() = std::move(partitions);
  row_number->OrderByMutable() = std::move(orders);
  row_number->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
  row_number->WindowEndMutable() = WindowBoundary::CURRENT_ROW_ROWS;
  row_number->SetAlias("limit_rownum");

  window->expressions.push_back(std::move(row_number));
  window->AddChild(std::move(child));
  return window;
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::PrepareDependentJoinLeft(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  auto& op = downCast<LogicalDependentJoin>(*plan);
  UnnestingState result(std::move(state));
  // If we have a parent, we unnest the left side of the DEPENDENT JOIN in the
  // parent's context.
  if (parent) {
    // only push the dependent join to the left side, if there is correlation.
    if (RequiresDomain(op)) {
      auto old_left_bindings = op.children[0]->GetColumnBindings();
      if (per_outer_row || op.left_per_outer_row
            ? RequiresDomain(*op.children[0])
            : GetSubtreeAccess(*op.children[0]).correlated) {
        result = PushDownCorrelatedNode(op.children[0], propagate_null_values,
                                        std::move(result.bindings));
      } else {
        result = AttachDomainToIndependentSubtree(op.children[0],
                                                  propagate_null_values);
      }
      ColumnBindingRewrite::ApplyToChild(plan, 0, std::move(old_left_bindings),
                                         result.replacement_graph);
    } else {
      // There might be unrelated correlation, so we have to traverse the tree
      auto old_left_bindings = op.children[0]->GetColumnBindings();
      auto independent_state = DecorrelateIndependentSubtree(op.children[0]);
      ColumnBindingRewrite::ApplyToChild(plan, 0, std::move(old_left_bindings),
                                         independent_state.replacement_graph);
      result.replacement_graph.Merge(independent_state.replacement_graph);
    }

    RewriteCorrelatedBindings(op, result.bindings);
  } else {
    auto old_left_bindings = op.children[0]->GetColumnBindings();
    result =
      DecorrelateSubtree(op.children[0], true, std::move(result.bindings));
    ColumnBindingRewrite::ApplyToChild(plan, 0, std::move(old_left_bindings),
                                       result.replacement_graph);
  }

  if (!op.deduplicate) {
    // if the right side is evaluated once per left row, we push a row_number()
    // OVER() window operator on the LHS and perform all duplicate elimination
    // on that row number instead
    const auto& op_col =
      op.correlated_columns[op.correlated_columns.GetRowNumberIndex()];
    op.children[0] = CreateRowNumberWindow(binder, std::move(op.children[0]),
                                           op_col.binding.table_index);
  }
  return result;
}

static bool ProjectionMapContains(
  const std::vector<ProjectionIndex>& projection_map,
  ProjectionIndex projection_index) {
  for (idx_t i = 0; i < projection_map.size(); i++) {
    if (projection_map[i].IsValid() &&
        projection_map[i].GetIndex() == projection_index.GetIndex()) {
      return true;
    }
  }
  return false;
}

static void AppendStateToProjectionMap(
  std::vector<ProjectionIndex>& projection_map,
  const ColumnBindingLayout& output, const std::vector<ColumnBinding>& state) {
  if (projection_map.empty()) {
    return;
  }
  for (auto& binding : state) {
    auto projection_index = output.GetProjectionIndex(binding);
    if (!ProjectionMapContains(projection_map, projection_index)) {
      projection_map.push_back(projection_index);
    }
  }
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::PushDownChild(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state, bool rewrite_parent, idx_t child_idx) {
  auto old_child_bindings =
    ColumnBindingRewrite::CaptureChildBindings(*plan, child_idx);
  auto result = PushDownCorrelatedNode(plan->children[child_idx],
                                       propagate_null_values, std::move(state));
  ColumnBindingRewrite::ApplyToChild(
    plan, child_idx, std::move(old_child_bindings), result.replacement_graph);
  if (plan->type == LogicalOperatorType::LOGICAL_FILTER) {
    auto& filter = downCast<LogicalFilter>(*plan);
    AppendStateToProjectionMap(
      filter.projection_map,
      ColumnBindingLayout(plan->children[child_idx]->GetColumnBindings()),
      result.bindings);
  }
  if (rewrite_parent) {
    RewriteCorrelatedBindings(*plan, result.bindings);
  }
  return result;
}

std::vector<optional_idx> FlattenDependentJoins::GetCTERefCorrelatedPositions(
  const LogicalCTERef& cteref) const {
  std::vector<optional_idx> positions(correlated_columns.size());
  if (cteref.correlated_columns == 0) {
    return positions;
  }
  auto rec_cte = binder.recursive_ctes.find(cteref.cte_index);
  if (rec_cte == binder.recursive_ctes.end()) {
    throw InternalException(
      "Correlated CTE reference has no CTE metadata (CTE index: %llu, "
      "reference correlated columns: "
      "%llu, reference columns: %llu, required correlated columns: %llu)",
      cteref.cte_index.index, cteref.correlated_columns,
      cteref.chunk_types.size(), correlated_columns.size());
  }
  auto& cte_corr_cols =
    downCast<LogicalCTE>(*rec_cte->second).correlated_columns;
  if (cteref.correlated_columns > cte_corr_cols.size() ||
      cteref.correlated_columns > cteref.chunk_types.size()) {
    throw InternalException(
      "Correlated CTE reference has inconsistent column counts (CTE index: "
      "%llu, reference "
      "correlated columns: %llu, CTE correlated columns: %llu, reference "
      "columns: %llu)",
      cteref.cte_index.index, cteref.correlated_columns, cte_corr_cols.size(),
      cteref.chunk_types.size());
  }
  // A nested dependent join can request a different order or subset of the
  // CTE's correlated columns. Match their original bindings instead of assuming
  // that both correlated column lists share positions.
  auto cte_ref_offset = cteref.chunk_types.size() - cteref.correlated_columns;
  auto cte_corr_start = cte_corr_cols.size() - cteref.correlated_columns;
  for (idx_t i = 0; i < cteref.correlated_columns; i++) {
    auto correlated_idx =
      GetCorrelatedIndex(cte_corr_cols[cte_corr_start + i].binding);
    if (correlated_idx.IsValid()) {
      positions[correlated_idx.GetIndex()] = cte_ref_offset + i;
    }
  }
  return positions;
}

void FlattenDependentJoins::AddCTERefJoinConditions(
  LogicalComparisonJoin& join, const LogicalCTERef& cteref,
  const std::vector<optional_idx>& positions,
  const std::vector<ColumnBinding>& state) const {
  optional_idx identity;
  auto cte_entry = binder.recursive_ctes.find(cteref.cte_index);
  if (cte_entry != binder.recursive_ctes.end()) {
    auto& columns = downCast<LogicalCTE>(*cte_entry->second).correlated_columns;
    auto key_index = columns.GetRowNumberIndex();
    if (key_index < columns.size()) {
      auto index = GetCorrelatedIndex(columns[key_index].binding);
      if (index.IsValid() && positions[index.GetIndex()].IsValid()) {
        identity = index;
      }
    }
  }
  for (idx_t i = 0; i < positions.size(); i++) {
    // The CTE's row identity determines all its correlation payloads.
    if (!positions[i].IsValid() ||
        (identity.IsValid() && i != identity.GetIndex())) {
      continue;
    }
    JoinCondition cond(
      std::make_unique<BoundColumnRefExpression>(
        correlated_columns[i].type,
        ColumnBinding(cteref.table_index,
                      ProjectionIndex(positions[i].GetIndex()))),
      std::make_unique<BoundColumnRefExpression>(correlated_columns[i].type,
                                                 state[i]),
      ExpressionType::COMPARE_NOT_DISTINCT_FROM);
    join.conditions.push_back(std::move(cond));
  }
}

void FlattenDependentJoins::AddCorrelatedJoinConditions(
  LogicalJoin& join, const std::vector<ColumnBinding>& left_state,
  const std::vector<ColumnBinding>& right_state) const {
  for (idx_t i = 0; i < correlated_columns.size(); i++) {
    auto left = std::make_unique<BoundColumnRefExpression>(
      correlated_columns[i].type, left_state[i]);
    auto right = std::make_unique<BoundColumnRefExpression>(
      correlated_columns[i].type, right_state[i]);

    if (join.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
        join.type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
      auto& comp_join = downCast<LogicalComparisonJoin>(join);
      JoinCondition cond(std::move(left), std::move(right),
                         ExpressionType::COMPARE_NOT_DISTINCT_FROM);
      comp_join.conditions.push_back(std::move(cond));
    } else {
      auto& logical_any_join = downCast<LogicalAnyJoin>(join);
      auto comparison = BoundComparisonExpression::Create(
        ExpressionType::COMPARE_NOT_DISTINCT_FROM, std::move(left),
        std::move(right));
      auto conjunction = std::make_unique<BoundConjunctionExpression>(
        ExpressionType::CONJUNCTION_AND, std::move(comparison),
        std::move(logical_any_join.condition));
      logical_any_join.condition = std::move(conjunction);
    }
  }
}

std::unique_ptr<LogicalCTERef> FlattenDependentJoins::CreateDomainScan() const {
  std::vector<LogicalType> types;
  std::vector<Identifier> names;
  types.reserve(correlated_columns.size());
  names.reserve(correlated_columns.size());
  for (auto& column : correlated_columns) {
    types.push_back(column.type);
    names.push_back(column.name);
  }
  return std::make_unique<LogicalCTERef>(binder.GenerateTableIndex(),
                                         domain_index, std::move(types),
                                         std::move(names));
}

std::vector<ColumnBinding> FlattenDependentJoins::CreateDomainCrossProduct(
  std::unique_ptr<LogicalOperator>& plan,
  std::unique_ptr<LogicalCTERef> domain_scan) const {
  auto state = CreateContiguousState(
    ColumnBinding(domain_scan->table_index, ProjectionIndex(0)));
  auto cross_product =
    LogicalCrossProduct::Create(std::move(plan), std::move(domain_scan));
  if (cross_product->type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
    auto bindings = cross_product->GetColumnBindings();
    state.assign(bindings.begin(),
                 bindings.begin() +
                   NumericCast<std::vector<ColumnBinding>::difference_type>(
                     correlated_columns.size()));
  }
  plan = std::move(cross_product);
  return state;
}

static bool IsJoinWithProjectionMap(LogicalOperatorType type) {
  switch (type) {
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      return true;
    default:
      return false;
  }
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::AttachDomainToIndependentJoinLeft(
  std::unique_ptr<LogicalOperator>& plan) {
  auto& join = downCast<LogicalJoin>(*plan);
  auto& left = plan->children[0];
  auto original_left_output = ColumnBindingLayout(left->GetColumnBindings());
  auto projected_left_bindings =
    original_left_output.ProjectBindings(join.left_projection_map);
  auto old_left_bindings = left->GetColumnBindings();
  auto result = DecorrelateIndependentSubtree(left);
  ColumnBindingRewrite::ApplyToChild(plan, 0, std::move(old_left_bindings),
                                     result.replacement_graph);
  for (auto& binding : projected_left_bindings) {
    binding = result.replacement_graph.Resolve(binding);
  }

  auto left_state = CreateDomainCrossProduct(left, CreateDomainScan());

  auto attached_output = ColumnBindingLayout(left->GetColumnBindings());
  projected_left_bindings.insert(projected_left_bindings.end(),
                                 left_state.begin(), left_state.end());
  auto& rewritten_join = downCast<LogicalJoin>(*plan);
  rewritten_join.left_projection_map =
    attached_output.HasSameLayout(projected_left_bindings)
      ? std::vector<ProjectionIndex>()
      : attached_output.CreateProjectionMap(projected_left_bindings);
  result.bindings = std::move(left_state);
  return result;
}

LogicalProjection& FlattenDependentJoins::ProjectLeft(
  LogicalDependentJoin& op, UnnestingState& outer_state) {
  const auto old_left_bindings = op.children[0]->GetColumnBindings();
  auto projection = LogicalProjection::CreateIdentity(
    binder.GenerateTableIndex(), std::move(op.children[0]));
  BindingReplacementGraph replacements;
  for (idx_t i = 0; i < old_left_bindings.size(); i++) {
    replacements.Add(
      old_left_bindings[i],
      ColumnBinding(projection->table_index, ProjectionIndex(i)));
  }
  // The projection preserves the left layout, so positional projection maps
  // remain valid. Only the join's own bindings move: the projection input keeps
  // the original bindings so the deferred rewrite still finds them.
  ColumnBindingRewrite::ApplyToOperatorBindings(op, replacements);
  for (auto& binding : outer_state.bindings) {
    binding = replacements.Resolve(binding);
  }
  outer_state.replacement_graph.Merge(replacements);
  auto& result = *projection;
  op.children[0] = std::move(projection);
  return result;
}

namespace {

class OuterFieldReads : public LogicalOperatorVisitor {
 public:
  using FindColumn = absl::FunctionRef<optional_idx(const ColumnBinding&)>;

  OuterFieldReads(idx_t column_count, FindColumn find_column)
    : fields(column_count),
      reads_whole(column_count),
      find_column(find_column) {}

  void VisitOperator(LogicalOperator& op) override {
    if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
      for (auto& column :
           downCast<LogicalDependentJoin>(op).correlated_columns) {
        if (const auto index = find_column(column.binding); index.IsValid()) {
          reads_whole[index.GetIndex()] = true;
        }
      }
    } else if (op.type == LogicalOperatorType::LOGICAL_CTE_REF &&
               downCast<LogicalCTERef>(op).correlated_columns > 0) {
      absl::c_fill(reads_whole, true);
    }
    LogicalOperatorVisitor::VisitOperator(op);
  }

  void VisitExpression(std::unique_ptr<Expression>* expression) override {
    if ((*expression)->HasSubquery()) {
      absl::c_fill(reads_whole, true);
      return;
    }
    std::vector<StructExtractPathEntry> path;
    auto& source = PeelStructExtractPath(**expression, path);
    if (source.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      ExpressionIterator::EnumerateChildren(
        **expression,
        [&](std::unique_ptr<Expression>& child) { VisitExpression(&child); });
      return;
    }
    auto& column = downCast<BoundColumnRefExpression>(source);
    const auto index =
      column.Depth() > 0 ? find_column(column.Binding()) : optional_idx();
    if (!index.IsValid()) {
      return;
    }
    if (path.empty()) {
      reads_whole[index.GetIndex()] = true;
    } else {
      fields[index.GetIndex()].emplace_back(*expression);
    }
  }

  std::vector<std::vector<std::reference_wrapper<std::unique_ptr<Expression>>>>
    fields;
  std::vector<bool> reads_whole;

 private:
  FindColumn find_column;
};

}  // namespace

void FlattenDependentJoins::NarrowStructKeys(LogicalDependentJoin& op,
                                             UnnestingState& outer_state) {
  auto& columns = op.correlated_columns;
  const auto is_struct = [](const CorrelatedColumnInfo& column) {
    return column.type.InternalType() == PhysicalType::STRUCT;
  };
  if (!op.deduplicate || absl::c_none_of(columns, is_struct)) {
    return;
  }
  FlattenDependentJoins aliases(binder, columns, op.deduplicate, op.any_join,
                                this);
  aliases.AddReplacementAliases(outer_state.replacement_graph);
  const auto find_column = [&](const ColumnBinding& binding) {
    return aliases.GetCorrelatedBase(binding)
             ? aliases.GetCorrelatedIndex(binding)
             : optional_idx();
  };
  OuterFieldReads reads(columns.size(), find_column);
  reads.VisitOperator(*op.children[1]);

  const auto left_bindings = op.children[0]->GetColumnBindings();
  std::vector<std::optional<ColumnBinding>> narrowed(columns.size());
  for (idx_t i = 0; i < columns.size(); i++) {
    if (is_struct(columns[i]) && !reads.reads_whole[i] &&
        !reads.fields[i].empty() &&
        absl::c_linear_search(left_bindings, columns[i].binding)) {
      narrowed[i] = columns[i].binding;
    }
  }
  if (absl::c_none_of(narrowed,
                      [](const auto& source) { return source.has_value(); })) {
    return;
  }

  std::vector<std::optional<ColumnBinding>> bases(columns.size());
  for (idx_t i = 0; i < columns.size(); i++) {
    if (const auto base = GetCorrelatedBase(columns[i].binding)) {
      bases[i] = *base;
    }
  }
  auto& projection = ProjectLeft(op, outer_state);
  CorrelatedColumns keys;
  for (idx_t i = 0; i < columns.size(); i++) {
    if (!narrowed[i]) {
      if (bases[i]) {
        correlated_aliases.emplace(columns[i].binding, *bases[i]);
      }
      keys.AddColumnToBack(columns[i]);
      continue;
    }
    const auto first_key = projection.expressions.size();
    for (auto& read : reads.fields[i]) {
      auto& field = read.get();
      auto computed = field->Copy();
      idx_t depth = 0;
      ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
        computed,
        [&](BoundColumnRefExpression& column, std::unique_ptr<Expression>&) {
          depth = std::exchange(column.DepthMutable(), 0);
          column.BindingMutable() = *narrowed[i];
        });
      idx_t key = first_key;
      while (key < projection.expressions.size() &&
             !projection.expressions[key]->Equals(*computed)) {
        key++;
      }
      const ColumnBinding binding(projection.table_index, ProjectionIndex(key));
      auto name = field->GetName();
      const auto type = field->GetReturnType();
      if (key == projection.expressions.size()) {
        projection.expressions.push_back(std::move(computed));
        keys.AddColumnToBack(
          CorrelatedColumnInfo(binding, type, name, columns[i].depth));
      }
      field = std::make_unique<BoundColumnRefExpression>(std::move(name), type,
                                                         binding, depth);
    }
  }
  columns = std::move(keys);
}

void FlattenDependentJoins::KeyByRepresentation(LogicalDependentJoin& op,
                                                UnnestingState& outer_state) {
  auto& columns = op.correlated_columns;
  const auto is_ambiguous = [](const CorrelatedColumnInfo& column) {
    return HasSeveralRepresentations(column.type);
  };
  if (!op.deduplicate || absl::c_none_of(columns, is_ambiguous)) {
    return;
  }
  FlattenDependentJoins aliases(binder, columns, op.deduplicate, op.any_join,
                                this);
  aliases.AddReplacementAliases(outer_state.replacement_graph);
  const auto is_outer = [&](const ColumnBinding& binding) {
    return aliases.GetCorrelatedBase(binding) &&
           is_ambiguous(
             columns[aliases.GetCorrelatedIndex(binding).GetIndex()]);
  };
  if (!TellsEqualValuesApart(is_outer, *op.children[1], op.condition.get())) {
    return;
  }
  const auto left_bindings = op.children[0]->GetColumnBindings();
  std::vector<ColumnBinding> sources;
  std::vector<std::optional<ColumnBinding>> bases;
  for (auto& column : columns) {
    if (is_ambiguous(column) &&
        !absl::c_linear_search(left_bindings, column.binding)) {
      return;
    }
    sources.push_back(column.binding);
    const auto base = GetCorrelatedBase(column.binding);
    bases.push_back(base ? std::optional(*base) : std::nullopt);
  }
  auto& projection = ProjectLeft(op, outer_state);
  const auto add_key = [&](std::unique_ptr<Expression> representation,
                           idx_t depth) {
    const auto type = representation->GetReturnType();
    const ColumnBinding binding(
      projection.table_index,
      ColumnBinding::PushExpression(projection.expressions,
                                    std::move(representation)));
    columns.AddColumnToBack(
      CorrelatedColumnInfo(binding, type, "representation", depth));
  };
  const auto call = [&](const Identifier& function,
                        std::unique_ptr<Expression> value) {
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(std::move(value));
    return BindBuiltinScalarFunction(binder.context, function,
                                     std::move(arguments));
  };
  for (idx_t i = 0; i < sources.size(); i++) {
    if (bases[i]) {
      correlated_aliases.emplace(columns[i].binding, *bases[i]);
    }
    if (!is_ambiguous(columns[i])) {
      continue;
    }
    const auto type = columns[i].type;
    const auto depth = columns[i].depth;
    auto value = std::make_unique<BoundColumnRefExpression>(type, sources[i]);
    if (type.id() == LogicalTypeId::INTERVAL) {
      add_key(call(IntervalPartsFun::Name, std::move(value)), depth);
      continue;
    }
    if (type.id() == LogicalTypeId::VARIANT) {
      add_key(call("variant_typeof", value->Copy()), depth);
    }
    add_key(BoundCastExpression::AddCastToType(binder.context, std::move(value),
                                               LogicalType::VARCHAR),
            depth);
  }
}

void FlattenDependentJoins::MaterializeCorrelatedAggregateRewrites(
  LogicalDependentJoin& op, UnnestingState& outer_state) {
  bool requires_materialization = false;
  for (auto& col : op.correlated_columns) {
    if (replacement_map.find(col.binding) != replacement_map.end()) {
      requires_materialization = true;
      break;
    }
  }
  if (!requires_materialization) {
    return;
  }
  // A correlation key only obtains its empty-group value through the deferred
  // aggregate rewrite, but domain keys must stay plain columns. Materialize the
  // left output in a projection so the key references a column whose projection
  // expression receives the rewrite instead.
  ProjectLeft(op, outer_state);
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::FinalizeDependentJoin(
  std::unique_ptr<LogicalOperator>& plan, UnnestingState outer_state,
  const UnnestingState& right_state, DependentJoinOutput output,
  TableIndex child_domain_index) {
  auto& op = downCast<LogicalDependentJoin>(*plan);
  MaterializeCorrelatedAggregateRewrites(op, outer_state);
  RewriteCorrelatedBindings(op, outer_state.bindings);

  std::vector<std::unique_ptr<Expression>> domain_columns;
  std::vector<LogicalType> mark_types;
  for (idx_t i = 0; i < op.correlated_columns.size(); i++) {
    auto& col = op.correlated_columns[i];
    domain_columns.push_back(
      std::make_unique<BoundColumnRefExpression>(col.type, col.binding));
  }
  outer_state.replacement_graph.Merge(right_state.replacement_graph);
  for (auto& binding : output.left_payload) {
    binding = outer_state.replacement_graph.Resolve(binding);
  }
  for (auto& binding : output.right_payload) {
    binding = outer_state.replacement_graph.Resolve(binding);
  }
  // Correlated aggregate rewrites reference marker columns that must survive
  // the projection maps below
  auto keep_rewrite_inputs = [&](std::vector<ColumnBinding>& payload) {
    for (idx_t i = 0, count = payload.size(); i < count; i++) {
      auto entry = replacement_map.find(payload[i]);
      if (entry == replacement_map.end()) {
        continue;
      }
      for (auto& extra : {entry->second.marker, entry->second.empty_result}) {
        auto resolved = outer_state.replacement_graph.Resolve(extra);
        if (!absl::c_linear_search(payload, resolved)) {
          payload.push_back(resolved);
        }
      }
    }
  };
  keep_rewrite_inputs(output.left_payload);
  keep_rewrite_inputs(output.right_payload);
  for (auto& binding : outer_state.bindings) {
    binding = outer_state.replacement_graph.Resolve(binding);
  }

  auto left_output = ColumnBindingLayout(op.children[0]->GetColumnBindings(),
                                         "decorrelated dependent join left");
  auto right_output = ColumnBindingLayout(op.children[1]->GetColumnBindings(),
                                          "decorrelated dependent join right");
  auto left_selected = std::move(output.left_payload);
  auto right_selected = std::move(output.right_payload);
  for (auto& binding : outer_state.bindings) {
    auto in_left = left_output.positions.count(binding) > 0;
    auto in_right = right_output.positions.count(binding) > 0;
    if (in_left == in_right) {
      throw InternalException(
        "Dependent-join state binding %s must be owned by exactly one input",
        binding.ToString());
    }
    if (in_left) {
      if (op.join_type == JoinType::RIGHT_SEMI ||
          op.join_type == JoinType::RIGHT_ANTI) {
        throw InternalException(
          "Dependent-join state is not emitted by the right-only join output");
      }
      if (!absl::c_linear_search(left_selected, binding)) {
        left_selected.push_back(binding);
      }
    } else {
      if (op.join_type == JoinType::SEMI || op.join_type == JoinType::ANTI ||
          op.join_type == JoinType::MARK) {
        throw InternalException(
          "Dependent-join state is not emitted by the left-only join output");
      }
      if (!absl::c_linear_search(right_selected, binding)) {
        right_selected.push_back(binding);
      }
    }
  }
  if (!left_selected.empty()) {
    // Payload and correlation state are binding-addressed here. If the complete
    // child output is selected, keep its physical order and let positional
    // consumers establish their own projection maps.
    op.left_projection_map = left_output.HasSameBindings(left_selected)
                               ? std::vector<ProjectionIndex>()
                               : left_output.CreateProjectionMap(left_selected);
  }
  if (!right_selected.empty()) {
    op.right_projection_map =
      right_output.HasSameBindings(right_selected)
        ? std::vector<ProjectionIndex>()
        : right_output.CreateProjectionMap(right_selected);
  }

  std::vector<JoinCondition> conditions;
  CreateDomainConditions(conditions, op.correlated_columns,
                         right_state.bindings, op.deduplicate);
  for (auto& condition : conditions) {
    mark_types.push_back(condition.GetLHS().GetReturnType());
  }
  if (op.condition) {
    if (op.any_join) {
      D_ASSERT(BoundComparisonExpression::IsComparison(*op.condition));
      auto comparison_type = op.condition->GetExpressionType();
      auto& comparison = downCast<BoundFunctionExpression>(*op.condition);
      conditions.emplace_back(
        std::move(BoundComparisonExpression::LeftMutable(comparison)),
        std::move(BoundComparisonExpression::RightMutable(comparison)),
        comparison_type);
    } else {
      LogicalComparisonJoin::ExtractJoinConditions(
        binder.context, op.join_type, JoinRefType::REGULAR, op.children[0],
        op.children[1], std::move(op.condition), conditions);
    }
    op.condition.reset();
  }

  op.conditions = std::move(conditions);
  op.mark_types = std::move(mark_types);
  op.domain_index = child_domain_index;
  op.domain_columns = std::move(domain_columns);
  op.correlated_columns.clear();
  return outer_state;
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::PushDownSingleCorrelatedChild(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state, bool correlated_left) {
  idx_t correlated_idx = correlated_left ? 0 : 1;
  idx_t independent_idx = correlated_left ? 1 : 0;
  auto old_correlated_bindings =
    plan->children[correlated_idx]->GetColumnBindings();
  auto result = PushDownCorrelatedNode(plan->children[correlated_idx],
                                       propagate_null_values, std::move(state));
  ColumnBindingRewrite::ApplyToChild(plan, correlated_idx,
                                     std::move(old_correlated_bindings),
                                     result.replacement_graph);
  RewriteCorrelatedBindings(*plan, result.bindings);
  if (IsJoinWithProjectionMap(plan->type)) {
    auto& join = downCast<LogicalJoin>(*plan);
    if (correlated_left) {
      AppendStateToProjectionMap(
        join.left_projection_map,
        ColumnBindingLayout(plan->children[0]->GetColumnBindings()),
        result.bindings);
    } else {
      AppendStateToProjectionMap(
        join.right_projection_map,
        ColumnBindingLayout(plan->children[1]->GetColumnBindings()),
        result.bindings);
    }
  }
  auto old_independent_bindings =
    plan->children[independent_idx]->GetColumnBindings();
  auto independent_state =
    DecorrelateIndependentSubtree(plan->children[independent_idx]);
  ColumnBindingRewrite::ApplyToChild(plan, independent_idx,
                                     std::move(old_independent_bindings),
                                     independent_state.replacement_graph);
  result.replacement_graph.Merge(independent_state.replacement_graph);
  return result;
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::PushDownCorrelatedNode(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values) {
  auto state = PushDownCorrelatedNode(plan, propagate_null_values, {});
  if (!replacement_map.empty()) {
    RewriteCorrelatedAggregates::Rewrite(*plan, replacement_map);
  }
  if (!parent) {
    LogicalPlanVerifier::Verify(*plan);
  }
  return state;
}

void FlattenDependentJoins::AppendCorrelatedColumns(
  std::vector<std::unique_ptr<Expression>>& expressions,
  const std::vector<ColumnBinding>& state, bool include_names) const {
  for (idx_t i = 0; i < correlated_columns.size(); i++) {
    auto& col = correlated_columns[i];
    if (include_names) {
      expressions.push_back(std::make_unique<BoundColumnRefExpression>(
        col.name, col.type, state[i]));
    } else {
      expressions.push_back(
        std::make_unique<BoundColumnRefExpression>(col.type, state[i]));
    }
  }
}

void FlattenDependentJoins::AddDomainColumnsToGroup(
  LogicalAggregate& aggr, const std::vector<ColumnBinding>& state) const {
  auto key_count = deduplicate ? correlated_columns.size() : 1;
  for (idx_t i = 0; i < key_count; i++) {
    auto& col = correlated_columns[GetDomainKeyIndex(i)];
    auto colref = std::make_unique<BoundColumnRefExpression>(
      col.name, col.type, state[GetDomainKeyIndex(i)]);
    auto new_group_index =
      ColumnBinding::PushExpression(aggr.groups, std::move(colref));
    for (auto& set : aggr.grouping_sets) {
      set.insert(new_group_index);
    }
  }
}

void FlattenDependentJoins::AddCorrelatedFirstAggregates(
  LogicalAggregate& aggr, const std::vector<ColumnBinding>& state) const {
  for (idx_t i = 0; i < correlated_columns.size(); i++) {
    auto& col = correlated_columns[i];
    auto colref =
      std::make_unique<BoundColumnRefExpression>(col.name, col.type, state[i]);
    std::vector<std::unique_ptr<Expression>> aggr_children;
    aggr_children.push_back(std::move(colref));

    auto first_aggregate =
      GetBuiltinAggregateFunction(binder.context, FirstFun::Name, {col.type});
    FunctionBinder function_binder(binder.context);
    auto first_fun = function_binder.BindAggregateFunction(
      first_aggregate, std::move(aggr_children), nullptr,
      AggregateType::NON_DISTINCT);
    aggr.expressions.push_back(std::move(first_fun));
  }
}

static bool ExpressionCanThrowOnNullInput(
  ClientContext& context, const Expression& expr,
  const std::function<bool(const BoundColumnRefExpression&)>&
    column_becomes_null) {
  bool can_throw = false;
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    if (can_throw || !child.CanThrow()) {
      return;
    }
    // CanThrow is conservative for foldable children such as implicit constant
    // casts.
    Value constant_value;
    if (child.IsConsistent() && child.IsFoldable() &&
        ExpressionExecutor::TryEvaluateFoldable(context, child,
                                                constant_value)) {
      return;
    }
    if (!ExpressionBecomesNull(child, column_becomes_null) ||
        ExpressionCanThrowOnNullInput(context, child, column_becomes_null)) {
      // Independent children are evaluated before the parent can propagate
      // NULL.
      can_throw = true;
    }
  });
  return can_throw;
}

static std::function<bool(const BoundColumnRefExpression&)> ReadsOutputOf(
  LogicalOperator& input) {
  const auto output = input.GetColumnBindings();
  return [columns = column_binding_set_t(output.begin(), output.end())](
           const BoundColumnRefExpression& column) {
    return column.Depth() == 0 && columns.contains(column.Binding());
  };
}

//! Whether every expression of the operator is NULL for an input row whose
//! columns are all NULL, without side effects. Such an expression is not
//! volatile, NULL when the columns of the child are, and unable to throw on
//! that input
static bool ExpressionsBecomeNull(ClientContext& context, LogicalOperator& op,
                                  LogicalOperator& null_input) {
  const auto becomes_null = ReadsOutputOf(null_input);
  const auto is_input = ReadsOutputOf(*op.children[0]);
  return absl::c_all_of(
    op.expressions, [&](const std::unique_ptr<Expression>& expr) {
      return !expr->IsVolatile() &&
             ExpressionBecomesNull(*expr, becomes_null) &&
             !ExpressionCanThrowOnNullInput(context, *expr, is_input);
    });
}

static bool ComparisonBecomesNull(
  const JoinCondition& condition, const Expression& side,
  const std::function<bool(const BoundColumnRefExpression&)>& becomes_null) {
  return condition.IsComparison() &&
         condition.GetComparisonType() !=
           ExpressionType::COMPARE_DISTINCT_FROM &&
         condition.GetComparisonType() !=
           ExpressionType::COMPARE_NOT_DISTINCT_FROM &&
         ExpressionBecomesNull(side, becomes_null);
}

static bool JoinRejectsNullRows(LogicalOperator& op) {
  auto& join = downCast<LogicalComparisonJoin>(op);
  return join.join_type == JoinType::INNER &&
         absl::c_any_of(
           join.conditions,
           [reads =
              ReadsOutputOf(*op.children[0])](const JoinCondition& condition) {
             return ComparisonBecomesNull(condition, condition.GetLHS(), reads);
           }) &&
         absl::c_any_of(
           join.conditions, [reads = ReadsOutputOf(*op.children[1])](
                              const JoinCondition& condition) {
             return ComparisonBecomesNull(condition, condition.GetRHS(), reads);
           });
}

static bool FilterRejectsNullRows(LogicalOperator& filter) {
  auto& product = *filter.children[0];
  return product.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT &&
         absl::c_all_of(product.children, [&](const auto& child) {
           return absl::c_any_of(
             filter.expressions,
             [reads = ReadsOutputOf(*child)](const auto& expr) {
               return ExpressionBecomesNull(*expr, reads);
             });
         });
}

optional_idx FlattenDependentJoins::FindSideOfOneRow(
  const LogicalOperator& op) const {
  if (op.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
    return {};
  }
  for (idx_t side = 0; side < 2; side++) {
    if (!RequiresDomain(*op.children[side]) &&
        PlanReturnsExactlyOneRow(*op.children[side])) {
      return side;
    }
  }
  return {};
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::PushDownProjection(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  std::reference_wrapper<LogicalOperator> null_input = *plan->children[0];
  for (auto side = FindSideOfOneRow(null_input); side.IsValid();
       side = FindSideOfOneRow(null_input)) {
    null_rejecting_products.push_back(null_input);
    null_input = *null_input.get().children[1 - side.GetIndex()];
  }
  propagate_null_values =
    propagate_null_values &&
    ExpressionsBecomeNull(binder.context, *plan, null_input);
  propagate_null_values &=
    plan->children[0]->type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN;
  auto result = PushDownChild(plan, propagate_null_values, std::move(state));
  AppendCorrelatedColumns(plan->expressions, result.bindings, true);
  auto& proj = downCast<LogicalProjection>(*plan);
  auto correlated_offset = plan->expressions.size() - correlated_columns.size();
  if (!parent) {
    LogicalPlanVerifier::Verify(*plan);
  }
  result.bindings = CreateContiguousState(
    ColumnBinding(proj.table_index, ProjectionIndex(correlated_offset)));
  return result;
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::PushDownAggregate(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  auto& aggr = downCast<LogicalAggregate>(*plan);
  for (auto& expr : plan->expressions) {
    auto& aggr_expr = downCast<BoundAggregateExpression>(*expr);
    propagate_null_values &=
      !aggr_expr.IsVolatile() && aggr_expr.IsNullWithoutRows();
  }
  // the aggregate observes child row presence through groups, grouping sets and
  // GROUPING()
  const bool is_distinct =
    propagate_null_values && aggr.expressions.empty() &&
    absl::c_all_of(aggr.groups, [](const std::unique_ptr<Expression>& group) {
      return group->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
             downCast<BoundColumnRefExpression>(*group).Depth() == 0;
    });
  const bool skips_null_rows =
    (aggr.groups.empty() || is_distinct) && aggr.grouping_sets.size() <= 1 &&
    aggr.grouping_functions.empty() &&
    ExpressionsBecomeNull(binder.context, *plan, *plan->children[0]);
  auto result = PushDownChild(plan, skips_null_rows, std::move(state));

  TableIndex domain_table_index;
  idx_t domain_column_offset;
  auto new_group_count = deduplicate ? correlated_columns.size() : 1;
  AddDomainColumnsToGroup(aggr, result.bindings);
  if (!deduplicate) {
    domain_table_index = aggr.aggregate_index;
    domain_column_offset = aggr.expressions.size();
    AddCorrelatedFirstAggregates(aggr, result.bindings);
  } else {
    domain_table_index = aggr.group_index;
    domain_column_offset = aggr.groups.size() - correlated_columns.size();
  }
  idx_t empty_set_count = 0;
  if (aggr.grouping_sets.empty()) {
    empty_set_count = aggr.groups.size() == new_group_count ? 1 : 0;
  } else {
    for (auto& grouping_set : aggr.grouping_sets) {
      if (grouping_set.size() == new_group_count) {
        empty_set_count++;
      }
    }
  }
  if (empty_set_count == 0) {
    result.bindings = CreateContiguousState(
      ColumnBinding(domain_table_index, ProjectionIndex(domain_column_offset)));
    return result;
  }

  // dropping missing keys is only equivalent when the single recovered row
  // would be all-NULL: repeated empty sets need one row per set and GROUPING()
  // outputs are non-NULL constants
  auto drop_missing_keys = !any_join && propagate_null_values &&
                           empty_set_count == 1 &&
                           aggr.grouping_functions.empty();
  auto join_type = drop_missing_keys ? JoinType::INNER : JoinType::LEFT;

  std::unique_ptr<LogicalComparisonJoin> join =
    std::make_unique<LogicalComparisonJoin>(join_type);
  auto domain_scan = CreateDomainScan();
  auto left_index = domain_scan->table_index;
  join->children.push_back(std::move(domain_scan));
  join->children.push_back(std::move(plan));
  for (idx_t i = 0; i < new_group_count; i++) {
    auto& col = correlated_columns[GetDomainKeyIndex(i)];
    JoinCondition cond(
      std::make_unique<BoundColumnRefExpression>(
        col.name, col.type, ColumnBinding(left_index, ProjectionIndex(i))),
      std::make_unique<BoundColumnRefExpression>(
        col.type, ColumnBinding(domain_table_index,
                                ProjectionIndex(domain_column_offset + i))),
      ExpressionType::COMPARE_NOT_DISTINCT_FROM);
    join->conditions.push_back(std::move(cond));
  }
  std::vector<ColumnBinding> special_handling_bindings;
  std::vector<std::unique_ptr<Expression>> empty_aggregates;
  std::vector<LogicalType> special_handling_types;
  for (idx_t i = 0, aggregate_count = aggr.expressions.size();
       i < aggregate_count; i++) {
    D_ASSERT(aggr.expressions[i]->GetExpressionClass() ==
             ExpressionClass::BOUND_AGGREGATE);
    auto& bound_func =
      downCast<BoundAggregateExpression>(*aggr.expressions[i]).Function();
    if (bound_func.GetNullHandling() ==
        FunctionNullHandling::SPECIAL_HANDLING) {
      special_handling_bindings.emplace_back(aggr.aggregate_index,
                                             ProjectionIndex(i));
      special_handling_types.push_back(aggr.expressions[i]->GetReturnType());
      empty_aggregates.push_back(aggr.expressions[i]->Copy());
    }
  }
  // recovered rows belong to an originally empty grouping set: substitute
  // empty-input aggregate values and GROUPING() masks, and emit one recovered
  // row per empty grouping set
  auto grouping_count = aggr.grouping_functions.size();
  bool needs_empty_results = !empty_aggregates.empty() || grouping_count > 0;
  bool needs_multiplier = empty_set_count > 1;
  ColumnBinding marker_binding;
  if (needs_empty_results || needs_multiplier) {
    // recovered rows are detected by a NULL marker: count(*) is non-NULL for
    // every aggregate row
    auto marker_index = ProjectionIndex(aggr.expressions.size());
    FunctionBinder function_binder(binder.context);
    aggr.expressions.push_back(function_binder.BindAggregateFunction(
      GetBuiltinAggregateFunction(binder.context, CountStarFun::Name, {}), {},
      nullptr, AggregateType::NON_DISTINCT));
    marker_binding = ColumnBinding(aggr.aggregate_index, marker_index);
  }
  std::unique_ptr<LogicalOperator> empty_results;
  if (needs_empty_results) {
    auto special_count = empty_aggregates.size();
    std::unique_ptr<LogicalOperator> empty_child;
    TableIndex empty_aggregate_index;
    if (!empty_aggregates.empty()) {
      aggr.children[0]->ResolveOperatorTypes();
      auto child_bindings = aggr.children[0]->GetColumnBindings();
      auto empty_input_bindings = LogicalOperator::GenerateColumnBindings(
        binder.GenerateTableIndex(), child_bindings.size());
      auto empty_input = std::make_unique<LogicalEmptyResult>(
        aggr.children[0]->types, empty_input_bindings);
      empty_aggregate_index = binder.GenerateTableIndex();
      auto aggregate = std::make_unique<LogicalAggregate>(
        binder.GenerateTableIndex(), empty_aggregate_index,
        std::move(empty_aggregates));
      ColumnBindingReplacer replacer;
      replacer.AddReplacements(child_bindings, empty_input_bindings);
      replacer.VisitOperatorBindings(*aggregate);
      aggregate->children.push_back(std::move(empty_input));
      empty_child = std::move(aggregate);
    } else {
      empty_child =
        std::make_unique<LogicalDummyScan>(binder.GenerateTableIndex());
    }
    std::vector<ColumnBinding> empty_result_bindings;
    if (grouping_count == 0) {
      for (idx_t i = 0; i < special_count; i++) {
        empty_result_bindings.emplace_back(empty_aggregate_index,
                                           ProjectionIndex(i));
      }
      empty_results = std::move(empty_child);
    } else {
      // project the empty-input aggregate values plus the GROUPING() masks of
      // an empty grouping set
      std::vector<std::unique_ptr<Expression>> empty_exprs;
      for (idx_t i = 0; i < special_count; i++) {
        empty_exprs.push_back(std::make_unique<BoundColumnRefExpression>(
          special_handling_types[i],
          ColumnBinding(empty_aggregate_index, ProjectionIndex(i))));
      }
      for (auto& grouping_function : aggr.grouping_functions) {
        int64_t grouping_value = 0;
        for (idx_t i = 0; i < grouping_function.size(); i++) {
          // no column of an empty grouping set is grouped
          grouping_value += 1LL << (grouping_function.size() - (i + 1));
        }
        empty_exprs.push_back(std::make_unique<BoundConstantExpression>(
          Value::BIGINT(grouping_value)));
      }
      auto empty_projection_index = binder.GenerateTableIndex();
      auto empty_projection = std::make_unique<LogicalProjection>(
        empty_projection_index, std::move(empty_exprs));
      empty_projection->children.push_back(std::move(empty_child));
      empty_results = std::move(empty_projection);
      for (idx_t i = 0; i < special_count + grouping_count; i++) {
        empty_result_bindings.emplace_back(empty_projection_index,
                                           ProjectionIndex(i));
      }
    }
    for (idx_t i = 0; i < special_count; i++) {
      replacement_map[special_handling_bindings[i]] = {
        marker_binding, empty_result_bindings[i]};
    }
    for (idx_t i = 0; i < grouping_count; i++) {
      replacement_map[ColumnBinding(aggr.groupings_index, ProjectionIndex(i))] =
        {marker_binding, empty_result_bindings[special_count + i]};
    }
  }
  plan = std::move(join);
  if (empty_results) {
    // The RHS always produces one row, making this equivalent to a cross
    // product. Keep it non-reorderable because projection maps depend on the
    // output order.
    auto cross_product =
      std::make_unique<LogicalComparisonJoin>(JoinType::LEFT);
    cross_product->children.push_back(std::move(plan));
    cross_product->children.push_back(std::move(empty_results));
    plan = std::move(cross_product);
  }
  if (needs_multiplier) {
    // repeat recovered rows once per empty grouping set: the all-NULL rows
    // match every multiplier row, aggregate rows match none and are
    // null-extended exactly once
    auto multiplier_index = binder.GenerateTableIndex();
    std::vector<LogicalType> multiplier_types{LogicalType::BIGINT};
    std::vector<std::vector<std::unique_ptr<Expression>>> multiplier_rows;
    for (idx_t i = 0; i < empty_set_count; i++) {
      std::vector<std::unique_ptr<Expression>> multiplier_row;
      multiplier_row.push_back(
        std::make_unique<BoundConstantExpression>(Value(LogicalType::BIGINT)));
      multiplier_rows.push_back(std::move(multiplier_row));
    }
    auto multiplier = std::make_unique<LogicalExpressionGet>(
      multiplier_index, std::move(multiplier_types),
      std::move(multiplier_rows));
    multiplier->children.push_back(
      std::make_unique<LogicalDummyScan>(binder.GenerateTableIndex()));
    auto multiplier_join =
      std::make_unique<LogicalComparisonJoin>(JoinType::LEFT);
    JoinCondition multiplier_condition(
      std::make_unique<BoundColumnRefExpression>(LogicalType::BIGINT,
                                                 marker_binding),
      std::make_unique<BoundColumnRefExpression>(
        LogicalType::BIGINT,
        ColumnBinding(multiplier_index, ProjectionIndex(0))),
      ExpressionType::COMPARE_NOT_DISTINCT_FROM);
    multiplier_join->conditions.push_back(std::move(multiplier_condition));
    multiplier_join->children.push_back(std::move(plan));
    multiplier_join->children.push_back(std::move(multiplier));
    plan = std::move(multiplier_join);
  }
  result.bindings =
    CreateContiguousState(ColumnBinding(left_index, ProjectionIndex(0)));
  return result;
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::PushDownCrossProduct(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  if (!RequiresDomain(*plan->children[1])) {
    return PushDownSingleCorrelatedChild(plan, propagate_null_values,
                                         std::move(state), true);
  }
  if (!RequiresDomain(*plan->children[0])) {
    return PushDownSingleCorrelatedChild(plan, propagate_null_values,
                                         std::move(state), false);
  }

  auto join = std::make_unique<LogicalComparisonJoin>(JoinType::INNER);
  auto right_state =
    PushDownCorrelatedNode(plan->children[1], propagate_null_values, state);
  auto left_state = PushDownCorrelatedNode(
    plan->children[0], propagate_null_values, right_state.bindings);
  AddCorrelatedJoinConditions(*join, left_state.bindings, right_state.bindings);
  left_state.replacement_graph.Merge(right_state.replacement_graph);
  join->children.push_back(std::move(plan->children[0]));
  join->children.push_back(std::move(plan->children[1]));
  plan = std::move(join);
  return left_state;
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::PushDownFullOuterJoin(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  auto& join = downCast<LogicalJoin>(*plan);
  auto left_payload =
    ColumnBindingLayout(plan->children[0]->GetColumnBindings())
      .ProjectBindings(join.left_projection_map);
  auto right_payload =
    ColumnBindingLayout(plan->children[1]->GetColumnBindings())
      .ProjectBindings(join.right_projection_map);

  auto left_state =
    PushDownChild(plan, propagate_null_values, std::move(state), false, 0);
  auto right_state =
    PushDownChild(plan, propagate_null_values, left_state.bindings, false, 1);

  AddCorrelatedJoinConditions(downCast<LogicalJoin>(*plan), left_state.bindings,
                              right_state.bindings);
  RewriteCorrelatedBindings(*plan, right_state.bindings);

  for (auto& binding : left_payload) {
    binding = left_state.replacement_graph.Resolve(binding);
  }
  for (auto& binding : right_payload) {
    binding = right_state.replacement_graph.Resolve(binding);
  }
  auto left_output =
    ColumnBindingLayout(plan->children[0]->GetColumnBindings());
  auto right_output =
    ColumnBindingLayout(plan->children[1]->GetColumnBindings());
  auto& rewritten_join = downCast<LogicalJoin>(*plan);
  rewritten_join.left_projection_map =
    left_output.CreateProjectionMap(left_payload);
  rewritten_join.right_projection_map =
    right_output.CreateProjectionMap(right_payload);
  AppendStateToProjectionMap(rewritten_join.left_projection_map, left_output,
                             left_state.bindings);
  AppendStateToProjectionMap(rewritten_join.right_projection_map, right_output,
                             right_state.bindings);
  plan->ResolveOperatorTypes();
  auto join_bindings = plan->GetColumnBindings();
  auto join_types = plan->types;
  D_ASSERT(join_bindings.size() == join_types.size());
  auto join_output = ColumnBindingLayout(join_bindings);
  auto payload_bindings = left_payload;
  payload_bindings.insert(payload_bindings.end(), right_payload.begin(),
                          right_payload.end());

  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.reserve(payload_bindings.size() + correlated_columns.size());
  for (auto& binding : payload_bindings) {
    auto position = join_output.GetPosition(binding);
    expressions.push_back(std::make_unique<BoundColumnRefExpression>(
      join_types[position], binding));
  }
  for (idx_t i = 0; i < correlated_columns.size(); i++) {
    auto coalesce = std::make_unique<BoundOperatorExpression>(
      ExpressionType::OPERATOR_COALESCE, correlated_columns[i].type);
    coalesce->GetChildrenMutable().push_back(
      std::make_unique<BoundColumnRefExpression>(correlated_columns[i].type,
                                                 left_state.bindings[i]));
    coalesce->GetChildrenMutable().push_back(
      std::make_unique<BoundColumnRefExpression>(correlated_columns[i].type,
                                                 right_state.bindings[i]));
    expressions.push_back(std::move(coalesce));
  }

  auto projection_index = binder.GenerateTableIndex();
  auto projection = std::make_unique<LogicalProjection>(projection_index,
                                                        std::move(expressions));
  projection->children.push_back(std::move(plan));
  auto projection_bindings = projection->GetColumnBindings();
  left_state.replacement_graph.Merge(right_state.replacement_graph);
  for (idx_t i = 0; i < payload_bindings.size(); i++) {
    left_state.replacement_graph.Add(payload_bindings[i],
                                     projection_bindings[i]);
  }
  plan = std::move(projection);
  left_state.bindings = CreateContiguousState(
    ColumnBinding(projection_index, ProjectionIndex(payload_bindings.size())));
  return left_state;
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::PushDownJoin(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  auto join_type = downCast<LogicalJoin>(*plan).join_type;
  D_ASSERT(plan->children.size() == 2);
  bool left_requires_domain =
    RequiresDomain(*plan->children[0]) || JoinOperandRequiresDomain(*plan, 0);
  bool right_requires_domain =
    RequiresDomain(*plan->children[1]) || JoinOperandRequiresDomain(*plan, 1);

  // An ASOF join selects at most one match per left row from its entire right
  // input. If the right input varies per domain, the left input must carry the
  // domain too, so the selection partitions per domain.
  bool selects_over_right =
    plan->type == LogicalOperatorType::LOGICAL_ASOF_JOIN;

  bool can_push_left_only =
    !right_requires_domain &&
    (join_type == JoinType::INNER || join_type == JoinType::LEFT);
  bool can_push_right_only =
    !left_requires_domain && !selects_over_right &&
    (join_type == JoinType::INNER || join_type == JoinType::RIGHT);

  if (can_push_left_only) {
    return PushDownSingleCorrelatedChild(plan, propagate_null_values,
                                         std::move(state), true);
  }
  if (can_push_right_only) {
    return PushDownSingleCorrelatedChild(plan, propagate_null_values,
                                         std::move(state), false);
  }
  if (join_type == JoinType::SEMI || join_type == JoinType::ANTI) {
    if (!left_requires_domain && !right_requires_domain) {
      // The correlation exists only in the predicate. Attach the active domain
      // state to the output side and decorrelate the other side independently.
      auto old_right_bindings = plan->children[1]->GetColumnBindings();
      auto right_state = DecorrelateIndependentSubtree(plan->children[1]);
      ColumnBindingRewrite::ApplyToChild(plan, 1, std::move(old_right_bindings),
                                         right_state.replacement_graph);

      auto left_state = AttachDomainToIndependentJoinLeft(plan);
      RewriteCorrelatedBindings(*plan, left_state.bindings);
      left_state.replacement_graph.Merge(right_state.replacement_graph);
      return left_state;
    }
    if (left_requires_domain && !right_requires_domain) {
      return PushDownSingleCorrelatedChild(plan, propagate_null_values,
                                           std::move(state), true);
    }
    if (!left_requires_domain && right_requires_domain) {
      // The output side is independent, so pair it with the active domain
      // state before applying the SEMI/ANTI predicate.
      auto right_state =
        PushDownChild(plan, propagate_null_values, state, false, 1);
      auto left_state = AttachDomainToIndependentJoinLeft(plan);
      AddCorrelatedJoinConditions(downCast<LogicalJoin>(*plan),
                                  left_state.bindings, right_state.bindings);
      RewriteCorrelatedBindings(*plan, left_state.bindings);
      right_state.replacement_graph.Merge(left_state.replacement_graph);
      right_state.bindings = std::move(left_state.bindings);
      return right_state;
    }
    if (left_requires_domain && right_requires_domain) {
      // SEMI/ANTI only emit the left side. Decorrelate both inputs and join
      // on the state columns, but return the state carried by the output side.
      auto right_state =
        PushDownChild(plan, propagate_null_values, state, false, 1);
      auto left_state = PushDownChild(plan, propagate_null_values,
                                      right_state.bindings, false, 0);
      auto& rewritten_join = downCast<LogicalJoin>(*plan);
      AppendStateToProjectionMap(
        rewritten_join.left_projection_map,
        ColumnBindingLayout(plan->children[0]->GetColumnBindings()),
        left_state.bindings);
      AddCorrelatedJoinConditions(rewritten_join, left_state.bindings,
                                  right_state.bindings);
      RewriteCorrelatedBindings(*plan, left_state.bindings);
      left_state.replacement_graph.Merge(right_state.replacement_graph);
      return left_state;
    }
  }

  if (join_type == JoinType::MARK) {
    if (right_requires_domain) {
      auto right_state =
        PushDownChild(plan, propagate_null_values, state, false, 1);

      auto left_state = PushDownChild(plan, propagate_null_values,
                                      right_state.bindings, false, 0);

      auto& comparison_join = downCast<LogicalComparisonJoin>(*plan);
      AppendStateToProjectionMap(
        comparison_join.left_projection_map,
        ColumnBindingLayout(plan->children[0]->GetColumnBindings()),
        left_state.bindings);
      auto conditions = std::move(comparison_join.conditions);
      comparison_join.conditions.clear();
      AddCorrelatedJoinConditions(comparison_join, left_state.bindings,
                                  right_state.bindings);
      // Keep the correlation keys before the IN predicate for per-group NULL
      // and empty-set handling.
      std::vector<LogicalType> mark_types;
      for (auto& column : correlated_columns) {
        mark_types.push_back(column.type);
      }
      comparison_join.mark_types.insert(comparison_join.mark_types.begin(),
                                        mark_types.begin(), mark_types.end());
      for (auto& condition : conditions) {
        comparison_join.conditions.push_back(std::move(condition));
      }
      RewriteCorrelatedBindings(*plan, left_state.bindings);
      left_state.replacement_graph.Merge(right_state.replacement_graph);
      return left_state;
    }

    auto left_state = PushDownChild(plan, propagate_null_values, state, false);
    AppendStateToProjectionMap(
      downCast<LogicalJoin>(*plan).left_projection_map,
      ColumnBindingLayout(plan->children[0]->GetColumnBindings()),
      left_state.bindings);
    auto old_right_bindings = plan->children[1]->GetColumnBindings();
    auto independent_state = DecorrelateIndependentSubtree(plan->children[1]);
    ColumnBindingRewrite::ApplyToChild(plan, 1, std::move(old_right_bindings),
                                       independent_state.replacement_graph);
    left_state.replacement_graph.Merge(independent_state.replacement_graph);
    RewriteCorrelatedBindings(*plan, left_state.bindings);
    return left_state;
  }

  if (join_type == JoinType::OUTER) {
    return PushDownFullOuterJoin(plan, propagate_null_values, std::move(state));
  }

  if (join_type != JoinType::INNER && join_type != JoinType::LEFT &&
      join_type != JoinType::RIGHT) {
    throw NotImplementedException(
      "Unsupported join type for flattening correlated subquery");
  }

  auto left_state = PushDownChild(plan, propagate_null_values, state, false);

  auto right_state =
    PushDownChild(plan, propagate_null_values, left_state.bindings, false, 1);

  AddCorrelatedJoinConditions(downCast<LogicalJoin>(*plan), left_state.bindings,
                              right_state.bindings);
  RewriteCorrelatedBindings(*plan, right_state.bindings);
  left_state.replacement_graph.Merge(right_state.replacement_graph);

  auto& rewritten_join = downCast<LogicalJoin>(*plan);
  if (rewritten_join.join_type == JoinType::LEFT) {
    AppendStateToProjectionMap(
      rewritten_join.left_projection_map,
      ColumnBindingLayout(plan->children[0]->GetColumnBindings()),
      left_state.bindings);
    return left_state;
  }
  AppendStateToProjectionMap(
    rewritten_join.right_projection_map,
    ColumnBindingLayout(plan->children[1]->GetColumnBindings()),
    right_state.bindings);
  left_state.bindings = right_state.bindings;
  return left_state;
}

static bool BecomesAggregate(const LogicalLimit& limit,
                             const std::vector<BoundOrderByNode>& orders) {
  return orders.size() == 1 &&
         orders[0].null_order == OrderByNullType::NULLS_LAST &&
         limit.offset_val.Type() == LimitNodeType::UNSET &&
         limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE &&
         limit.limit_val.GetConstantValue() < MIN_MAX_N_MAX_VALUE;
}

static bool ReadsText(const Expression& expr) {
  bool reads_text = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& column) {
      reads_text = reads_text ||
                   (column.Depth() == 0 &&
                    !TypeIsConstantSize(column.GetReturnType().InternalType()));
    });
  return reads_text;
}

static bool ReturnsInputs(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE;
  }
  const std::string_view name = downCast<BoundFunctionExpression>(expr)
                                  .Function()
                                  .GetName()
                                  .GetIdentifierName();
  return name == "upper" || name == "lower" || name == "||" || name == "concat";
}

static bool ShortensText(const Expression& expr) {
  if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  return ReturnsInputs(expr) ? ExpressionIterator::AnyChild(expr, ShortensText)
                             : ReadsText(expr);
}

static bool ReadsMoreThanItReturns(const LogicalProjection& projection,
                                   bool becomes_aggregate) {
  column_binding_set_t passed_through;
  idx_t computed_count = 0;
  idx_t computed_width = 0;
  for (auto& expression : projection.expressions) {
    if (expression->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
      passed_through.insert(
        downCast<BoundColumnRefExpression>(*expression).Binding());
    } else {
      const auto type = expression->GetReturnType().InternalType();
      computed_count++;
      computed_width += GetTypeIdSize(type);
    }
  }
  column_binding_set_t read;
  idx_t read_width = 0;
  bool reads_unbounded = false;
  for (auto& expression : projection.expressions) {
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      *expression, [&](const BoundColumnRefExpression& column) {
        if (column.Depth() > 0 || passed_through.contains(column.Binding()) ||
            !read.insert(column.Binding()).second) {
          return;
        }
        const auto type = column.GetReturnType().InternalType();
        reads_unbounded = reads_unbounded || !TypeIsConstantSize(type);
        read_width += GetTypeIdSize(type);
      });
  }
  if (becomes_aggregate) {
    return read.size() > computed_count ||
           absl::c_any_of(projection.expressions,
                          [](const std::unique_ptr<Expression>& expression) {
                            return ShortensText(*expression);
                          });
  }
  return reads_unbounded || read_width > computed_width;
}

bool FlattenDependentJoins::TryLiftProjectionAboveLimit(
  std::unique_ptr<LogicalOperator>& plan) const {
  auto& limited = plan->children[0];
  const bool is_sorted = limited->type == LogicalOperatorType::LOGICAL_ORDER_BY;
  auto& input = is_sorted ? limited->children[0] : limited;
  if (input->type != LogicalOperatorType::LOGICAL_PROJECTION ||
      limited->HasProjectionMap()) {
    return false;
  }
  auto& projection = downCast<LogicalProjection>(*input);
  std::vector<BoundOrderByNode> unsorted;
  auto& orders = is_sorted ? downCast<LogicalOrder>(*limited).orders : unsorted;
  const auto sorts_by_outer_column = [&](const BoundOrderByNode& order) {
    if (order.expression->GetExpressionType() !=
        ExpressionType::BOUND_COLUMN_REF) {
      return true;
    }
    const auto key =
      downCast<BoundColumnRefExpression>(*order.expression).Binding();
    return key.table_index != projection.table_index ||
           IsCorrelated(projection.GetExpression(key));
  };
  const bool runs_once = !RequiresDomain(*projection.children[0]) &&
                         absl::c_none_of(orders, sorts_by_outer_column);
  if (absl::c_any_of(projection.expressions,
                     [](const std::unique_ptr<Expression>& expr) {
                       return expr->CanThrow();
                     }) ||
      (!runs_once && ReadsMoreThanItReturns(
                       projection, BecomesAggregate(
                                     downCast<LogicalLimit>(*plan), orders))) ||
      !projection.TryLiftAboveSort(orders)) {
    return false;
  }
  auto lifted = std::move(input);
  input = std::move(lifted->children[0]);
  lifted->children[0] = std::move(plan);
  plan = std::move(lifted);
  return true;
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::PushDownLimit(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  auto& limit = downCast<LogicalLimit>(*plan);
  switch (limit.limit_val.Type()) {
    case LimitNodeType::CONSTANT_PERCENTAGE:
    case LimitNodeType::EXPRESSION_PERCENTAGE:
      throw ParserException(
        "Limit percent operator not supported in correlated subquery");
    case LimitNodeType::EXPRESSION_VALUE:
      throw ParserException(
        "Non-constant limit not supported in correlated subquery");
    default:
      break;
  }
  switch (limit.offset_val.Type()) {
    case LimitNodeType::EXPRESSION_VALUE:
      throw ParserException(
        "Non-constant offset not supported in correlated subquery");
    case LimitNodeType::CONSTANT_PERCENTAGE:
    case LimitNodeType::EXPRESSION_PERCENTAGE:
      throw InternalException("Percentage offset in FlattenDependentJoin");
    default:
      break;
  }
  if (TryLiftProjectionAboveLimit(plan)) {
    InvalidateAccessCache();
    return PushDownCorrelatedNode(plan, propagate_null_values,
                                  std::move(state));
  }
  std::unique_ptr<LogicalOrder> order_by = nullptr;
  if (plan->children[0]->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
    order_by = downCast<LogicalOrder>(std::move(plan->children[0]));
    plan->children[0] = std::move(
      order_by->children[0]);  // Skip the order_by in the tree temporarily
  }

  auto result = PushDownCorrelatedNode(plan->children[0], propagate_null_values,
                                       std::move(state));
  if (order_by) {
    ColumnBindingRewrite::ApplyToOperatorBindings(*order_by,
                                                  result.replacement_graph);
  }
  auto child = std::move(plan->children[0]);
  auto child_column_count = child->GetColumnBindings().size();

  auto window_index = binder.GenerateTableIndex();
  std::vector<std::unique_ptr<Expression>> partitions;
  auto domain_key_count = deduplicate ? correlated_columns.size() : 1;
  for (idx_t i = 0; i < domain_key_count; i++) {
    auto& col = correlated_columns[GetDomainKeyIndex(i)];
    partitions.push_back(std::make_unique<BoundColumnRefExpression>(
      col.name, col.type, result.bindings[GetDomainKeyIndex(i)]));
  }

  auto window = CreateRowNumberWindow(
    binder, std::move(child), window_index, std::move(partitions),
    order_by ? std::move(order_by->orders) : std::vector<BoundOrderByNode>());

  auto filter = std::make_unique<LogicalFilter>();
  auto row_num_ref = std::make_unique<BoundColumnRefExpression>(
    "limit_rownum", LogicalType::BIGINT,
    ColumnBinding(window_index, ProjectionIndex(0)));
  std::unique_ptr<Expression> condition = nullptr;

  if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
    auto limit_val = limit.limit_val.GetConstantValue();
    if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE &&
        !TryAddOperator::Operation(
          limit_val, limit.offset_val.GetConstantValue(), limit_val)) {
      limit_val = std::numeric_limits<idx_t>::max();
    }
    limit_val =
      std::min<idx_t>(limit_val, idx_t(std::numeric_limits<int64_t>::max()));
    auto upper_bound =
      std::make_unique<BoundConstantExpression>(int64_t(limit_val));
    condition = BoundComparisonExpression::Create(
      ExpressionType::COMPARE_LESSTHANOREQUALTO, row_num_ref->Copy(),
      std::move(upper_bound));
  }

  if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
    auto lower_bound = std::make_unique<BoundConstantExpression>(
      int64_t(limit.offset_val.GetConstantValue()));
    auto lower_comp = BoundComparisonExpression::Create(
      ExpressionType::COMPARE_GREATERTHAN, row_num_ref->Copy(),
      std::move(lower_bound));

    // Stitch together with AND if both bounds exist
    condition = condition ? std::make_unique<BoundConjunctionExpression>(
                              ExpressionType::CONJUNCTION_AND,
                              std::move(lower_comp), std::move(condition))
                          : std::move(lower_comp);
  }

  filter->expressions.push_back(std::move(condition));
  filter->children.push_back(std::move(window));
  for (idx_t i = 0; i < child_column_count; i++) {
    filter->projection_map.emplace_back(i);
  }

  plan = std::move(filter);
  return result;
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::PushDownWindow(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  auto& window = downCast<LogicalWindow>(*plan);
  // window functions such as row_number() observe child row presence
  auto result = PushDownChild(plan, false, std::move(state));

  for (auto& expr : window.expressions) {
    D_ASSERT(expr->GetExpressionClass() == ExpressionClass::BOUND_WINDOW);
    auto& w = downCast<BoundWindowExpression>(*expr);
    AppendCorrelatedColumns(w.PartitionsMutable(), result.bindings, false);
  }
  return result;
}

static bool HidesColumns(LogicalOperator& op) {
  if (op.HasProjectionMap()) {
    return true;
  }
  const auto columns = op.GetColumnBindings();
  return absl::c_any_of(
    op.children, [&](const std::unique_ptr<LogicalOperator>& child) {
      const auto child_columns = child->GetColumnBindings();
      return !child_columns.empty() &&
             absl::c_linear_search(columns, child_columns.front()) &&
             HidesColumns(*child);
    });
}

void FlattenDependentJoins::FixColumnPositions(
  std::unique_ptr<LogicalOperator>& plan) const {
  if (plan->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
      HidesColumns(*plan)) {
    plan = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(),
                                             std::move(plan));
  }
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::PushDownSetOperation(
  std::unique_ptr<LogicalOperator>& plan, std::vector<ColumnBinding> state) {
  auto& setop = downCast<LogicalSetOperation>(*plan);
  UnnestingState result(std::move(state));
#ifdef D_ASSERT_IS_ENABLED
  if (DUCKDB_DEBUG_VERIFY_ENABLED()) {
    for (auto& child : plan->children) {
      child->ResolveOperatorTypes();
    }
    for (idx_t i = 1; i < plan->children.size(); i++) {
      D_ASSERT(plan->children[0]->types.size() ==
               plan->children[i]->types.size());
    }
  }
#endif
  for (auto& child : plan->children) {
    // a dropped all-NULL branch row changes the cardinality observable
    // alongside the other branches
    auto child_state =
      PushDownCorrelatedNode(child, false, std::move(result.bindings));
    result.bindings = child_state.bindings;
    result.replacement_graph.Merge(child_state.replacement_graph);
  }
  for (auto& child : plan->children) {
    FixColumnPositions(child);
  }

#ifdef D_ASSERT_IS_ENABLED
  for (idx_t i = 1; i < plan->children.size(); i++) {
    D_ASSERT(plan->children[0]->GetColumnBindings().size() ==
             plan->children[i]->GetColumnBindings().size());
  }
  if (DUCKDB_DEBUG_VERIFY_ENABLED()) {
    for (auto& child : plan->children) {
      child->ResolveOperatorTypes();
    }
    for (idx_t i = 1; i < plan->children.size(); i++) {
      D_ASSERT(plan->children[0]->types.size() ==
               plan->children[i]->types.size());
    }
  }
#endif
  result.bindings = CreateContiguousState(
    ColumnBinding(setop.table_index, ProjectionIndex(setop.column_count)));
  setop.column_count += correlated_columns.size();
  return result;
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::PushDownExpressionGet(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  auto result = PushDownChild(plan, propagate_null_values, std::move(state));

  // Rewrite any depth>0 correlated refs already in the expression lists (VALUES
  // (NEW.col)) before appending the domain bindings for the join condition.
  RewriteCorrelatedBindings(*plan, result.bindings);

  auto& expr_get = downCast<LogicalExpressionGet>(*plan);
  for (auto& expr_list : expr_get.expressions) {
    AppendCorrelatedColumns(expr_list, result.bindings, false);
  }
  for (idx_t i = 0; i < correlated_columns.size(); i++) {
    expr_get.expr_types.push_back(correlated_columns[i].type);
  }
  auto correlated_offset =
    expr_get.expr_types.size() - correlated_columns.size();
  result.bindings = CreateContiguousState(
    ColumnBinding(expr_get.table_index, ProjectionIndex(correlated_offset)));
  return result;
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::PushDownDML(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  auto result = PushDownChild(plan, propagate_null_values, std::move(state));
  if (plan->type == LogicalOperatorType::LOGICAL_INSERT ||
      plan->type == LogicalOperatorType::LOGICAL_UPDATE) {
    // PushDownChild appended the correlated columns to the child projection.
    // An INSERT requires an exact column count and an UPDATE requires the
    // row-id last, so remove the appended columns. The domain scan below
    // re-supplies them. DELETE is skipped because a DELETE reads the row-id by
    // a fixed index.
    auto& child = *plan->children[0];
    if (child.type == LogicalOperatorType::LOGICAL_PROJECTION &&
        child.expressions.size() > correlated_columns.size()) {
      child.expressions.resize(child.expressions.size() -
                               correlated_columns.size());
      child.ResolveOperatorTypes();
    }
  }
  // DML output does not carry the child columns, so re-expose the correlation
  // keys in a separate domain scan that the parent join can reference.
  auto domain_scan = CreateDomainScan();
  result.bindings = CreateContiguousState(
    ColumnBinding(domain_scan->table_index, ProjectionIndex(0)));
  plan = LogicalCrossProduct::Create(std::move(plan), std::move(domain_scan));
  return result;
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::PushDownGet(
  std::unique_ptr<LogicalOperator>& plan, std::vector<ColumnBinding> state) {
  auto& get = downCast<LogicalGet>(*plan);
  if (get.children.size() != 1) {
    throw InternalException(
      "Flatten dependent joins - logical get encountered without children");
  }
  auto old_child_bindings = plan->children[0]->GetColumnBindings();
  auto result =
    PushDownCorrelatedNode(plan->children[0], false, std::move(state));
  const auto child_bindings = plan->children[0]->GetColumnBindings();
  FixColumnPositions(plan->children[0]);
  const auto fixed_bindings = plan->children[0]->GetColumnBindings();
  for (idx_t i = 0; i < child_bindings.size(); i++) {
    if (child_bindings[i] != fixed_bindings[i]) {
      result.replacement_graph.Add(child_bindings[i], fixed_bindings[i]);
    }
  }
  ColumnBindingRewrite::ApplyToChild(plan, 0, std::move(old_child_bindings),
                                     result.replacement_graph);
  // find position of each correlated binding in the child's output
  for (auto& binding : result.bindings) {
    auto it = absl::c_find(child_bindings, binding);
    if (it == child_bindings.end()) {
      throw InternalException(
        "Flatten dependent joins - correlated binding not found in child "
        "output");
    }
    const auto position = NumericCast<idx_t>(it - child_bindings.begin());
    get.projected_input.push_back(position);
    binding = fixed_bindings[position];
  }

  RewriteCorrelatedBindings(*plan, result.bindings);
  // state bindings pass through LogicalGet's projected_input, no update needed
  return result;
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::PushDownCTE(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
#ifdef D_ASSERT_IS_ENABLED
  if (DUCKDB_DEBUG_VERIFY_ENABLED()) {
    plan->children[0]->ResolveOperatorTypes();
    plan->children[1]->ResolveOperatorTypes();
  }
#endif
  if (plan->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
      !RequiresDomain(*plan->children[0])) {
    UnnestingState result(std::move(state));
    if (RequiresDomain(*plan->children[1])) {
      auto old_right_bindings = plan->children[1]->GetColumnBindings();
      result = PushDownCorrelatedNode(plan->children[1], propagate_null_values,
                                      std::move(result.bindings));
      ColumnBindingRewrite::ApplyToChild(plan, 1, std::move(old_right_bindings),
                                         result.replacement_graph);
      DecorrelateIndependentSubtree(plan->children[0]);
    }
    return result;
  }

  auto old_left_bindings = plan->children[0]->GetColumnBindings();
  // the CTE definition is scanned in contexts this chain does not see
  auto result =
    PushDownCorrelatedNode(plan->children[0], false, std::move(state));
  ColumnBindingRewrite::ApplyToChild(plan, 0, std::move(old_left_bindings),
                                     result.replacement_graph);
  FixColumnPositions(plan->children[0]);

  auto& cte = downCast<LogicalCTE>(*plan);

  cte.correlated_columns = correlated_columns;
  binder.recursive_ctes[cte.table_index] = &cte;
  PatchAccessingOperators(*plan->children[1], cte.table_index,
                          correlated_columns);
  InvalidateAccessCache();

  // The CTE outputs a contiguous block of bindings. Lock this state in.
  auto cte_state = CreateContiguousState(
    ColumnBinding(cte.table_index, ProjectionIndex(cte.column_count)));

  // Recursive CTE Specific Setup
  if (plan->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    auto& rec_cte = downCast<LogicalRecursiveCTE>(*plan);
    if (!rec_cte.key_targets.empty()) {
      AppendCorrelatedColumns(rec_cte.key_targets, cte_state, false);
    }
    for (auto& col : correlated_columns) {
      rec_cte.internal_types.push_back(col.type);
    }
  }

  auto old_right_bindings = plan->children[1]->GetColumnBindings();
  auto right_state =
    PushDownCorrelatedNode(plan->children[1], false, cte_state);
  ColumnBindingRewrite::ApplyToChild(plan, 1, std::move(old_right_bindings),
                                     right_state.replacement_graph);
  RewriteCorrelatedBindings(*plan, right_state.bindings);
  result.replacement_graph.Merge(right_state.replacement_graph);
  if (plan->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    FixColumnPositions(plan->children[1]);
  }

#ifdef D_ASSERT_IS_ENABLED
  if (DUCKDB_DEBUG_VERIFY_ENABLED()) {
    plan->children[0]->ResolveOperatorTypes();
    plan->children[1]->ResolveOperatorTypes();
  }
#endif

  cte.column_count += correlated_columns.size();

  result.bindings = (plan->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE)
                      ? std::move(cte_state)
                      : right_state.bindings;
  return result;
}

FlattenDependentJoins::UnnestingState FlattenDependentJoins::PushDownCTERef(
  std::unique_ptr<LogicalOperator>& plan) {
  auto& cteref = downCast<LogicalCTERef>(*plan);
  auto positions = GetCTERefCorrelatedPositions(cteref);
  std::vector<ColumnBinding> cte_state;
  cte_state.reserve(positions.size());
  for (auto& position : positions) {
    if (!position.IsValid()) {
      break;
    }
    cte_state.emplace_back(cteref.table_index,
                           ProjectionIndex(position.GetIndex()));
  }
  if (cte_state.size() == correlated_columns.size()) {
    return UnnestingState(std::move(cte_state));
  }

  // Missing correlations require a domain scan; constrain it by every
  // correlation shared with the CTE.
  auto domain_scan = CreateDomainScan();
  auto domain_state = CreateContiguousState(
    ColumnBinding(domain_scan->table_index, ProjectionIndex(0)));
  auto join = std::make_unique<LogicalComparisonJoin>(JoinType::INNER);
  AddCTERefJoinConditions(*join, cteref, positions, domain_state);
  if (!join->conditions.empty()) {
    join->children.push_back(std::move(plan));
    join->children.push_back(std::move(domain_scan));
    plan = std::move(join);
    return UnnestingState(std::move(domain_state));
  }
  return UnnestingState(CreateDomainCrossProduct(plan, std::move(domain_scan)));
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::PushDownCorrelatedNode(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  auto result = PushDownCorrelatedNodeInternal(plan, propagate_null_values,
                                               std::move(state));
  InvalidateAccessCache();
  D_ASSERT(VerifyUnnestingState(*plan, result));
  return result;
}

bool FlattenDependentJoins::VerifyUnnestingState(
  LogicalOperator& plan, const UnnestingState& state) const {
  if (state.bindings.size() != correlated_columns.size()) {
    return false;
  }
  auto output = ColumnBindingLayout(plan.GetColumnBindings(),
                                    "decorrelated subtree output");
  column_binding_set_t active_bindings;
  for (auto& binding : state.bindings) {
    if (!active_bindings.insert(binding).second ||
        output.positions.find(binding) == output.positions.end()) {
      return false;
    }
  }
  column_binding_set_t replaced_bindings;
  for (auto& replacement : state.replacement_graph) {
    if (replacement.old_binding == replacement.new_binding ||
        !replaced_bindings.insert(replacement.old_binding).second) {
      return false;
    }
    auto resolved_old =
      state.replacement_graph.Resolve(replacement.old_binding);
    auto resolved_new =
      state.replacement_graph.Resolve(replacement.new_binding);
    if (resolved_old == replacement.old_binding ||
        resolved_old != resolved_new) {
      return false;
    }
  }
  return true;
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::PushDownCorrelatedNodeInternal(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values,
  std::vector<ColumnBinding> state) {
  StackDepth::Check();
  if (!RequiresDomain(*plan)) {
    if (plan->type == LogicalOperatorType::LOGICAL_CTE_REF) {
      return PushDownCTERef(plan);
    }
    return AttachDomainToIndependentSubtree(plan, propagate_null_values);
  }
  switch (plan->type) {
    case LogicalOperatorType::LOGICAL_FILTER: {
      if (absl::c_any_of(plan->expressions, [](const auto& expr) {
            return expr->IsVolatile() || expr->CanThrow();
          })) {
        propagate_null_values = false;
      } else if (FilterRejectsNullRows(*plan)) {
        null_rejecting_products.push_back(*plan->children[0]);
        propagate_null_values = true;
      }
      return PushDownChild(plan, propagate_null_values, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_SECURE_VIEW: {
      return PushDownChild(plan, propagate_null_values, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_UNNEST: {
      // a NULL list unnests to no row, but any other list emits rows for an
      // all-NULL input row, and a row that is not all-NULL (e.g.
      // [coalesce(sum(x), 0)]) or more than one row is not "no row" to the
      // operators above
      propagate_null_values =
        propagate_null_values &&
        ExpressionsBecomeNull(binder.context, *plan, *plan->children[0]);
      return PushDownChild(plan, propagate_null_values, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      return PushDownProjection(plan, propagate_null_values, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      return PushDownAggregate(plan, propagate_null_values, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
      // a dropped all-NULL row multiplies with the other side's rows, which are
      // not all-NULL. The projection above allows for that if the other side is
      // a single row.
      propagate_null_values =
        propagate_null_values &&
        absl::c_any_of(null_rejecting_products,
                       [&](const std::reference_wrapper<LogicalOperator>& op) {
                         return RefersToSameObject(op.get(), *plan);
                       });
      return PushDownCrossProduct(plan, propagate_null_values,
                                  std::move(state));
    }
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN: {
      D_ASSERT(plan->children.size() == 2 &&
               !downCast<LogicalDependentJoin>(*plan).IsFlattened());
      return DecorrelateSubtree(plan, false, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN: {
      return PushDownJoin(plan, false, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      return PushDownJoin(plan, JoinRejectsNullRows(*plan), std::move(state));
    }
    case LogicalOperatorType::LOGICAL_LIMIT: {
      return PushDownLimit(plan, propagate_null_values, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_WINDOW: {
      return PushDownWindow(plan, propagate_null_values, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_UNION: {
      return PushDownSetOperation(plan, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET: {
      // emits its expression rows once per child row
      return PushDownExpressionGet(plan, false, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_INSERT:
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE: {
      // the modified row count is a side effect
      return PushDownDML(plan, false, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_PIVOT:
      throw BinderException(
        "PIVOT is not supported in correlated subqueries yet");
    case LogicalOperatorType::LOGICAL_ORDER_BY: {
      return PushDownChild(plan, propagate_null_values, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_GET: {
      return PushDownGet(plan, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE: {
      return PushDownCTE(plan, propagate_null_values, std::move(state));
    }
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      return PushDownCTERef(plan);
    }
    case LogicalOperatorType::LOGICAL_SAMPLE:
      throw BinderException(
        "Sampling in correlated subqueries is not (yet) supported");
    case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
      throw BinderException(
        "Positional join in correlated subqueries is not (yet) supported");
    default:
      throw InternalException("Logical operator type \"%s\" for dependent join",
                              LogicalOperatorToString(plan->type));
  }
}

FlattenDependentJoins::UnnestingState
FlattenDependentJoins::AttachDomainToIndependentSubtree(
  std::unique_ptr<LogicalOperator>& plan, bool propagate_null_values) {
  // The domain is not part of this subtree yet. Decorrelate nested dependent
  // joins independently, then attach it above the completed subtree.
  auto result = DecorrelateIndependentSubtree(plan, propagate_null_values);
  result.bindings = CreateDomainCrossProduct(plan, CreateDomainScan());
  return result;
}

}  // namespace duckdb
