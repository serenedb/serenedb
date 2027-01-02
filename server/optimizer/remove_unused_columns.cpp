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

#include "server/optimizer/remove_unused_columns.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>

#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/catalog/relation.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/function/scalar/struct/utils.hpp"
#include "server/function/scalar/variant/bind_data.hpp"
#include "server/function/scalar/variant/functions.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/expression_map.hpp"
#include "server/parser/info/vacuum.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/column_data_get.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cte.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/delete.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/lookup_join.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/recursive_cte.hpp"
#include "server/planner/operator/repeatability.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/operator/set_operation.hpp"
#include "server/planner/operator/update.hpp"
#include "server/planner/operator/window.hpp"
#include "server/planner/operator/write.hpp"
#include "server/planner/subquery/column_binding_layout.hpp"
#include "server/planner/subquery/has_volatile_expressions.hpp"
#include "server/planner/unique_keys.hpp"

namespace duckdb {

#ifdef DEBUG
static void GatherCTEScans(
  const TableIndex cte_index, const LogicalOperator& plan,
  irs::containers::FlatHashSet<TableIndex>& expected_readers) {
  LogicalOperatorVisitor::EnumerateOperators(
    plan, [&](const LogicalOperator& op) {
      if (op.type == LogicalOperatorType::LOGICAL_CTE_REF &&
          downCast<LogicalCTERef>(op).cte_index == cte_index) {
        expected_readers.insert(downCast<LogicalCTERef>(op).table_index);
      }
    });
}
#endif

static void GatherCTEReaders(
  const LogicalOperator& plan,
  irs::containers::FlatHashMap<
    TableIndex, irs::containers::FlatHashSet<TableIndex>>& cte_readers) {
  LogicalOperatorVisitor::EnumerateOperators(
    plan, [&](const LogicalOperator& op) {
      if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
        cte_readers[downCast<LogicalCTE>(op).table_index];
      } else if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
        auto& cte_scan = downCast<LogicalCTERef>(op);
        cte_readers[cte_scan.cte_index].insert(cte_scan.table_index);
      }
    });
}

RemoveUnusedColumns::RemoveUnusedColumns(Optimizer& optimizer)
  : everything_referenced(true),
    optimizer(optimizer),
    binder(optimizer.binder),
    context(optimizer.context),
    root(*this) {}

irs::containers::NodeHashMap<TableIndex, MaterializedCTEInfo>&
RemoveUnusedColumns::GetCTEMap() {
  if (!root.root_cte_map) {
    root.root_cte_map = std::make_unique<
      irs::containers::NodeHashMap<TableIndex, MaterializedCTEInfo>>();
  }
  return *root.root_cte_map;
}

void RemoveUnusedColumns::GatherRecursiveDependencies(
  std::unique_ptr<LogicalOperator>& bottom, TableIndex cte_index,
  const irs::containers::FlatHashSet<ProjectionIndex>& required_columns,
  irs::containers::FlatHashSet<ProjectionIndex>& recursive_dependencies) {
  auto bindings = bottom->GetColumnBindings();

  RemoveUnusedColumns analysis(optimizer);
  analysis.everything_referenced = false;
  analysis.allow_missing_cte_references = true;
  analysis.mode = RemoveUnusedColumnsMode::ANALYZE;
  analysis.GetCTEMap().insert({cte_index, MaterializedCTEInfo()});
  for (auto column_idx : required_columns) {
    if (column_idx.GetIndex() >= bindings.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Recursive CTE liveness column is out of range"));
    }
    analysis.column_references.emplace(bindings[column_idx.GetIndex()],
                                       ReferencedColumn());
  }
  analysis.VisitOperator(bottom);

  auto cte_map = analysis.TryGetCTEMap();
  D_ASSERT(cte_map);
  auto cte_entry = cte_map->find(cte_index);
  D_ASSERT(cte_entry != cte_map->end());
  for (auto& entry : cte_entry->second.column_references) {
    recursive_dependencies.insert(entry.first.column_index);
  }
}

bool RemoveUnusedColumns::ComputeRecursiveRequiredColumns(
  LogicalRecursiveCTE& rec,
  irs::containers::FlatHashSet<ProjectionIndex>& required_columns) {
  for (auto& entry : column_references) {
    if (entry.first.table_index == rec.table_index) {
      required_columns.insert(entry.first.column_index);
    }
  }
  if (required_columns.empty()) {
    required_columns.insert(ProjectionIndex(0));
  }
  while (true) {
    irs::containers::FlatHashSet<ProjectionIndex> recursive_dependencies;
    GatherRecursiveDependencies(rec.children[1], rec.table_index,
                                required_columns, recursive_dependencies);
    const auto old_count = required_columns.size();
    required_columns.insert(recursive_dependencies.begin(),
                            recursive_dependencies.end());
    if (required_columns.size() >= rec.column_count) {
      return false;
    }
    if (required_columns.size() == old_count) {
      return true;
    }
  }
}

void RemoveUnusedColumns::ApplyRecursiveProjections(
  LogicalRecursiveCTE& rec,
  const irs::containers::FlatHashSet<ProjectionIndex>& required_columns) {
  D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
  for (auto column_idx : required_columns) {
    column_references.emplace(ColumnBinding(rec.table_index, column_idx),
                              ReferencedColumn());
  }
  auto entries = irs::Indexes<idx_t>(rec.column_count);
  ClearUnusedExpressions(entries, rec.table_index);
  ApplySecureViewReplacements();

  for (auto& child : rec.children) {
    child->ResolveOperatorTypes();
    auto bindings = child->GetColumnBindings();
    std::vector<std::unique_ptr<Expression>> expressions;
    expressions.reserve(entries.size());
    for (auto column_idx : entries) {
      expressions.push_back(std::make_unique<BoundColumnRefExpression>(
        child->types[column_idx], bindings[column_idx]));
    }
    auto projection = std::make_unique<LogicalProjection>(
      binder.GenerateTableIndex(), std::move(expressions));
    projection->PutOnTopOf(std::move(child));
    child = std::move(projection);
  }
  std::vector<LogicalType> internal_types;
  internal_types.reserve(entries.size());
  for (auto column_idx : entries) {
    internal_types.push_back(rec.internal_types[column_idx]);
  }
  rec.internal_types = std::move(internal_types);
  rec.column_count = entries.size();
}

std::vector<ReplacementBinding>
RemoveUnusedColumns::RewriteRecursiveCTEReferences(
  LogicalRecursiveCTE& rec,
  const irs::containers::FlatHashSet<ProjectionIndex>& required_columns) {
  D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
  CTERefPruner cte_ref_pruner(rec.table_index, required_columns);
  cte_ref_pruner.VisitOperator(*rec.children[1]);
  auto binding_replacements = std::move(cte_ref_pruner.binding_replacements);
  ColumnBindingReplacer column_binding_replacer;
  column_binding_replacer.replacement_bindings = binding_replacements;
  column_binding_replacer.VisitOperator(*rec.children[1]);
  return binding_replacements;
}

bool RemoveUnusedColumns::TryPruneRecursiveCTE(LogicalRecursiveCTE& rec) {
  D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
  GetCTEMap().insert({rec.table_index, MaterializedCTEInfo()});
  if (!rec.union_all || !rec.key_targets.empty() || everything_referenced ||
      !LogicalSubtreeIsRepeatable(*rec.children[0]) ||
      !LogicalSubtreeIsRepeatable(*rec.children[1])) {
    return false;
  }
  irs::containers::FlatHashSet<ProjectionIndex> required_columns;
  if (!ComputeRecursiveRequiredColumns(rec, required_columns)) {
    return false;
  }
  ApplyRecursiveProjections(rec, required_columns);
  auto reference_replacements =
    RewriteRecursiveCTEReferences(rec, required_columns);
  for (auto& child : rec.children) {
    RemoveUnusedColumns remove(*this, true);
    remove.VisitOperator(child);
  }
  for (auto& replacement : reference_replacements) {
    root.projection_map_replacements[replacement.old_binding] = {
      replacement.new_binding};
    RecordSecureViewReplacement(replacement.old_binding,
                                replacement.new_binding);
  }
  ApplySecureViewReplacements();
  return true;
}

idx_t BaseColumnPruner::ReplaceBinding(ColumnBinding current_binding,
                                       ColumnBinding new_binding) {
  auto colrefs = column_references.find(current_binding);
  if (colrefs == column_references.end()) {
    return 1;
  }

  auto& col = colrefs->second;
  idx_t created_bindings;
  if (!col.child_columns.empty() &&
      col.supports_pushdown_extract == PushdownExtractSupport::ENABLED) {
    D_ASSERT(!col.unique_paths.empty());
    //! Pushdown extract is supported, so we are potentially creating multiple
    //! bindings, 1 for each unique extract path
    created_bindings = col.unique_paths.size();
  } else {
    //! No pushdown extract, just rewrite the existing bindings
    for (auto& colref_p : col.bindings) {
      auto& colref = colref_p.get();
      D_ASSERT(colref.Binding() == current_binding);
      colref.BindingMutable() = new_binding;
    }
    created_bindings = 1;
  }
  return created_bindings;
}

void RemoveUnusedColumns::ReferenceVolatile(
  const std::vector<std::unique_ptr<Expression>>& expressions,
  TableIndex table_idx) {
  if (everything_referenced) {
    return;
  }
  for (idx_t i = 0; i < expressions.size(); i++) {
    if (expressions[i]->IsVolatile() &&
        HasVolatileExpressionsIgnoringError(*expressions[i])) {
      column_references.emplace(ColumnBinding(table_idx, ProjectionIndex(i)),
                                ReferencedColumn());
    }
  }
}

template<typename T>
void RemoveUnusedColumns::ClearUnusedExpressions(std::vector<T>& list,
                                                 TableIndex table_idx,
                                                 bool replace) {
  D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
  idx_t kept = 0;
  idx_t new_col_idx = 0;
  for (idx_t col_idx = 0; col_idx < list.size(); col_idx++) {
    auto current_binding = ColumnBinding(table_idx, ProjectionIndex(col_idx));
    if (replace && !root.active_secure_views.empty()) {
      root.secure_view_replacements[current_binding].clear();
    }
    auto entry = column_references.find(current_binding);
    if (entry == column_references.end()) {
      if (replace) {
        root.projection_map_replacements[current_binding].clear();
      }
      continue;
    }
    if (kept != col_idx) {
      list[kept] = std::move(list[col_idx]);
    }
    kept++;
    if (!replace) {
      continue;
    }
    bool should_replace = false;
    if (col_idx != new_col_idx) {
      should_replace = true;
    }
    if (!entry->second.child_columns.empty() &&
        entry->second.supports_pushdown_extract ==
          PushdownExtractSupport::ENABLED) {
      //! One or more children of this column are referenced, and
      //! pushdown-extract is enabled
      should_replace = true;
    }
    if (should_replace) {
      // column is used but the ColumnBinding has changed because of removed
      // columns
      auto new_binding = ColumnBinding(table_idx, ProjectionIndex(new_col_idx));
      auto created_bindings = ReplaceBinding(current_binding, new_binding);
      auto& map_replacements =
        root.projection_map_replacements[current_binding];
      map_replacements.clear();
      for (idx_t binding_idx = 0; binding_idx < created_bindings;
           binding_idx++) {
        map_replacements.emplace_back(
          table_idx, ProjectionIndex(new_col_idx + binding_idx));
      }
      if (entry->second.child_columns.empty() ||
          entry->second.supports_pushdown_extract !=
            PushdownExtractSupport::ENABLED) {
        RecordSecureViewReplacement(current_binding, new_binding);
      }
      new_col_idx += created_bindings;
    } else {
      RecordSecureViewReplacement(current_binding, current_binding);
      new_col_idx++;
    }
  }
  list.erase(list.begin() + kept, list.end());
}

enum class ProjectionBindingResolution : uint8_t {
  SELECTED,
  REPLACEMENT,
};

static void ResolveProjectionBindings(
  ColumnBinding binding, const column_binding_set_t& new_bindings,
  const column_binding_map_t<std::vector<ColumnBinding>>& replacements,
  column_binding_set_t& active_bindings,
  std::vector<ColumnBinding>& resolved_bindings,
  ProjectionBindingResolution resolution) {
  if (resolution == ProjectionBindingResolution::REPLACEMENT &&
      new_bindings.find(binding) != new_bindings.end()) {
    resolved_bindings.push_back(binding);
    return;
  }
  auto replacement = replacements.find(binding);
  if (replacement != replacements.end()) {
    if (!active_bindings.insert(binding).second) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Cyclic column pruning replacement for ", binding.ToString()));
    }
    for (auto& new_binding : replacement->second) {
      if (new_binding == binding) {
        if (new_bindings.find(new_binding) != new_bindings.end()) {
          resolved_bindings.push_back(new_binding);
        }
      } else {
        ResolveProjectionBindings(new_binding, new_bindings, replacements,
                                  active_bindings, resolved_bindings,
                                  ProjectionBindingResolution::REPLACEMENT);
      }
    }
    active_bindings.erase(binding);
    return;
  }
  if (new_bindings.find(binding) != new_bindings.end()) {
    resolved_bindings.push_back(binding);
  }
}

static void RemapPrunedProjectionMap(
  LogicalOperator& op, idx_t child_index,
  const std::vector<ColumnBinding>& old_child_bindings,
  const column_binding_map_t<std::vector<ColumnBinding>>& replacements) {
  auto projection_map =
    LogicalOperatorVisitor::GetProjectionMap(op, child_index);
  D_ASSERT(projection_map);
  std::vector<ColumnBinding> selected_bindings;
  if (projection_map->empty()) {
    selected_bindings = old_child_bindings;
  } else {
    selected_bindings.reserve(projection_map->size());
    for (auto projection_index : *projection_map) {
      if (projection_index.GetIndex() >= old_child_bindings.size()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Projection map references a missing child column"));
      }
      selected_bindings.push_back(
        old_child_bindings[projection_index.GetIndex()]);
    }
  }

  auto new_child_bindings = op.children[child_index]->GetColumnBindings();
  column_binding_set_t new_binding_set(new_child_bindings.begin(),
                                       new_child_bindings.end());
  std::vector<ColumnBinding> rewritten_bindings;
  for (auto& binding : selected_bindings) {
    column_binding_set_t active_bindings;
    ResolveProjectionBindings(binding, new_binding_set, replacements,
                              active_bindings, rewritten_bindings,
                              ProjectionBindingResolution::SELECTED);
  }
  column_binding_set_t unique_bindings;
  std::erase_if(rewritten_bindings, [&](const ColumnBinding& binding) {
    return !unique_bindings.insert(binding).second;
  });
  if (rewritten_bindings.empty()) {
    if (new_child_bindings.size() > 1) {
      *projection_map = {ProjectionIndex(0)};
    } else {
      projection_map->clear();
    }
  } else if (rewritten_bindings == new_child_bindings) {
    projection_map->clear();
  } else {
    *projection_map = ColumnBindingLayout(new_child_bindings)
                        .CreateProjectionMap(rewritten_bindings);
  }
}

bool RemoveUnusedColumns::RepeatsMatterBelow(const LogicalOperator& op,
                                             const idx_t child) const {
  return RepeatsMatter(op, child, repeats_matter) ||
         op.HasOwnVolatileExpressions();
}

bool RemoveUnusedColumns::HasEffects(const LogicalOperator& plan) const {
  return LogicalOperatorVisitor::AnyOperator(
    plan, [&](const LogicalOperator& op) {
      if (op.type == LogicalOperatorType::LOGICAL_GET &&
          downCast<LogicalGet>(op).function.stability ==
            FunctionStability::VOLATILE) {
        return true;
      }
      if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
        const auto ctes = TryGetCTEMap();
        if (!ctes) {
          return false;
        }
        const auto cte = ctes->find(downCast<LogicalCTERef>(op).cte_index);
        return cte != ctes->end() && cte->second.definition &&
               !cte->second.definition->HasSideEffects() &&
               HasEffects(*cte->second.definition);
      }
      return LogicalOperatorVisitor::AnyExpression(
        op, [](const Expression& expression) {
          return HasVolatileExpressionsIgnoringError(expression);
        });
    });
}

optional_idx RemoveUnusedColumns::UnreadSide(LogicalOperator& op) const {
  const auto is_read = [&](const idx_t side) {
    return absl::c_any_of(op.children[side]->GetColumnBindings(),
                          [&](const ColumnBinding column) {
                            return column_references.contains(column);
                          });
  };
  const auto has_effects = [&](const idx_t side) {
    return op.HasOwnVolatileExpressions() || HasEffects(*op.children[side]);
  };
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      for (const idx_t side : {1, 0}) {
        if (op.children[side]->ReturnsOneRow() && !is_read(side) &&
            !has_effects(side)) {
          return side;
        }
      }
      return {};
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      break;
    default:
      return {};
  }
  auto& join = downCast<LogicalJoin>(op);
  const auto type = join.join_type;
  const bool is_outer = type == JoinType::LEFT || type == JoinType::RIGHT;
  if (!is_outer && type != JoinType::MARK && type != JoinType::SINGLE) {
    return {};
  }
  const idx_t side = type == JoinType::RIGHT ? 0 : 1;
  if (type == JoinType::MARK ? column_references.contains(ColumnBinding(
                                 join.mark_index, ProjectionIndex(0)))
                             : is_read(side)) {
    return {};
  }
  bool is_grouped = false;
  if (is_outer) {
    const bool matches_one_row =
      op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN
        ? type == JoinType::LEFT
        : op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
            MatchesAtMostOneRow(downCast<LogicalComparisonJoin>(op), side);
    if (!matches_one_row && repeats_matter) {
      return {};
    }
    is_grouped =
      matches_one_row && SourceOfRows(*op.children[side]).type ==
                           LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
  }
  if (!is_grouped && has_effects(side)) {
    return {};
  }
  return side;
}

void RemoveUnusedColumns::RemoveSide(std::unique_ptr<LogicalOperator>& op_ref,
                                     const idx_t side) {
  auto& op = *op_ref;
  auto& removed = *op.children[side];
  auto columns = removed.GetColumnBindings();
  if (op.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT &&
      downCast<LogicalJoin>(op).join_type == JoinType::MARK) {
    columns = {
      ColumnBinding(downCast<LogicalJoin>(op).mark_index, ProjectionIndex(0))};
  }
  for (const auto column : columns) {
    root.projection_map_replacements[column].clear();
    if (!root.active_secure_views.empty()) {
      root.secure_view_replacements[column].clear();
    }
  }
  ApplySecureViewReplacements();
  if (auto ctes = TryGetCTEMap()) {
    LogicalOperatorVisitor::EnumerateOperators(
      removed, [&](const LogicalOperator& reader) {
        if (reader.type != LogicalOperatorType::LOGICAL_CTE_REF) {
          return;
        }
        const auto& cte_ref = downCast<LogicalCTERef>(reader);
        root.removed_cte_readers = true;
        if (auto cte = ctes->find(cte_ref.cte_index); cte != ctes->end()) {
          cte->second.seen_readers.insert(cte_ref.table_index);
        }
      });
  }
  auto kept = std::move(op.children[1 - side]);
  op_ref = std::move(kept);
}

void RemoveUnusedColumns::VisitPrunableChildren(LogicalOperator& op) {
  const auto matter_above = repeats_matter;
  for (idx_t child_index = 0; child_index < op.children.size(); child_index++) {
    auto old_child_bindings = op.children[child_index]->GetColumnBindings();
    repeats_matter = RepeatsMatterBelow(op, child_index);
    VisitOperator(op.children[child_index]);
    repeats_matter = matter_above;
    if (op.HasProjectionMap()) {
      RemapPrunedProjectionMap(op, child_index, old_child_bindings,
                               root.projection_map_replacements);
    }
  }
}

static idx_t ReplaceSecureViewSource(std::unique_ptr<Expression>& expression,
                                     const ColumnBinding& binding,
                                     const Expression& source_expression,
                                     bool& has_other_binding) {
  if (expression->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& column = downCast<BoundColumnRefExpression>(*expression);
    if (column.Binding() != binding || column.Depth() != 0) {
      has_other_binding = true;
      return 0;
    }
    expression = source_expression.Copy();
    return 1;
  }
  idx_t replacements = 0;
  ExpressionIterator::EnumerateChildren(
    *expression, [&](std::unique_ptr<Expression>& child) {
      replacements += ReplaceSecureViewSource(child, binding, source_expression,
                                              has_other_binding);
    });
  return replacements;
}

static std::unique_ptr<Expression> ComposeSecureViewSource(
  const Expression& expression, const ColumnBinding& binding,
  const Expression& source_expression) {
  auto result = expression.Copy();
  bool has_other_binding = false;
  auto replacements = ReplaceSecureViewSource(
    result, binding, source_expression, has_other_binding);
  if (has_other_binding ||
      (replacements != 1 &&
       expression.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT)) {
    return nullptr;
  }
  return result;
}

void RemoveUnusedColumns::RecordSecureViewReplacement(
  ColumnBinding old_binding, ColumnBinding new_binding,
  std::unique_ptr<Expression> expression) {
  if (root.active_secure_views.empty()) {
    return;
  }
  auto& columns = root.secure_view_replacements[old_binding];
  for (auto& column : columns) {
    if (column.binding == new_binding &&
        ((!column.expression && !expression) ||
         (column.expression && expression &&
          column.expression->Equals(*expression)))) {
      return;
    }
  }
  columns.push_back({new_binding, std::move(expression)});
}

void RemoveUnusedColumns::ApplySecureViewReplacements() {
  if (root.secure_view_replacements.empty()) {
    return;
  }
  for (auto& view_ref : root.active_secure_views) {
    auto& view = view_ref.get();
    std::vector<ColumnBinding> bindings;
    std::vector<std::unique_ptr<Expression>> expressions;
    bool valid = true;
    for (idx_t i = 0; valid && i < view.output_bindings.size(); i++) {
      auto binding = view.output_bindings[i];
      auto replacement = root.secure_view_replacements.find(binding);
      if (replacement == root.secure_view_replacements.end()) {
        bindings.push_back(binding);
        expressions.push_back(std::move(view.output_expressions[i]));
        continue;
      }
      for (auto& column : replacement->second) {
        auto source = column.expression
                        ? ComposeSecureViewSource(*column.expression, binding,
                                                  *view.output_expressions[i])
                        : view.output_expressions[i]->Copy();
        if (!source) {
          valid = false;
          break;
        }
        bindings.push_back(column.binding);
        expressions.push_back(std::move(source));
      }
    }
    if (!valid) {
      bindings.clear();
      expressions.clear();
    }
    view.output_bindings = std::move(bindings);
    view.output_expressions = std::move(expressions);
  }
  root.secure_view_replacements.clear();
}

void RemoveUnusedColumns::VisitSecureView(LogicalSecureView& view) {
  D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
  D_ASSERT(!everything_referenced);
  D_ASSERT(view.children.size() == 1);
  D_ASSERT(view.output_bindings.size() == view.output_expressions.size());

  root.active_secure_views.emplace_back(view);
  VisitPrunableChildren(view);
  root.active_secure_views.pop_back();
  view.ResolveOperatorTypes();

  column_binding_map_t<absl::InlinedVector<idx_t, 1>> sources;
  sources.reserve(view.output_bindings.size());
  for (idx_t i = 0; i < view.output_bindings.size(); i++) {
    sources[view.output_bindings[i]].push_back(i);
  }

  auto new_bindings = view.children[0]->GetColumnBindings();
  auto& new_types = view.children[0]->types;
  std::vector<std::unique_ptr<Expression>> new_expressions;
  new_expressions.reserve(new_bindings.size());
  for (idx_t output_idx = 0; output_idx < new_bindings.size(); output_idx++) {
    std::unique_ptr<Expression> source_expression;
    for (const auto i : sources[new_bindings[output_idx]]) {
      if (!view.output_expressions[i]->GetReturnType().EqualsIncludingCollation(
            new_types[output_idx])) {
        continue;
      }
      if (source_expression &&
          !source_expression->Equals(*view.output_expressions[i])) {
        view.output_bindings.clear();
        view.output_expressions.clear();
        return;
      }
      source_expression = view.output_expressions[i]->Copy();
    }
    if (!source_expression) {
      view.output_bindings.clear();
      view.output_expressions.clear();
      return;
    }
    new_expressions.push_back(std::move(source_expression));
  }
  view.output_bindings = std::move(new_bindings);
  view.output_expressions = std::move(new_expressions);
}

void RemoveUnusedColumns::PruneCTEReferences(
  LogicalOperator& subtree,
  const irs::containers::FlatHashMap<
    TableIndex, irs::containers::FlatHashSet<ProjectionIndex>>& pruned,
  bool apply_secure_views) {
  // After pruning the left-hand side of a CTE, we need to rewrite the CTE
  // references to account for the removed columns.
  CTERefPruner cte_ref_pruner(pruned);
  cte_ref_pruner.VisitOperator(subtree);
  for (auto& replacement : cte_ref_pruner.binding_replacements) {
    root.projection_map_replacements[replacement.old_binding] = {
      replacement.new_binding};
    RecordSecureViewReplacement(replacement.old_binding,
                                replacement.new_binding);
  }

  if (apply_secure_views) {
    ApplySecureViewReplacements();
  }

  // We also need to rewrite the column bindings that read the CTE to account
  // for the removed columns on the left-hand side. Conveniently, the
  // CTERefPruner already has the information about which columns were removed,
  // so we can reuse it for the column binding replacement.
  ColumnBindingReplacer column_binding_replacer;
  column_binding_replacer.replacement_bindings =
    std::move(cte_ref_pruner.binding_replacements);
  column_binding_replacer.VisitOperator(subtree);
}

static void RemoveDuplicateConditions(std::vector<JoinCondition>& conditions) {
  if (conditions.size() < 2) {
    return;
  }
  // The right sides that were seen with every left side
  struct RightSide {
    ExpressionType comparison;
    optional_ptr<const Expression> expression;
  };
  expression_map_t<absl::InlinedVector<RightSide, 1>> seen;
  std::erase_if(conditions, [&](const JoinCondition& condition) {
    const bool compares = condition.IsComparison();
    const auto& left =
      compares ? condition.GetLHS() : condition.GetJoinExpression();
    if (left.IsVolatile() || (compares && condition.GetRHS().IsVolatile())) {
      return false;
    }
    const RightSide right =
      compares ? RightSide{condition.GetComparisonType(), condition.GetRHS()}
               : RightSide{ExpressionType::INVALID, nullptr};
    auto& same_left = seen[ExpressionKey{left}];
    if (absl::c_any_of(same_left, [&](const RightSide& other) {
          return other.comparison == right.comparison &&
                 (!compares || other.expression->Equals(*right.expression));
        })) {
      return true;
    }
    same_left.push_back(right);
    return false;
  });
}

void RemoveUnusedColumns::VisitOperator(
  std::unique_ptr<LogicalOperator>& op_ref) {
  if (op_ref->type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
      root.cte_region || mode != RemoveUnusedColumnsMode::APPLY ||
      root.cte_readers.find(downCast<LogicalCTE>(*op_ref).table_index) !=
        root.cte_readers.end()) {
    PruneOperator(op_ref);
    return;
  }
  root.cte_region = op_ref.get();
  PruneOperator(op_ref);
  root.cte_region = nullptr;
  if (!root.pending_cte_ref_pruning.empty()) {
    PruneCTEReferences(*op_ref, root.pending_cte_ref_pruning, false);
    root.pending_cte_ref_pruning.clear();
  }
}

void RemoveUnusedColumns::VisitRowExpressions(LogicalOperator& op) {
  moves_failing_casts =
    op.children[0]->type == LogicalOperatorType::LOGICAL_GET;
  VisitOperatorExpressions(op);
  moves_failing_casts = false;
}

bool RemoveUnusedColumns::PruneReturned(LogicalWrite& write) {
  if (!write.return_chunk ||
      !std::holds_alternative<sdb::catalog::LocalRelation>(write.relation)) {
    return false;
  }
  const auto columns = write.GetColumnBindings().size();
  std::vector<idx_t> returned(columns);
  absl::c_iota(returned, idx_t{0});
  ClearUnusedExpressions(returned, write.table_index);
  if (returned.empty()) {
    returned.push_back(0);
  }
  if (returned.size() == columns) {
    return false;
  }
  if (const auto before = std::exchange(write.returned, {}); !before.empty()) {
    for (auto& column : returned) {
      column = before[column];
    }
  }
  std::vector<bool> is_returned(write.GetColumnBindings().size());
  for (const auto column : returned) {
    is_returned[column] = true;
  }
  write.returned = std::move(returned);
  switch (write.type) {
    case LogicalOperatorType::LOGICAL_UPDATE: {
      auto& update = downCast<LogicalUpdate>(write);
      if (update.update_is_del_and_insert) {
        return false;
      }
      auto kept = update.update_column_count;
      for (auto i = kept; i != update.columns.size(); ++i) {
        if (is_returned[update.columns[i].index]) {
          update.columns[kept] = update.columns[i];
          update.expressions[kept++] = std::move(update.expressions[i]);
        }
      }
      update.expressions.erase(
        update.expressions.begin() + kept,
        update.expressions.begin() + update.columns.size());
      update.columns.erase(update.columns.begin() + kept, update.columns.end());
      return true;
    }
    case LogicalOperatorType::LOGICAL_DELETE: {
      auto& remove = downCast<LogicalDelete>(write);
      idx_t kept = 1;
      for (idx_t i = 0; i != remove.return_columns.size(); ++i) {
        auto& column = remove.return_columns[i];
        if (!is_returned[i]) {
          column = DConstants::INVALID_INDEX;
          continue;
        }
        remove.expressions[kept] = std::move(remove.expressions[column]);
        column = kept++;
      }
      remove.expressions.erase(remove.expressions.begin() + kept,
                               remove.expressions.end() - remove.passed.size());
      return true;
    }
    default:
      return false;
  }
}

void RemoveUnusedColumns::PruneOperator(
  std::unique_ptr<LogicalOperator>& op_ref) {
  StackDepth::Check();
  const bool analyze = mode == RemoveUnusedColumnsMode::ANALYZE;
  auto& op = *op_ref;
  if (!analyze && !everything_referenced) {
    if (const auto side = UnreadSide(op); side.IsValid()) {
      RemoveSide(op_ref, side.GetIndex());
      VisitOperator(op_ref);
      return;
    }
  }
  std::vector<std::pair<ColumnBinding, idx_t>> join_key_replacements;
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_WINDOW: {
      auto& window = downCast<LogicalWindow>(op);
      // Preserve volatile evaluation within the window expression, even when
      // its output is unused. Column references do not propagate volatility
      // from their producers.
      ReferenceVolatile(window.expressions, window.window_index);
      if (analyze) {
        // Windows also pass through child columns, so retain the existing
        // references.
        for (idx_t i = 0; i < window.expressions.size(); i++) {
          auto binding = ColumnBinding(window.window_index, ProjectionIndex(i));
          if (everything_referenced ||
              column_references.find(binding) != column_references.end()) {
            VisitExpression(&window.expressions[i]);
          }
        }
        VisitOperator(window.children[0]);
        return;
      }
      if (!everything_referenced) {
        ClearUnusedExpressions(window.expressions, window.window_index);
        ApplySecureViewReplacements();
      }
      if (window.expressions.empty()) {
        // A window with no remaining outputs preserves its child's rows and
        // bindings.
        auto child = std::move(window.children[0]);
        op_ref = std::move(child);
        VisitOperator(op_ref);
        return;
      }
      VisitOperatorExpressions(window);
      VisitPrunableChildren(window);
      return;
    }
    case LogicalOperatorType::LOGICAL_SECURE_VIEW: {
      auto& view = downCast<LogicalSecureView>(op);
      if (!analyze && !everything_referenced && view.has_source &&
          view.output_bindings.size() == view.output_expressions.size()) {
        VisitSecureView(view);
        return;
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      // aggregate
      auto& aggr = downCast<LogicalAggregate>(op);
      ReferenceVolatile(aggr.expressions, aggr.aggregate_index);
      if (analyze) {
        RemoveUnusedColumns remove(*this, false);
        for (auto& group : aggr.groups) {
          remove.VisitExpression(&group);
        }
        for (idx_t i = 0; i < aggr.expressions.size(); i++) {
          auto binding =
            ColumnBinding(aggr.aggregate_index, ProjectionIndex(i));
          if (everything_referenced ||
              column_references.find(binding) != column_references.end()) {
            remove.VisitExpression(&aggr.expressions[i]);
          }
        }
        remove.VisitOperator(op.children[0]);
        return;
      }
      if (!everything_referenced) {
        // FIXME: groups that are not referenced need to stay -> but they don't
        // need to be scanned and output!
        CheckPushdownExtract(op);
        const auto old_expression_count = aggr.expressions.size();
        ClearUnusedExpressions(aggr.expressions, aggr.aggregate_index);
        RewriteExpressions(aggr.expressions, aggr.aggregate_index,
                           old_expression_count);
        ApplySecureViewReplacements();
        root.has_unread_distinct_groups |=
          absl::c_any_of(
            aggr.expressions,
            [](const auto& expr) {
              return downCast<BoundAggregateExpression>(*expr).IsDistinct();
            }) &&
          absl::c_any_of(ProjectionIndex::GetIndexes(aggr.groups.size()),
                         [&](const ProjectionIndex group) {
                           return !column_references.contains(
                             ColumnBinding(aggr.group_index, group));
                         });
        if (aggr.expressions.empty() && aggr.groups.empty()) {
          // removed all expressions from the aggregate: push a COUNT(*)
          auto count_star_fun =
            GetBuiltinAggregateFunction(context, CountStarFun::Name, {});
          FunctionBinder function_binder(context);
          aggr.expressions.push_back(function_binder.BindAggregateFunction(
            std::move(count_star_fun), {}, nullptr,
            AggregateType::NON_DISTINCT));
        }
      }

      // then recurse into the children of the aggregate
      // Note: We allow all optimizations (join column replacement, column
      // pruning) to run below ROLLUP The duplicate groups optimizer will be
      // responsible for not breaking ROLLUP by skipping when multiple grouping
      // sets are present
      RemoveUnusedColumns remove(*this, false, RepeatsMatterBelow(op, 0));
      remove.VisitRowExpressions(op);
      remove.VisitOperator(op.children[0]);
      return;
    }
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      if (analyze || everything_referenced) {
        break;
      }
      auto& comp_join = downCast<LogicalComparisonJoin>(op);

      if (comp_join.join_type != JoinType::INNER) {
        break;
      }
      // for inner joins with equality predicates in the form of (X=Y)
      // we can replace any references to the RHS (Y) to references to the LHS
      // (X) this reduces the amount of columns we need to extract from the join
      // hash table
      for (idx_t condition_idx = 0; condition_idx < comp_join.conditions.size();
           condition_idx++) {
        auto& cond = comp_join.conditions[condition_idx];
        if (!cond.IsComparison() ||
            cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
          continue;
        }
        if (cond.GetLHS().GetExpressionClass() !=
            ExpressionClass::BOUND_COLUMN_REF) {
          continue;
        }
        if (cond.GetRHS().GetExpressionClass() !=
            ExpressionClass::BOUND_COLUMN_REF) {
          continue;
        }
        if (TypeVisitor::EqualValuesCanDiffer(cond.GetLHS().GetReturnType()) ||
            TypeVisitor::EqualValuesCanDiffer(cond.GetRHS().GetReturnType())) {
          continue;
        }
        // comparison join between two bound column refs
        // we can replace any reference to the RHS (build-side) with a reference
        // to the LHS (probe-side)
        auto& lhs_col = downCast<BoundColumnRefExpression>(cond.GetLHS());
        auto& rhs_col = downCast<BoundColumnRefExpression>(cond.GetRHS());
        // if there are any columns that refer to the RHS,
        auto colrefs = column_references.extract(rhs_col.Binding());
        if (!colrefs) {
          continue;
        }
        for (auto& entry : colrefs.mapped().bindings) {
          auto& colref = entry.get();
          colref.BindingMutable() = lhs_col.Binding();
          AddBinding(colref);
        }
        join_key_replacements.emplace_back(rhs_col.Binding(), condition_idx);
        if (auto& projection_map = comp_join.left_projection_map;
            !projection_map.empty()) {
          const auto lhs_bindings = comp_join.children[0]->GetColumnBindings();
          const auto lhs_entry = absl::c_find(lhs_bindings, lhs_col.Binding());
          D_ASSERT(lhs_entry != lhs_bindings.end());
          const ProjectionIndex lhs_index(lhs_entry - lhs_bindings.begin());
          if (!absl::c_linear_search(projection_map, lhs_index)) {
            projection_map.push_back(lhs_index);
          }
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      break;
    case LogicalOperatorType::LOGICAL_LOOKUP_JOIN: {
      if (analyze || everything_referenced) {
        break;
      }
      auto source_index =
        downCast<LogicalLookupJoin>(op).GetSource().table_index;
      if (absl::c_any_of(column_references, [&](const auto& entry) {
            return entry.first.table_index == source_index;
          })) {
        break;
      }
      op_ref = std::move(op.children[0]);
      VisitOperator(op_ref);
      return;
    }
    case LogicalOperatorType::LOGICAL_UNION: {
      auto& setop = downCast<LogicalSetOperation>(op);
      if (analyze) {
        if (!setop.setop_all || everything_referenced) {
          for (auto& child : op.children) {
            RemoveUnusedColumns remove(*this, true);
            remove.VisitOperator(child);
          }
          return;
        }

        std::vector<ProjectionIndex> entries;
        for (idx_t i = 0; i < setop.column_count; i++) {
          auto column_idx = ProjectionIndex(i);
          if (column_references.find(ColumnBinding(
                setop.table_index, column_idx)) != column_references.end()) {
            entries.push_back(column_idx);
          }
        }
        if (entries.empty()) {
          entries.emplace_back(0);
        }
        for (auto& child : op.children) {
          auto bindings = child->GetColumnBindings();
          RemoveUnusedColumns remove(*this, false);
          for (auto column_idx : entries) {
            if (column_idx.GetIndex() >= bindings.size()) {
              THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                              ERR_MSG("UNION liveness column is out of range"));
            }
            remove.column_references.emplace(bindings[column_idx.GetIndex()],
                                             ReferencedColumn());
          }
          remove.VisitOperator(child);
        }
        return;
      }
      if (setop.setop_all && !everything_referenced) {
        // for UNION we can remove unreferenced columns if union all is used
        // it's possible not all columns are referenced, but unreferenced
        // columns in the union can still have an affect on the result of the
        // union
        auto entries = irs::Indexes<idx_t>(setop.column_count);
        ClearUnusedExpressions(entries, setop.table_index);
        if (entries.size() >= setop.column_count) {
          ApplySecureViewReplacements();
          // We still need to recurse into the children to populate CTE info,
          // etc.
          for (auto& child : op.children) {
            RemoveUnusedColumns remove(*this, true, RepeatsMatterBelow(op, 0));
            remove.VisitOperator(child);
          }

          return;
        }
        if (entries.empty()) {
          // no columns referenced: this happens in the case of a COUNT(*)
          // extract the first column
          entries.push_back(0);
          auto binding = ColumnBinding(setop.table_index, ProjectionIndex(0));
          RecordSecureViewReplacement(binding, binding);
        }
        ApplySecureViewReplacements();
        for (auto& child : op.children) {
          RemoveUnusedColumns remove(*this, true, RepeatsMatterBelow(op, 0));
          if (entries.size() < setop.column_count) {
            // columns were cleared
            // push a projection under this child that references the required
            // columns of the union
            child->ResolveOperatorTypes();
            auto bindings = child->GetColumnBindings();
            std::vector<std::unique_ptr<Expression>> expressions;
            expressions.reserve(entries.size());
            for (auto& column_idx : entries) {
              expressions.push_back(std::make_unique<BoundColumnRefExpression>(
                child->types[column_idx], bindings[column_idx]));
            }
            auto new_projection = std::make_unique<LogicalProjection>(
              binder.GenerateTableIndex(), std::move(expressions));
            new_projection->PutOnTopOf(std::move(child));
            child = std::move(new_projection);
          }

          // now visit the child
          remove.VisitOperator(child);
        }
        setop.column_count = entries.size();
        return;
      }
      for (auto& child : op.children) {
        RemoveUnusedColumns remove(*this, true, RepeatsMatterBelow(op, 0));
        remove.VisitOperator(child);
      }
      return;
    }
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT: {
      // for INTERSECT/EXCEPT operations we can't remove anything, just
      // recursively visit the children
      for (auto& child : op.children) {
        RemoveUnusedColumns remove(*this, true, RepeatsMatterBelow(op, 0));
        remove.VisitOperator(child);
      }
      return;
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      auto& proj = downCast<LogicalProjection>(op);
      ReferenceVolatile(proj.expressions, proj.table_index);
      if (analyze) {
        RemoveUnusedColumns remove(*this, false);
        for (idx_t i = 0; i < proj.expressions.size(); i++) {
          auto binding = ColumnBinding(proj.table_index, ProjectionIndex(i));
          if (everything_referenced ||
              column_references.find(binding) != column_references.end()) {
            remove.VisitExpression(&proj.expressions[i]);
          }
        }
        remove.VisitOperator(op.children[0]);
        return;
      }
      if (!everything_referenced) {
        CheckPushdownExtract(op);
        auto old_expression_count = proj.expressions.size();
        ClearUnusedExpressions(proj.expressions, proj.table_index);
        RewriteExpressions(proj.expressions, proj.table_index,
                           old_expression_count);

        if (proj.expressions.empty()) {
          // nothing references the projected expressions
          // this happens in the case of e.g. EXISTS(SELECT * FROM ...)
          // in this case we only need to project a single constant
          proj.expressions.push_back(
            std::make_unique<BoundConstantExpression>(Value::INTEGER(42)));
          auto binding = ColumnBinding(proj.table_index, ProjectionIndex(0));
          RecordSecureViewReplacement(binding, binding,
                                      proj.expressions[0]->Copy());
        }
        ApplySecureViewReplacements();
      }
      // then recurse into the children of this projection
      RemoveUnusedColumns remove(*this, false, RepeatsMatterBelow(op, 0));
      remove.VisitRowExpressions(op);
      remove.VisitOperator(op.children[0]);
      return;
    }
    case LogicalOperatorType::LOGICAL_INSERT:
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE:
    case LogicalOperatorType::LOGICAL_MERGE_INTO: {
      const bool reads_less =
        op.type != LogicalOperatorType::LOGICAL_MERGE_INTO && !analyze &&
        !everything_referenced && PruneReturned(static_cast<LogicalWrite&>(op));
      RemoveUnusedColumns remove(*this, !reads_less);
      remove.VisitOperatorExpressions(op);
      if (reads_less && op.type == LogicalOperatorType::LOGICAL_UPDATE) {
        remove.column_references.try_emplace(
          op.children[0]->GetColumnBindings().back());
      }
      remove.VisitOperator(op.children[0]);
      return;
    }
    case LogicalOperatorType::LOGICAL_GET: {
      LogicalOperatorVisitor::VisitOperatorExpressions(op);
      if (!analyze) {
        auto& get = downCast<LogicalGet>(op);
        RemoveColumnsFromLogicalGet(get, op_ref);
      }
      if (!op.children.empty()) {
        // Some LOGICAL_GET operators (e.g., table in out functions) may have a
        // child operator. So we recurse into it if it exists.
        RemoveUnusedColumns remove(*this, true);
        remove.VisitOperator(op.children[0]);
      }
      return;
    }
    case LogicalOperatorType::LOGICAL_CHUNK_GET: {
      LogicalOperatorVisitor::VisitOperatorExpressions(op);
      if (!analyze) {
        auto& get = downCast<LogicalColumnDataGet>(op);
        RemoveColumnsFromLogicalColumnDataGet(get);
      }
      return;
    }
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE: {
      if (analyze) {
        LogicalOperatorVisitor::VisitOperatorExpressions(op);
        for (auto& child : op.children) {
          RemoveUnusedColumns remove(*this, true);
          remove.VisitOperator(child);
        }
        return;
      }
      auto& rec = downCast<LogicalRecursiveCTE>(op);
      if (!TryPruneRecursiveCTE(rec)) {
        everything_referenced = true;
        break;
      }
      return;
    }
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
      auto& cte_map_ref = GetCTEMap();
      auto& cte = downCast<LogicalCTE>(op);
      auto& cte_map_entry = cte_map_ref[cte.table_index];

      // Gather all scans of this CTE in the query and mark them as expected
      // readers of this CTE
      auto& cte_readers = root.cte_readers;
      auto readers = cte_readers.find(cte.table_index);
      if (readers == cte_readers.end()) {
        GatherCTEReaders(op, cte_readers);
        readers = cte_readers.find(cte.table_index);
      }
      cte_map_entry.expected_readers.insert(readers->second.begin(),
                                            readers->second.end());
#ifdef DEBUG
      if (DUCKDB_DEBUG_VERIFY_ENABLED()) {
        irs::containers::FlatHashSet<TableIndex> expected_readers;
        GatherCTEScans(cte.table_index, *cte.children[1], expected_readers);
        D_ASSERT(expected_readers == readers->second);
      }
#endif
      cte_map_entry.definition = *cte.children[0];
      cte_map_entry.everything_referenced = false;
      // A materialized CTE returns the RHS/continuation columns. If this pass
      // is allowed to prune outputs, the references of the parent prune the
      // continuation. Respect everything_referenced barriers, e.g. DML
      // operators that rely on a fixed child schema.
      RemoveUnusedColumns rhs_child_optimizer(*this, everything_referenced,
                                              repeats_matter);
      if (!everything_referenced) {
        rhs_child_optimizer.column_references.reserve(column_references.size());
        for (auto& entry : column_references) {
          rhs_child_optimizer.column_references.emplace(entry.first,
                                                        entry.second);
        }
      }
      rhs_child_optimizer.VisitOperator(cte.children[1]);

      irs::containers::FlatHashSet<ProjectionIndex> referenced_columns_in_rhs;
      for (auto& entry : cte_map_entry.column_references) {
        referenced_columns_in_rhs.insert(entry.first.column_index);
      }

      // If we have seen all readers of this CTE, and not all columns are
      // referenced, we can prune the left-hand side of the CTE. However, if we
      // have not seen all readers, we opt to not prune, because we might miss
      // column references, resulting in incorrect query results.
      auto have_seen_all_readers =
        cte_map_entry.expected_readers == cte_map_entry.seen_readers;
      if (!have_seen_all_readers) {
        // We did not traverse the entire plan. Something is wrong.
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("CTE pruning did not traverse the entire plan. "
                                "This is a bug in the optimizer."));
      }

      // A CTE whose own output exposes its readers' bindings has no projection
      // above the RHS. Operators above the CTE may then reference those readers
      // directly, and the rewrite below only covers the RHS, so pruning here
      // could leave those references stale.
      bool readers_visible_in_output = false;
      for (auto& binding : cte.GetColumnBindings()) {
        if (cte_map_entry.expected_readers.find(binding.table_index) !=
            cte_map_entry.expected_readers.end()) {
          readers_visible_in_output = true;
          break;
        }
      }

      // Distinct column indexes here, unlike the per-reader map, so comparing
      // sizes is a valid width check.
      if (cte_map_entry.everything_referenced || readers_visible_in_output ||
          referenced_columns_in_rhs.size() ==
            cte.children[0]->GetColumnBindings().size()) {
        // Preserve the CTE input without marking unrelated sibling outputs as
        // referenced.
        RemoveUnusedColumns remove(*this, true);
        remove.VisitOperator(cte.children[0]);
        return;
      }
      if (referenced_columns_in_rhs.empty()) {
        // If we have no columns selected just select the first column.
        referenced_columns_in_rhs.emplace(0);
      }
      if (analyze) {
        auto bindings = cte.children[0]->GetColumnBindings();
        RemoveUnusedColumns lhs_child_analyzer(*this, false);
        for (auto column_idx : referenced_columns_in_rhs) {
          if (column_idx.GetIndex() >= bindings.size()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                            ERR_MSG("CTE liveness column is out of range"));
          }
          lhs_child_analyzer.column_references.emplace(
            bindings[column_idx.GetIndex()], ReferencedColumn());
        }
        lhs_child_analyzer.VisitOperator(cte.children[0]);
        return;
      }

      {
        RemoveUnusedColumns lhs_child_optimizer(*this, true);
        // Construct a projection on top of the left-hand side of the CTE
        // that only projects the columns that are referenced in the right-hand
        // side of the CTE
        cte.children[0]->ResolveOperatorTypes();
        auto bindings = cte.children[0]->GetColumnBindings();
        std::vector<std::unique_ptr<Expression>> expressions;
        for (idx_t i = 0; i < bindings.size(); i++) {
          if (referenced_columns_in_rhs.find(ProjectionIndex(i)) !=
              referenced_columns_in_rhs.end()) {
            expressions.push_back(std::make_unique<BoundColumnRefExpression>(
              cte.children[0]->types[i], bindings[i]));
          }
        }

        cte.children[0] = std::make_unique<LogicalProjection>(
          binder.GenerateTableIndex(), std::move(expressions),
          std::move(cte.children[0]));

        lhs_child_optimizer.VisitOperator(cte.children[0]);

        auto& pending = root.pending_cte_ref_pruning;
        if (root.cte_region && root.active_secure_views.empty()) {
          if (pending
                .try_emplace(cte.table_index,
                             std::move(referenced_columns_in_rhs))
                .second) {
            ApplySecureViewReplacements();
            return;
          }
          PruneCTEReferences(*root.cte_region, pending, false);
          pending.clear();
        }
        irs::containers::FlatHashMap<
          TableIndex, irs::containers::FlatHashSet<ProjectionIndex>>
          pruned;
        pruned.emplace(cte.table_index, std::move(referenced_columns_in_rhs));
        PruneCTEReferences(*cte.children[1], pruned, true);
        return;
      }
    }
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      auto& cte_ref = downCast<LogicalCTERef>(op);

      auto cte_info_map = TryGetCTEMap();
      if (!cte_info_map) {
        everything_referenced = true;
        break;
      }
      auto& cte_map_ref = *cte_info_map;
      auto it = cte_map_ref.find(cte_ref.cte_index);
      if (it == cte_map_ref.end()) {
        if (allow_missing_cte_references) {
          break;
        }
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Could not find CTE definition for CTE reference"));
      }
      auto& cte_entry = it->second;
      auto& referenced_columns = cte_entry.column_references;

      // Mark this CTE reference as a seen reader of the CTE
      it->second.seen_readers.insert(cte_ref.table_index);
      for (auto& entry : column_references) {
        if (entry.first.table_index == cte_ref.table_index) {
          referenced_columns.insert(entry);
        }
      }

      // Keyed per reader, so its size counts reader-column pairs, not columns.
      // Coverage is decided at the CTE.
      cte_entry.everything_referenced |= everything_referenced;
      break;
    }
    case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
    case LogicalOperatorType::LOGICAL_PIVOT: {
      everything_referenced = true;
      break;
    }
    default:
      break;
  }
  LogicalOperatorVisitor::VisitOperatorExpressions(op);
  VisitPrunableChildren(op);

  // Join conditions track child rewrites, including further key substitution
  // and column renumbering.
  for (const auto& [replaced, condition_idx] : join_key_replacements) {
    auto& key =
      downCast<LogicalComparisonJoin>(op).conditions[condition_idx].GetLHS();
    root.projection_map_replacements[replaced] = {
      downCast<BoundColumnRefExpression>(key).Binding()};
  }

  if (!analyze && (op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
                   op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN)) {
    // after removing duplicate columns we may have duplicate join conditions
    // (if the join graph is cyclical)
    RemoveDuplicateConditions(downCast<LogicalComparisonJoin>(op).conditions);
  }
}

//! returns: found_path, depth of the found path
std::pair<column_index_set::iterator, idx_t> FindShortestMatchingPath(
  column_index_set& all_paths, const ColumnIndex& full_path) {
  idx_t depth = 0;
  column_index_set::iterator entry;

  ColumnIndex copy;
  if (full_path.HasPrimaryIndex()) {
    copy = ColumnIndex(full_path.GetPrimaryIndex());
  } else {
    copy = ColumnIndex(full_path.GetFieldName());
  }

  std::reference_wrapper<const ColumnIndex> path_iter(full_path);
  std::reference_wrapper<ColumnIndex> copy_iter(copy);
  while (true) {
    if (path_iter.get().HasType()) {
      copy_iter.get().SetType(path_iter.get().GetType());
    }
    entry = all_paths.find(copy);
    if (entry != all_paths.end()) {
      //! Path found, we're done
      return {entry, depth};
    }
    if (!path_iter.get().HasChildren()) {
      break;
    }
    path_iter = path_iter.get().GetChildIndex(0);

    ColumnIndex new_child;
    if (path_iter.get().HasPrimaryIndex()) {
      new_child = ColumnIndex(path_iter.get().GetPrimaryIndex());
    } else {
      new_child = ColumnIndex(path_iter.get().GetFieldName());
    }

    copy_iter.get().AddChildIndex(new_child);
    copy_iter = copy_iter.get().GetChildIndex(0);
    depth++;
  }
  return {all_paths.end(), depth};
}

void RemoveUnusedColumns::WritePushdownExtractColumns(
  ReferencedColumn& col,
  absl::FunctionRef<ProjectionIndex(const ColumnIndex& extract_path,
                                    optional_ptr<const LogicalType> cast_type)>
    callback) {
  D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
  //! For each struct extract, replace the expression with a
  //! BoundColumnRefExpression The expression references a binding created for
  //! the extracted path, 1 per unique path
  for (auto& struct_extract : col.struct_extracts) {
    //! Replace the struct extract expression at the right depth with a
    //! BoundColumnRefExpression
    auto& full_path = struct_extract.extract_path;

    auto [entry, depth] = FindShortestMatchingPath(col.unique_paths, full_path);

    if (entry == col.unique_paths.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("This path wasn't found in the registered paths "
                              "for this expression at all!?"));
    }
    D_ASSERT(struct_extract.components.size() > depth);
    auto& component = struct_extract.components[depth];
    auto& expr = component.cast ? *component.cast : component.extract;

    auto return_type = expr->GetReturnType();

    auto& colref = col.bindings[struct_extract.bindings_idx];
    auto old_binding = colref.get().Binding();
    auto source = root.active_secure_views.empty() ? nullptr : expr->Copy();
    auto colref_copy = colref.get().Copy();
    expr = std::move(colref_copy);
    auto& new_expr = downCast<BoundColumnRefExpression>(*expr);
    new_expr.SetReturnType(return_type);

    auto column_index = callback(
      *entry, component.cast ? &(*component.cast)->GetReturnType() : nullptr);
    new_expr.BindingMutable().column_index = column_index;
    RecordSecureViewReplacement(old_binding, new_expr.Binding(),
                                std::move(source));
  }
}

static std::unique_ptr<Expression> ConstructStructExtractFromPath(
  ClientContext& context, std::unique_ptr<Expression> target,
  const ColumnIndex& path) {
  auto& struct_type = target->GetReturnType();
  D_ASSERT(struct_type.id() == LogicalTypeId::STRUCT);
  std::reference_wrapper<const LogicalType> type_iter(struct_type);
  std::reference_wrapper<const ColumnIndex> path_iter(path);
  while (true) {
    std::vector<std::unique_ptr<Expression>> arguments(2);
    arguments[0] = (std::move(target));
    if (type_iter.get().id() == LogicalTypeId::VARIANT) {
      arguments[1] = std::make_unique<BoundConstantExpression>(
        Value(path_iter.get().GetFieldName()));
      target = BindBuiltinScalarFunction(context, VariantExtractFun::Name,
                                         std::move(arguments));
    } else {
      auto child_index = path_iter.get().GetPrimaryIndex();
      auto& child_types = StructType::GetChildTypes(type_iter.get());
      D_ASSERT(child_index < child_types.size());
      auto is_unnamed = StructType::IsUnnamed(type_iter.get());

      type_iter = child_types[child_index].second;

      if (is_unnamed) {
        arguments[1] = std::make_unique<BoundConstantExpression>(
          Value::BIGINT(NumericCast<int64_t>(child_index + 1)));
      } else {
        arguments[1] = std::make_unique<BoundConstantExpression>(
          Value(child_types[child_index].first));
      }
      // the struct_extract set holds both the key and the index overload, the
      // constant argument selects between them
      target = BindBuiltinScalarFunction(context, StructExtractFun::Name,
                                         std::move(arguments));
    }
    if (!path_iter.get().HasChildren()) {
      break;
    }
    path_iter = path_iter.get().GetChildIndex(0);
  }
  return target;
}

static optional_ptr<const Expression> CarriedColumn(const Expression& expr) {
  if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    return expr;
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
    return nullptr;
  }
  auto& aggregate = downCast<BoundAggregateExpression>(expr);
  const auto& name = aggregate.Function().GetName();
  const bool carries_column = name == FirstFun::Name ||
                              name == "arg_min_nulls_last" ||
                              name == "arg_max_nulls_last" ||
                              name == "arg_min_null" || name == "arg_max_null";
  if (!carries_column || aggregate.IsDistinct() ||
      aggregate.GetChildren()[0]->GetExpressionType() !=
        ExpressionType::BOUND_COLUMN_REF) {
    return nullptr;
  }
  return *aggregate.GetChildren()[0];
}

static std::unique_ptr<Expression> CarryOtherColumn(
  ClientContext& context, const BoundAggregateExpression& aggregate,
  std::unique_ptr<Expression> column) {
  std::vector<std::unique_ptr<Expression>> children;
  std::vector<LogicalType> types;
  children.push_back(std::move(column));
  for (idx_t child = 1; child < aggregate.GetChildren().size(); child++) {
    children.push_back(aggregate.GetChildren()[child]->Copy());
  }
  for (auto& child : children) {
    types.push_back(child->GetReturnType());
  }
  const auto function =
    GetBuiltinAggregateFunction(context, aggregate.Function().GetName(), types);
  auto result = FunctionBinder(context).BindAggregateFunction(
    function, std::move(children),
    aggregate.GetFilter() ? aggregate.GetFilter()->Copy() : nullptr);
  result->GetOrderBysMutable() =
    aggregate.GetOrderBys() ? aggregate.GetOrderBys()->Copy() : nullptr;
  return result;
}

void RemoveUnusedColumns::RewriteExpressions(
  std::vector<std::unique_ptr<Expression>>& source, TableIndex table_index,
  idx_t expression_count) {
  D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
  std::vector<std::unique_ptr<Expression>> expressions;
  auto& context = this->context;

  column_index_map<ProjectionIndex> new_bindings;
  idx_t expression_idx = 0;
  for (idx_t i = 0; i < expression_count; i++) {
    auto binding = ColumnBinding(table_index, ProjectionIndex(i));
    auto entry = column_references.find(binding);
    if (entry == column_references.end()) {
      //! Already removed by the call to ClearUnusedExpressions
      continue;
    }
    if (entry->second.child_columns.empty() ||
        entry->second.supports_pushdown_extract !=
          PushdownExtractSupport::ENABLED) {
      expressions.push_back(std::move(source[expression_idx++]));
      continue;
    }
    auto& expr = *source[expression_idx++];
    auto& colref = downCast<BoundColumnRefExpression>(*CarriedColumn(expr));
    idx_t start = expressions.size();
    //! Pushdown Extract is supported, emit a column for every field
    WritePushdownExtractColumns(
      entry->second,
      [&](const ColumnIndex& extract_path,
          optional_ptr<const LogicalType> cast_type) -> ProjectionIndex {
        ColumnIndex full_path(i);
        full_path.AddChildIndex(extract_path);
        const auto [new_binding, is_new] = new_bindings.try_emplace(full_path);
        if (!is_new) {
          // already exists - emit it directly
          return new_binding->second;
        }
        // binding does not exist - create it
        auto target = colref.Copy();
        target->SetAlias(expr.GetAlias());
        auto new_extract = ConstructStructExtractFromPath(
          context, std::move(target), extract_path);
        if (cast_type) {
          auto cast = BoundCastExpression::AddCastToType(
            context, std::move(new_extract), *cast_type);
          new_extract = std::move(cast);
        }
        if (expr.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
          new_extract =
            CarryOtherColumn(context, downCast<BoundAggregateExpression>(expr),
                             std::move(new_extract));
        }

        new_binding->second =
          ColumnBinding::PushExpression(expressions, std::move(new_extract));
        return new_binding->second;
      });
    for (; start < expressions.size(); start++) {
      VisitExpression(&expressions[start]);
    }
  }
  source = std::move(expressions);
}

void RemoveUnusedColumns::CheckPushdownExtract(LogicalOperator& op) {
  D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET: {
      auto& get = downCast<LogicalGet>(op);
      //! For all referenced struct fields, check if the scan supports pushing
      //! down the extract
      auto& column_ids = get.GetColumnIds();
      for (auto proj_idx : ProjectionIndex::GetIndexes(column_ids.size())) {
        auto column_binding = ColumnBinding(get.table_index, proj_idx);
        auto entry = column_references.find(column_binding);
        if (entry == column_references.end()) {
          //! Binding is not referenced, skip
          continue;
        }
        auto& col = entry->second;
        if (col.struct_extracts.empty()) {
          //! Either not a struct, or we're not using struct field projection
          //! pushdown - skip it
          continue;
        }
        if (col.supports_pushdown_extract == PushdownExtractSupport::DISABLED) {
          //! We're already not using pushdown extract for this column, no need
          //! to check with the scan
          continue;
        }
        auto& column_id = get.GetColumnIndex(column_binding);
        if (column_id.IsPushdownExtract()) {
          //! We already pushed down an extract for this column, so a new path
          //! is relative to that
          col.supports_pushdown_extract = PushdownExtractSupport::DISABLED;
          continue;
        }
        auto logical_column_index = LogicalIndex(column_id.GetPrimaryIndex());
        if (!get.function.supports_pushdown_extract ||
            get.function.statistics) {
          //! Either 'statistics_extended' needs to be set or 'statistics' needs
          //! to be NULL
          col.supports_pushdown_extract = PushdownExtractSupport::DISABLED;
          continue;
        }
        D_ASSERT(get.bind_data);
        if (get.function.supports_pushdown_extract(*get.bind_data,
                                                   logical_column_index)) {
          col.supports_pushdown_extract = PushdownExtractSupport::ENABLED;
        } else {
          col.supports_pushdown_extract = PushdownExtractSupport::DISABLED;
        }
      }
      return;
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      const auto table_index =
        op.type == LogicalOperatorType::LOGICAL_PROJECTION
          ? downCast<LogicalProjection>(op).table_index
          : downCast<LogicalAggregate>(op).aggregate_index;
      for (auto proj_idx : ProjectionIndex::GetIndexes(op.expressions.size())) {
        auto& expr = *op.expressions[proj_idx];
        auto record =
          column_references.find(ColumnBinding(table_index, proj_idx));
        if (record == column_references.end()) {
          //! Not referenced, skip
          continue;
        }
        auto& col = record->second;
        auto& child_columns = col.child_columns;
        if (child_columns.empty()) {
          //! No children of this column are referenced, skip
          continue;
        }
        if (!CarriedColumn(expr)) {
          //! Not a column reference, can't pull up the extract
          continue;
        }
        if (expr.GetReturnType().id() != LogicalTypeId::STRUCT) {
          //! Extract pull up only supported for STRUCT currently
          continue;
        }
        if (col.supports_pushdown_extract == PushdownExtractSupport::DISABLED) {
          //! Already explicitly disabled, don't need to check
          continue;
        }
        if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
            (!downCast<LogicalAggregate>(op).removes_duplicates ||
             (child_columns.size() >=
                StructType::GetChildCount(expr.GetReturnType()) &&
              absl::c_none_of(child_columns, [](const ColumnIndex& child) {
                return child.HasChildren();
              })))) {
          continue;
        }
        if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
          for (auto& struct_extract : col.struct_extracts) {
            for (auto& component : struct_extract.components) {
              component.cast = nullptr;
            }
          }
        }
        col.supports_pushdown_extract = PushdownExtractSupport::ENABLED;
      }
      return;
    }
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("CheckPushdownExtract not supported for LogicalOperatorType::",
                magic_enum::enum_name(op.type)));
  }
}

void RemoveUnusedColumns::RemoveColumnsFromLogicalColumnDataGet(
  LogicalColumnDataGet& get) {
  D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
  if (everything_referenced) {
    return;
  }

  auto column_ids = get.GetColumnIds();
  ClearUnusedExpressions(column_ids, get.table_index);
  ApplySecureViewReplacements();
  get.SetColumnIds(std::move(column_ids));
}

void RemoveUnusedColumns::RemoveColumnsFromLogicalGet(
  LogicalGet& get, std::unique_ptr<LogicalOperator>& op_ref) {
  D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
  if (everything_referenced) {
    return;
  }
  if (!get.function.projection_pushdown) {
    return;
  }

  //! The existing column ids
  auto old_column_ids = get.GetColumnIds();
  //! The newly written column ids (same size as 'original_ids')
  std::vector<ColumnIndex> new_column_ids;
  //! The old index that the new one is based on (same size as 'new_column_ids')
  std::vector<ProjectionIndex> original_ids;
  //! Map of column index to binding, for pushed down struct extracts
  column_index_map<ProjectionIndex> child_map;

  // Create "selection vector" that contains all indices of the old 'column_ids'
  // of the LogicalGet
  //! i.e: This contains all the columns of the table
  std::vector<ProjectionIndex> proj_sel;
  for (auto proj_idx : ProjectionIndex::GetIndexes(old_column_ids.size())) {
    proj_sel.push_back(proj_idx);
  }
  // Create a copy so we can later check the difference between these two:
  //! 1. The set of filtered ids containing only the columns referenced by the
  //! projection expressions (proj_sel)
  //! 2. The set of filtered ids containing columns referenced by either the
  //! projection or the filter expressions (col_sel)
  auto col_sel = proj_sel;
  // Clear unused ids, exclude filter columns that are projected out immediately
  ClearUnusedExpressions(proj_sel, get.table_index, false);

  //! for each filter that was pushed down - convert them into an expression
  std::vector<std::unique_ptr<Expression>> filter_expressions;
  for (auto& entry : get.table_filters) {
    auto filter_idx = entry.GetIndex();
    auto& filter = entry.Filter();
    auto& col_id = get.GetColumnIndex(filter_idx);
    auto column_type = get.GetColumnType(col_id);

    ColumnBinding filter_binding(get.table_index, filter_idx);
    auto column_ref = std::make_unique<BoundColumnRefExpression>(
      std::move(column_type), filter_binding);
    //! Convert the filter to an expression, so we can visit it
    auto& expr_filter = ExpressionFilter::GetExpressionFilter(
      filter, "RemoveUnusedColumns::VisitGet");
    auto filter_expr = expr_filter.ToExpression(*column_ref);
    if (filter_expr->IsScalar()) {
      filter_expr = std::move(column_ref);
    }
    filter_expressions.push_back(std::move(filter_expr));
  }
  for (auto& filter_expression : filter_expressions) {
    //! Now visit the filter to add to the 'column_references'
    VisitExpression(&filter_expression);
  }
  //! The 'column_references' hold references to these expressions, so they have
  //! to stay alive
  std::vector<std::unique_ptr<Expression>> multi_filter_columns;
  for (const auto& filter : get.table_filters.GetMultiColumnFilters()) {
    const auto& expression_filter = ExpressionFilter::GetExpressionFilter(
      *filter, "RemoveUnusedColumns::VisitGet");
    for (const auto& filter_idx : expression_filter.column_indexes) {
      const auto& col_id = get.GetColumnIndex(filter_idx);
      auto column_type = get.GetColumnType(col_id);
      ColumnBinding filter_binding(get.table_index, filter_idx);
      multi_filter_columns.push_back(std::make_unique<BoundColumnRefExpression>(
        std::move(column_type), filter_binding));
    }
  }
  for (auto& column_ref : multi_filter_columns) {
    VisitExpression(&column_ref);
  }

  //! Check with the LogicalGet whether pushdown-extract is supported
  CheckPushdownExtract(get);

  // Clear unused ids, include filter columns that are projected out immediately
  ClearUnusedExpressions(col_sel, get.table_index);

  bool has_pushdown_extract = false;
  // Now set the column ids in the LogicalGet using the "selection vector"
  for (auto& col_sel_idx : col_sel) {
    auto& logical_column_id = old_column_ids[col_sel_idx];
    auto& column_type = get.GetColumnType(logical_column_id);
    auto entry =
      column_references.find(ColumnBinding(get.table_index, col_sel_idx));
    if (entry == column_references.end()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("RemoveUnusedColumns - could not find referenced column"));
    }
    if (entry->second.child_columns.empty() ||
        entry->second.supports_pushdown_extract !=
          PushdownExtractSupport::ENABLED) {
      original_ids.emplace_back(col_sel_idx);
      if (logical_column_id.IsPushdownExtract()) {
        //! RemoveUnusedColumns is also used by other optimizers,
        //! so we have to deal with this case and preserve the PushdownExtract
        //! we created earlier
        D_ASSERT(entry->second.child_columns.empty() ||
                 entry->second.supports_pushdown_extract ==
                   PushdownExtractSupport::DISABLED);
        new_column_ids.emplace_back(logical_column_id);
      } else {
        ColumnIndex new_index(logical_column_id.GetPrimaryIndex(),
                              entry->second.child_columns);
        new_column_ids.emplace_back(std::move(new_index));
      }
      continue;
    }
    auto struct_column_index = logical_column_id.GetPrimaryIndex();

    //! Pushdown Extract is supported, emit a column for every field
    WritePushdownExtractColumns(
      entry->second,
      [&](const ColumnIndex& extract_path,
          optional_ptr<const LogicalType> cast_type) -> ProjectionIndex {
        ColumnIndex new_index(struct_column_index, {extract_path});
        new_index.SetPushdownExtractType(column_type, cast_type);

        const auto [child_entry, is_new] =
          child_map.try_emplace(new_index, new_column_ids.size());
        if (is_new) {
          new_column_ids.emplace_back(std::move(new_index));
          original_ids.emplace_back(col_sel_idx);
        }
        has_pushdown_extract = true;
        return child_entry->second;
      });
  }
  if (new_column_ids.empty()) {
    // this generally means we are only interested in whether or not anything
    // exists in the table (e.g. EXISTS(SELECT * FROM tbl)) in this case, we
    // just scan the row identifier column as it means we do not need to read
    // any of the columns
    auto any_column = get.GetAnyColumn();
    original_ids.emplace_back(any_column);
    new_column_ids.emplace_back(any_column);
  }
  ApplySecureViewReplacements();
  get.SetColumnIds(std::move(new_column_ids));

  // remap table filters so they point towards the new set of ids
  if (get.table_filters.HasFilters() ||
      get.table_filters.HasMultiColumnFilters()) {
    // Build a mapping from old ProjectionIndex -> new ProjectionIndex using
    // original_ids
    irs::containers::FlatHashMap<ProjectionIndex, ProjectionIndex>
      old_to_new_pos;
    old_to_new_pos.reserve(original_ids.size());
    for (idx_t new_pos = 0; new_pos < original_ids.size(); new_pos++) {
      old_to_new_pos[original_ids[new_pos]] = ProjectionIndex(new_pos);
    }
    TableFilterSet remapped_filters;
    for (auto& entry : get.table_filters) {
      auto it = old_to_new_pos.find(entry.GetIndex());
      if (it == old_to_new_pos.end()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("RemoveUnusedColumns: removed a filter column"));
      }
      remapped_filters.PushFilter(it->second, entry.TakeFilter());
    }
    for (const auto& filter : get.table_filters.GetMultiColumnFilters()) {
      auto remapped_filter =
        ExpressionFilter::GetExpressionFilter(
          *filter, "RemoveUnusedColumns::RemoveColumnsFromLogicalGet")
          .Copy();
      for (auto& column_index : remapped_filter->column_indexes) {
        auto it = old_to_new_pos.find(column_index);
        if (it == old_to_new_pos.end()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG(
              "RemoveUnusedColumns: removed a multi-column filter column"));
        }
        column_index = it->second;
      }
      remapped_filters.PushMultiColumnFilter(std::move(remapped_filter));
    }
    get.table_filters = std::move(remapped_filters);
  }

  if (get.function.filter_prune) {
    // Now set the projection cols by matching the "selection vector" that
    // excludes filter columns with the "selection vector" that includes filter
    // columns
    idx_t col_idx = 0;
    get.projection_ids.clear();
    std::vector<ProjectionIndex> filtered_original_ids;
    //! Find matching indices between the proj_sel and the col_sel
    for (auto to_keep : proj_sel) {
      for (; col_idx < col_sel.size(); col_idx++) {
        if (to_keep == col_sel[col_idx]) {
          filtered_original_ids.push_back(to_keep);
          break;
        }
      }
    }
    col_idx = 0;
    for (auto col : filtered_original_ids) {
      for (; col_idx < original_ids.size(); col_idx++) {
        if (original_ids[col_idx] == col) {
          get.projection_ids.emplace_back(col_idx);
        } else if (original_ids[col_idx] > col) {
          break;
        }
      }
    }
    if (get.projection_ids.empty() && !col_sel.empty() &&
        get.GetAnyColumn() == COLUMN_IDENTIFIER_EMPTY) {
      // every remaining column only feeds a table filter (e.g. count(*) with a
      // pushed filter): an empty projection_ids means "no pruning", so express
      // the empty output explicitly through the empty virtual column. The scan
      // then reads the filter columns without emitting them, and a filter later
      // proven always-true leaves a pure count-only scan behind.
      auto empty_idx = get.AddColumnId(COLUMN_IDENTIFIER_EMPTY);
      get.projection_ids.push_back(empty_idx);
    }
  }

  if (has_pushdown_extract && !filter_expressions.empty()) {
    // if we have performed pushdown extract and we have filter expressions we
    // might have adjusted the filter expressions remove the table filters and
    // push a filter, then try to re-push the filters with the new set of
    // projections
    std::unique_ptr<LogicalOperator> filter = std::make_unique<LogicalFilter>();
    filter->expressions = std::move(filter_expressions);
    filter->children.push_back(std::move(op_ref));
    get.table_filters.ClearFilters();

    // try to push filters back into the table scan
    FilterPushdown pushdown(optimizer);
    op_ref = pushdown.Rewrite(std::move(filter));
    // if the filters could not be pushed back into the scan, the columns
    // referenced by the remaining filter have to be included in the output of
    // the scan. Since the projection can only prune columns when it projects
    // out fewer columns than are scanned (see
    // TableFunctionInitInput::CanRemoveFilterColumns), we fall back to
    // outputting all columns in scan order
    if (op_ref->type == LogicalOperatorType::LOGICAL_FILTER) {
      get.projection_ids.clear();
    }
    return;
  }
}

CTERefPruner::CTERefPruner(
  const TableIndex cte_index,
  const irs::containers::FlatHashSet<ProjectionIndex>& columns)
  : referenced_columns(own_referenced_columns) {
  own_referenced_columns.emplace(cte_index, columns);
}

void CTERefPruner::VisitOperator(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto& cte_ref = downCast<LogicalCTERef>(op);
    auto pruned_cte = referenced_columns.find(cte_ref.cte_index);
    if (pruned_cte == referenced_columns.end()) {
      return;
    }
    auto& kept_columns = pruned_cte->second;
    // We have to regenerate the chunk_types of the CTE reference to only
    // include the referenced columns/ Otherwise, we would run into issues
    // during execution.
    std::vector<LogicalType> types;
    // We only prune, never reorder, so we can keep track of the new column
    // indices by counting how many columns we skipped.
    idx_t skipped = 0;
    for (idx_t i = 0; i < cte_ref.chunk_types.size(); i++) {
      if (kept_columns.find(ProjectionIndex(i)) != kept_columns.end()) {
        // This column is referenced, keep it and add any necessary binding
        // replacements for the skipped columns if necessary.
        types.push_back(cte_ref.chunk_types[i]);
        if (skipped > 0) {
          ColumnBinding source_binding(cte_ref.table_index, ProjectionIndex(i));
          ColumnBinding target_binding(cte_ref.table_index,
                                       ProjectionIndex(i - skipped));
          binding_replacements.emplace_back(source_binding, target_binding);
          projection_map_replacements[source_binding] = {target_binding};
        }
      } else {
        projection_map_replacements[ColumnBinding(cte_ref.table_index,
                                                  ProjectionIndex(i))]
          .clear();
        skipped++;
      }
    }
    cte_ref.types = std::move(types);
    cte_ref.chunk_types = cte_ref.types;
  }
  for (idx_t child_index = 0; child_index < op.children.size(); child_index++) {
    auto old_child_bindings = op.children[child_index]->GetColumnBindings();
    VisitOperator(*op.children[child_index]);
    if (op.HasProjectionMap()) {
      RemapPrunedProjectionMap(op, child_index, old_child_bindings,
                               projection_map_replacements);
    }
  }
  VisitOperatorExpressions(op);
}

bool BaseColumnPruner::HandleFieldExtract(
  std::unique_ptr<Expression>& expr_p, ColumnIndex field,
  optional_ptr<BoundColumnRefExpression>& colref,
  std::reference_wrapper<ColumnIndex>& path_ref,
  std::vector<ReferencedExtractComponent>& expressions) {
  auto& child =
    downCast<BoundFunctionExpression>(*expr_p).GetChildrenMutable()[0];
  if (child->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    colref = &downCast<BoundColumnRefExpression>(*child);
  } else if (!HandleExtractRecursive(child, colref, path_ref, expressions)) {
    // not a column reference - and not an extract from one either
    return false;
  }
  auto& path = path_ref.get();
  path.AddChildIndex(std::move(field));
  path_ref = path.GetChildIndex(0);

  expressions.emplace_back(expr_p);
  return true;
}

bool BaseColumnPruner::HandleExtractRecursive(
  std::unique_ptr<Expression>& expr_p,
  optional_ptr<BoundColumnRefExpression>& colref,
  std::reference_wrapper<ColumnIndex>& path_ref,
  std::vector<ReferencedExtractComponent>& expressions) {
  auto& expr = *expr_p;
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  if (function.Function().GetName() != "struct_extract_at" &&
      function.Function().GetName() != "struct_extract" &&
      function.Function().GetName() != "array_extract" &&
      function.Function().GetName() != "variant_extract") {
    return false;
  }
  if (!function.BindInfo()) {
    return false;
  }
  auto& child = function.GetChildrenMutable()[0];
  auto child_type = child->GetReturnType().id();
  switch (child_type) {
    case LogicalTypeId::STRUCT:
      return HandleFieldExtract(
        expr_p,
        ColumnIndex(
          downCast<StructExtractBindData>(*function.BindInfo()).index),
        colref, path_ref, expressions);
    case LogicalTypeId::VARIANT: {
      const auto& component =
        downCast<VariantExtractBindData>(*function.BindInfo()).component;
      //! We don't push down variant extract on ARRAY values
      return component.lookup_mode == VariantChildLookupMode::BY_KEY &&
             HandleFieldExtract(expr_p, ColumnIndex(component.key), colref,
                                path_ref, expressions);
    }
    default:
      return false;
  }
}

bool BaseColumnPruner::HandleExtractExpression(
  std::unique_ptr<Expression>* expression,
  optional_ptr<std::unique_ptr<Expression>> cast_expression) {
  optional_ptr<BoundColumnRefExpression> colref;
  std::vector<ReferencedExtractComponent> expressions;

  ColumnIndex path(0);
  std::reference_wrapper<ColumnIndex> path_ref(path);
  if (!HandleExtractRecursive(*expression, colref, path_ref, expressions)) {
    return false;
  }
  if (cast_expression) {
    auto& top_level = expressions.back();
    top_level.cast = cast_expression;
    path_ref.get().SetType((*cast_expression)->GetReturnType());
  }

  AddBinding(*colref, path.GetChildIndex(0), expressions);
  return true;
}

void BaseColumnPruner::MergeChildColumns(
  std::vector<ColumnIndex>& current_child_columns,
  ColumnIndex& new_child_column) {
  if (current_child_columns.empty()) {
    // there's already a reference to the full column - we can't extract only a
    // subfield skip struct projection pushdown
    return;
  }
  // if we are already extract sub-fields, add it (if it is not there yet)
  for (auto& binding : current_child_columns) {
    if (binding.HasPrimaryIndex()) {
      if (!new_child_column.HasPrimaryIndex()) {
        continue;
      }
      if (binding.GetPrimaryIndex() != new_child_column.GetPrimaryIndex()) {
        continue;
      }
    } else {
      if (new_child_column.HasPrimaryIndex()) {
        continue;
      }
      if (binding.GetFieldName() != new_child_column.GetFieldName()) {
        continue;
      }
    }
    // found a match: sub-field is already projected
    // check if we have child columns
    auto& nested_child_columns = binding.GetChildIndexesMutable();
    if (!new_child_column.HasChildren()) {
      // new child is a reference to a full column - clear any existing bindings
      // (if any)
      nested_child_columns.clear();
    } else {
      // new child has a sub-reference - merge recursively
      D_ASSERT(new_child_column.ChildIndexCount() == 1);
      MergeChildColumns(nested_child_columns,
                        new_child_column.GetChildIndex(0));
    }
    return;
  }
  // this child column is not projected yet - add it in
  current_child_columns.push_back(std::move(new_child_column));
}

ReferencedColumn& BaseColumnPruner::AddBinding(BoundColumnRefExpression& col,
                                               ColumnIndex child_column) {
  const auto [entry, is_new] = column_references.try_emplace(col.Binding());
  auto& column = entry->second;
  column.bindings.push_back(col);
  if (is_new) {
    column.child_columns.push_back(std::move(child_column));
  } else {
    MergeChildColumns(column.child_columns, child_column);
  }
  if (mode == BaseColumnPrunerMode::DISABLE_PUSHDOWN_EXTRACT) {
    //! Any child referenced after this mode is set disables PUSHDOWN_EXTRACT
    column.supports_pushdown_extract = PushdownExtractSupport::DISABLED;
  }
  return column;
}

void ReferencedColumn::AddPath(const ColumnIndex& path) {
  if (child_columns.empty()) {
    //! Full field already referenced, won't use struct field projection
    //! pushdown at all
    return;
  }
  path.VerifySinglePath();

  auto res = FindShortestMatchingPath(unique_paths, path);
  auto entry = res.first;
  if (entry != unique_paths.end()) {
    //! The parent path already exists, don't add the new path
    return;
  }

  //! No parent path exists, but child paths could already be added, remove them
  //! if they exist
  auto it = unique_paths.begin();
  for (; it != unique_paths.end();) {
    auto& unique_path = *it;
    if (unique_path.IsChildPathOf(path)) {
      auto current = it;
      it++;
      unique_paths.erase(current);
    } else {
      it++;
    }
  }
  //! Finally add the new path to the map
  unique_paths.emplace(path);
}

void BaseColumnPruner::AddBinding(
  BoundColumnRefExpression& col, ColumnIndex child_column,
  const std::vector<ReferencedExtractComponent>& parent) {
  //! Save a reference to the top-level struct extract, so we can potentially
  //! replace it later
  auto& referenced_column = AddBinding(col, child_column);

  //! NOTE: this path does not contain the column index of the root,
  //! i.e 's.a' will just be a ColumnIndex with the index of 'a', without
  //! children
  referenced_column.AddPath(child_column);
  referenced_column.struct_extracts.emplace_back(
    parent, referenced_column.bindings.size() - 1, std::move(child_column));
}

void BaseColumnPruner::AddBinding(BoundColumnRefExpression& col) {
  // the whole column is referenced - clear any sub-references
  auto& column = column_references[col.Binding()];
  column.bindings.push_back(col);
  column.child_columns.clear();
}

static bool TryGetCastChild(std::unique_ptr<Expression>& expr,
                            bool moves_failing_casts,
                            optional_ptr<std::unique_ptr<Expression>>& child) {
  if (!BoundCastExpression::IsCast(*expr)) {
    return false;
  }
  auto& cast = downCast<BoundFunctionExpression>(*expr);
  if (BoundCastExpression::IsTryCast(cast) ||
      (cast.CanThrow() && !moves_failing_casts)) {
    return false;
  }

  child = BoundCastExpression::ChildMutable(cast);
  return true;
}

static bool IsUnfilteredAggregate(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE &&
         !downCast<BoundAggregateExpression>(expr).GetFilter();
}

void BaseColumnPruner::VisitExpression(
  std::unique_ptr<Expression>* expression) {
  //! Check if this is a struct extract wrapped in a cast
  optional_ptr<std::unique_ptr<Expression>> cast_child;
  if (TryGetCastChild(*expression, moves_failing_casts, cast_child)) {
    if (HandleExtractExpression(cast_child.get(), expression)) {
      // already handled
      return;
    }
  }

  //! Check if this is a struct extract
  if (HandleExtractExpression(expression)) {
    // already handled
    return;
  }
  // recurse
  const bool moves_here = moves_failing_casts;
  moves_failing_casts = moves_here && IsUnfilteredAggregate(**expression);
  LogicalOperatorVisitor::VisitExpression(expression);
  moves_failing_casts = moves_here;
}

std::unique_ptr<Expression> BaseColumnPruner::VisitReplace(
  BoundColumnRefExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  // add a reference to the entire column
  AddBinding(expr);
  return nullptr;
}

std::unique_ptr<Expression> BaseColumnPruner::VisitReplace(
  BoundReferenceExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  // BoundReferenceExpression should not be used here yet, they only belong in
  // the physical plan
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("BoundReferenceExpression should not be used here yet!"));
}

}  // namespace duckdb
