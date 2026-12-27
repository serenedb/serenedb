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

#include "iresearch/optimizer/join_filter_pushdown_optimizer.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/common/reference_map.hpp"
#include "iresearch/execution/operator/join/join_filter_pushdown.hpp"
#include "iresearch/execution/operator/join/physical_comparison_join.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/scalar/compressed_materialization_utils.hpp"
#include "iresearch/function/scalar/struct_utils.hpp"
#include "iresearch/optimizer/cte_inlining.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_any_join.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_set_operation.hpp"
#include "iresearch/planner/operator/logical_unnest.hpp"
#include "iresearch/planner/operator/logical_window.hpp"
#include "iresearch/planner/unique_keys.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct FilterTarget {
  FilterTarget(LogicalOperator& op,
               std::vector<JoinFilterPushdownColumn> columns)
    : op(op), columns(std::move(columns)) {}

  LogicalOperator& op;
  std::vector<JoinFilterPushdownColumn> columns;
};

JoinFilterPushdownOptimizer::JoinFilterPushdownOptimizer(Optimizer& optimizer)
  : optimizer(optimizer) {}

static bool IsJoinFilterPushdownIntegralType(const LogicalType& type) {
  return type.IsIntegral() && GetTypeIdSize(type.InternalType()) <=
                                GetTypeIdSize(PhysicalType::INT64);
}

static bool IsJoinFilterPushdownIntegralCast(const LogicalType& src,
                                             const LogicalType& tgt) {
  return IsJoinFilterPushdownIntegralType(src) &&
         IsJoinFilterPushdownIntegralType(tgt);
}

static bool IsJoinFilterPushdownVariantIntegralCast(const LogicalType& src,
                                                    const LogicalType& tgt) {
  if (src.id() == LogicalTypeId::VARIANT) {
    return IsJoinFilterPushdownIntegralType(tgt);
  }
  if (tgt.id() == LogicalTypeId::VARIANT) {
    return IsJoinFilterPushdownIntegralType(src);
  }
  return false;
}

struct JoinFilterExpressionPath {
  ColumnBinding binding;
  JoinFilterPushdownMode mode = JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION;
  std::unique_ptr<Expression> input_expression;
  bool has_struct_extract = false;
  bool passes_compression = false;
};

static void CopyJoinFilterExpression(const Expression& expr,
                                     JoinFilterExpressionPath& path) {
  auto result = expr.Copy();
  downCast<BoundFunctionExpression>(*result).GetChildrenMutable()[0] =
    std::move(path.input_expression);
  path.input_expression = std::move(result);
}

static bool PushdownJoinFilterExpressionInternal(const Expression& expr,
                                                 JoinFilterExpressionPath& path,
                                                 bool allow_struct = false) {
  const auto& return_type = expr.GetReturnType();
  if (return_type.IsNested() && return_type.id() != LogicalTypeId::VARIANT &&
      !(allow_struct && StructType::IsStruct(return_type))) {
    return false;
  }
  if (return_type.id() == LogicalTypeId::INTERVAL || expr.IsVolatile()) {
    return false;
  }
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_COLUMN_REF: {
      auto& colref = downCast<BoundColumnRefExpression>(expr);
      if (colref.Depth() != 0) {
        return false;
      }
      path.binding = colref.Binding();
      path.input_expression =
        std::make_unique<BoundReferenceExpression>(return_type, idx_t(0));
      return true;
    }
    case ExpressionClass::BOUND_FUNCTION: {
      auto& function = downCast<BoundFunctionExpression>(expr);
      if (!BoundCastExpression::IsCast(expr)) {
        idx_t child_idx;
        if (TryGetStructExtractChildIndex(function, child_idx) &&
            !function.GetChildren().empty() &&
            StructType::IsStruct(function.GetChildren()[0]->GetReturnType())) {
          if (!PushdownJoinFilterExpressionInternal(*function.GetChildren()[0],
                                                    path, true)) {
            return false;
          }
          path.has_struct_extract = true;
        } else {
          const bool is_compression =
            CMUtils::GetExpressionType(function) != CMExpressionType::NONE;
          const bool changes_form =
            is_compression ||
            (function.Function().GetName() == "variant_normalize" &&
             function.GetChildren().size() == 1);
          if (!changes_form || !PushdownJoinFilterExpressionInternal(
                                 *function.GetChildren()[0], path)) {
            return false;
          }
          path.passes_compression = path.passes_compression || is_compression;
        }
      } else {
        const auto& source =
          BoundCastExpression::Child(function).GetReturnType();
        const auto& target = function.GetReturnType();
        if ((!IsJoinFilterPushdownIntegralCast(source, target) &&
             !IsJoinFilterPushdownVariantIntegralCast(source, target)) ||
            !PushdownJoinFilterExpressionInternal(
              BoundCastExpression::Child(function), path)) {
          return false;
        }
        if (target.id() == LogicalTypeId::VARIANT) {
          path.mode = JoinFilterPushdownMode::STORAGE_ONLY;
        }
      }
      CopyJoinFilterExpression(expr, path);
      return true;
    }
    default:
      return false;
  }
}

static bool RuntimeFilterInputMatchesType(const Expression& expr,
                                          const LogicalType& type) {
  bool found_reference = false;
  bool matches = true;
  ExpressionIterator::VisitExpressionClass(
    expr, ExpressionClass::BOUND_REF, [&](const Expression& child) {
      found_reference = true;
      auto& ref = downCast<BoundReferenceExpression>(child);
      matches &= ref.Index() == 0 && ref.GetReturnType() == type;
    });
  return found_reference && matches;
}

static bool RuntimeFilterInputIsCompressed(const Expression& expr) {
  bool result = false;
  ExpressionIterator::VisitExpressionClass(
    expr, ExpressionClass::BOUND_FUNCTION, [&](const Expression& child) {
      const auto type = CMUtils::GetExpressionType(child);
      result |= type == CMExpressionType::COMPRESS ||
                type == CMExpressionType::DECOMPRESS;
    });
  return result;
}

static bool RuntimeFilterInputHasStructExtract(const Expression& expr) {
  bool result = false;
  ExpressionIterator::VisitExpressionClass(
    expr, ExpressionClass::BOUND_FUNCTION, [&](const Expression& child) {
      idx_t child_idx;
      result |= TryGetStructExtractChildIndex(
        downCast<BoundFunctionExpression>(child), child_idx);
    });
  return result;
}

bool JoinFilterPushdownUtil::PushdownJoinFilterExpression(
  const Expression& expr, JoinFilterPushdownColumn& filter) {
  JoinFilterExpressionPath path;
  if (!PushdownJoinFilterExpressionInternal(expr, path,
                                            bool(filter.input_expression))) {
    return false;
  }
  if (filter.input_expression &&
      !RuntimeFilterInputMatchesType(*filter.input_expression,
                                     expr.GetReturnType())) {
    return false;
  }
  const auto storage_only = path.mode == JoinFilterPushdownMode::STORAGE_ONLY ||
                            filter.mode == JoinFilterPushdownMode::STORAGE_ONLY;
  if (storage_only &&
      (path.has_struct_extract ||
       (filter.input_expression &&
        RuntimeFilterInputHasStructExtract(*filter.input_expression)))) {
    return false;
  }
  filter.probe_column_index = path.binding;
  filter.passes_compression =
    filter.passes_compression || path.passes_compression;
  if (storage_only) {
    filter.mode = JoinFilterPushdownMode::STORAGE_ONLY;
    filter.input_expression.reset();
    return true;
  }
  if (filter.input_expression) {
    auto combined = filter.input_expression->Copy();
    ExpressionFilter::ReplaceExpressionRecursive(combined,
                                                 *path.input_expression);
    CMUtils::RemoveCompression(combined);
    filter.input_expression = std::move(combined);
  } else {
    filter.input_expression = std::move(path.input_expression);
  }
  return true;
}

bool JoinFilterPushdownUtil::JoinTypeIsSupported(JoinType join_type) {
  switch (join_type) {
    case JoinType::MARK:
    case JoinType::SINGLE:
    case JoinType::LEFT:
    case JoinType::OUTER:
    case JoinType::ANTI:
    case JoinType::RIGHT_ANTI:
      // cannot generate join filters for these join types
      // mark/single - cannot change cardinality of probe side
      // left/outer always need to include every row from probe side
      // anti - the probe rows without a match are the result
      // right_anti - join filters are generated (see CanGenerateJoinFilters),
      // but the build side optimizer, which asks this function as well, decides
      // about them on its own
      return false;
    default:
      return true;
  }
}

bool JoinFilterPushdownUtil::IsRangeComparison(ExpressionType comparison) {
  switch (comparison) {
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return true;
    default:
      return false;
  }
}

static bool IsSameFilterOfAnyColumn(const JoinFilterPushdownColumn& a,
                                    const JoinFilterPushdownColumn& b) {
  return a.join_filter_idx == b.join_filter_idx && a.mode == b.mode &&
         a.storage_type == b.storage_type &&
         bool(a.input_expression) == bool(b.input_expression) &&
         (!a.input_expression ||
          a.input_expression->Equals(*b.input_expression));
}

using filter_equality_graph_t =
  column_binding_map_t<std::vector<ColumnBinding>>;

enum class FilterTargetMode : uint8_t {
  SCANS,
  CTE_REFERENCES,
};

class FilterTargetFinder {
 public:
  explicit FilterTargetFinder(
    FilterTargetMode mode,
    EqualityPropagation equality_propagation = EqualityPropagation::DISABLED,
    bool cross_secure_views = false, bool for_scan_order = false,
    bool stop_at_breakers = false)
    : mode(mode),
      equality_propagation(equality_propagation),
      cross_secure_views(cross_secure_views),
      for_scan_order(for_scan_order),
      stop_at_breakers(stop_at_breakers) {}

  void Find(LogicalOperator& op,
            const std::vector<JoinFilterPushdownColumn>& columns,
            std::vector<FilterTarget>& targets) {
    FindTargets(op, FilterColumns(columns), targets);
  }

  void FindBelow(LogicalOperator& producer,
                 const std::vector<JoinFilterPushdownColumn>& columns,
                 std::vector<FilterTarget>& targets) {
    if (producer.HasOwnVolatileExpressions()) {
      return;
    }
    if (producer.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
      FindTargets(*producer.children[0], FilterColumns(columns), targets);
      return;
    }
    std::vector<JoinFilterPushdownColumn> group_columns;
    PushdownAggregateColumns(downCast<LogicalAggregate>(producer), columns,
                             group_columns);
    FindTargets(*producer.children[0], FilterColumns(group_columns), targets);
  }

 private:
  //! Borrowed for synchronous traversal; remapped columns start without an
  //! expansion region.
  struct FilterColumns {
    explicit FilterColumns(
      const std::vector<JoinFilterPushdownColumn>& columns,
      optional_ptr<const filter_equality_graph_t> expanded_for = nullptr)
      : columns(columns), expanded_for(expanded_for) {}

    const std::vector<JoinFilterPushdownColumn>& columns;
    const optional_ptr<const filter_equality_graph_t> expanded_for;
  };

  void FindTargets(LogicalOperator& op, const FilterColumns& state,
                   std::vector<FilterTarget>& targets);
  void FindJoinFilterTargets(LogicalOperator& op, const FilterColumns& state,
                             std::vector<FilterTarget>& targets);
  void FindSetOperationFilterTargets(
    LogicalSetOperation& setop,
    const std::vector<JoinFilterPushdownColumn>& columns,
    std::vector<FilterTarget>& targets);
  void FindWindowFilterTargets(
    LogicalWindow& window, const std::vector<JoinFilterPushdownColumn>& columns,
    std::vector<FilterTarget>& targets);
  void FindScanFilterTargets(
    LogicalGet& get, const std::vector<JoinFilterPushdownColumn>& columns,
    std::vector<FilterTarget>& targets) const;
  static void AcceptColumn(const JoinFilterPushdownColumn& column,
                           const LogicalType& storage_type,
                           std::vector<JoinFilterPushdownColumn>& accepted);
  static void PushdownProjectionColumns(
    LogicalProjection& proj,
    const std::vector<JoinFilterPushdownColumn>& columns,
    std::vector<JoinFilterPushdownColumn>& projected_columns);
  static void PushdownAggregateColumns(
    LogicalAggregate& aggr,
    const std::vector<JoinFilterPushdownColumn>& columns,
    std::vector<JoinFilterPushdownColumn>& group_columns);
  static std::vector<JoinFilterPushdownColumn> ExpandEquivalentFilterColumns(
    const filter_equality_graph_t& equalities,
    const std::vector<JoinFilterPushdownColumn>& columns);
  static void AddFilterEquality(filter_equality_graph_t& equalities,
                                ColumnBinding lhs, ColumnBinding rhs);
  static void CollectJoinFilterEqualities(const LogicalComparisonJoin& join,
                                          filter_equality_graph_t& equalities);
  static bool FilterTargetPreservesLeftInput(JoinType type);
  static bool FilterTargetPreservesRightInput(JoinType type);

  const filter_equality_graph_t& GetEqualities(const LogicalOperator& op);
  void CollectEqualities(const LogicalOperator& op,
                         const std::shared_ptr<filter_equality_graph_t>& graph);
  bool CanSkipSubtree(const LogicalOperator& op);

 private:
  const FilterTargetMode mode;
  const EqualityPropagation equality_propagation;
  const bool cross_secure_views;
  const bool for_scan_order;
  //! Reach only the scans of the pipeline the producer of the filter reads from
  const bool stop_at_breakers;
  reference_map_t<const LogicalOperator, bool> skippable_subtrees;
  reference_map_t<const LogicalOperator,
                  std::shared_ptr<filter_equality_graph_t>>
    equality_graphs;
};

void FilterTargetFinder::PushdownProjectionColumns(
  LogicalProjection& proj, const std::vector<JoinFilterPushdownColumn>& columns,
  std::vector<JoinFilterPushdownColumn>& projected_columns) {
  projected_columns.reserve(columns.size());
  for (auto& filter : columns) {
    if (filter.probe_column_index.table_index != proj.table_index) {
      continue;
    }
    auto candidate = filter.Copy();
    auto& expr = proj.GetExpression(candidate.probe_column_index);
    if (!JoinFilterPushdownUtil::PushdownJoinFilterExpression(expr,
                                                              candidate)) {
      continue;
    }
    projected_columns.push_back(std::move(candidate));
  }
}

static optional_ptr<const Expression> FindBoundedInput(
  const LogicalAggregate& aggr, const JoinFilterPushdownColumn& filter) {
  if (filter.probe_column_index.table_index != aggr.aggregate_index ||
      aggr.expressions.size() != 1 || aggr.grouping_sets.size() > 1 ||
      !JoinFilterPushdownUtil::IsRangeComparison(filter.comparison)) {
    return nullptr;
  }
  const bool has_upper_bound =
    filter.comparison == ExpressionType::COMPARE_LESSTHAN ||
    filter.comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO;
  auto& value = downCast<BoundAggregateExpression>(*aggr.expressions[0]);
  const auto matches = value.Function().GetName() ==
                         (has_upper_bound ? MinFun::Name : MaxFun::Name) &&
                       value.GetChildren().size() == 1 && !value.GetFilter();
  return matches ? value.GetChildren()[0].get() : nullptr;
}

void FilterTargetFinder::PushdownAggregateColumns(
  LogicalAggregate& aggr, const std::vector<JoinFilterPushdownColumn>& columns,
  std::vector<JoinFilterPushdownColumn>& group_columns) {
  for (auto& filter : columns) {
    if (auto input = FindBoundedInput(aggr, filter)) {
      auto candidate = filter.Copy();
      if (JoinFilterPushdownUtil::PushdownJoinFilterExpression(*input,
                                                               candidate)) {
        group_columns.push_back(std::move(candidate));
      }
      continue;
    }
    if (filter.probe_column_index.table_index != aggr.group_index) {
      continue;
    }
    const auto group_index = filter.probe_column_index.column_index;
    bool present_in_all = true;
    for (auto& grouping_set : aggr.grouping_sets) {
      present_in_all &= grouping_set.count(group_index) != 0;
    }
    if (!present_in_all) {
      continue;
    }
    auto candidate = filter.Copy();
    auto& expr = aggr.GetGroupExpression(group_index);
    if (!JoinFilterPushdownUtil::PushdownJoinFilterExpression(expr,
                                                              candidate)) {
      continue;
    }
    group_columns.push_back(std::move(candidate));
  }
}

void FilterTargetFinder::AddFilterEquality(filter_equality_graph_t& equalities,
                                           ColumnBinding lhs,
                                           ColumnBinding rhs) {
  equalities[lhs].push_back(rhs);
  equalities[rhs].push_back(lhs);
}

void FilterTargetFinder::CollectJoinFilterEqualities(
  const LogicalComparisonJoin& join, filter_equality_graph_t& equalities) {
  for (auto& condition : join.conditions) {
    if (!condition.IsComparison() ||
        condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
        condition.GetLHS().GetExpressionClass() !=
          ExpressionClass::BOUND_COLUMN_REF ||
        condition.GetRHS().GetExpressionClass() !=
          ExpressionClass::BOUND_COLUMN_REF) {
      continue;
    }
    auto& lhs = downCast<BoundColumnRefExpression>(condition.GetLHS());
    auto& rhs = downCast<BoundColumnRefExpression>(condition.GetRHS());
    if (lhs.Depth() == 0 && rhs.Depth() == 0 &&
        lhs.GetReturnType() == rhs.GetReturnType()) {
      AddFilterEquality(equalities, lhs.Binding(), rhs.Binding());
    }
  }
}

void FilterTargetFinder::AcceptColumn(
  const JoinFilterPushdownColumn& column, const LogicalType& storage_type,
  std::vector<JoinFilterPushdownColumn>& accepted) {
  if (storage_type.id() == LogicalTypeId::VARIANT &&
      column.mode == JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION &&
      RuntimeFilterCastUtil::GetRuntimeFilterInputType(column, storage_type)
          .id() == LogicalTypeId::VARIANT) {
    return;
  }
  auto candidate = column.Copy();
  candidate.storage_type = storage_type;
  if (absl::c_none_of(accepted, [&](const JoinFilterPushdownColumn& other) {
        return other.probe_column_index == candidate.probe_column_index &&
               IsSameFilterOfAnyColumn(other, candidate);
      })) {
    accepted.push_back(std::move(candidate));
  }
}

void FilterTargetFinder::FindScanFilterTargets(
  LogicalGet& get, const std::vector<JoinFilterPushdownColumn>& columns,
  std::vector<FilterTarget>& targets) const {
  if ((for_scan_order ? !get.function.set_scan_order
                      : !get.function.filter_pushdown) ||
      get.ordinality_idx.IsValid() || get.extra_info.sample_options) {
    return;
  }
  std::vector<JoinFilterPushdownColumn> accepted_columns;
  for (auto& column : columns) {
    if (column.probe_column_index.table_index != get.table_index) {
      continue;
    }
    const auto& column_index = get.GetColumnIndex(column.probe_column_index);
    if (get.function.supports_pushdown_type &&
        !get.function.supports_pushdown_type(*get.bind_data,
                                             column_index.GetPrimaryIndex())) {
      continue;
    }
    const auto& storage_type = get.GetColumnType(column_index);
    if (column.input_expression &&
        (!RuntimeFilterInputMatchesType(*column.input_expression,
                                        storage_type) ||
         RuntimeFilterInputIsCompressed(*column.input_expression))) {
      continue;
    }
    AcceptColumn(column, storage_type, accepted_columns);
  }
  if (!accepted_columns.empty()) {
    targets.emplace_back(get, std::move(accepted_columns));
  }
}

void FilterTargetFinder::FindSetOperationFilterTargets(
  LogicalSetOperation& setop,
  const std::vector<JoinFilterPushdownColumn>& columns,
  std::vector<FilterTarget>& targets) {
  for (auto& child : setop.children) {
    std::vector<JoinFilterPushdownColumn> child_columns;
    child_columns.reserve(columns.size());
    const auto child_bindings = child->GetColumnBindings();
    for (auto& filter : columns) {
      if (filter.probe_column_index.table_index != setop.table_index) {
        continue;
      }
      auto candidate = filter.Copy();
      candidate.probe_column_index =
        child_bindings[filter.probe_column_index.column_index];
      child_columns.push_back(std::move(candidate));
    }
    FindTargets(*child, FilterColumns(child_columns), targets);
    if (setop.type == LogicalOperatorType::LOGICAL_EXCEPT) {
      break;
    }
  }
}

bool FilterTargetFinder::FilterTargetPreservesLeftInput(JoinType type) {
  switch (type) {
    case JoinType::INNER:
    case JoinType::LEFT:
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::MARK:
    case JoinType::SINGLE:
      return true;
    default:
      // Filtering a NULL-generating input can create new unmatched rows.
      return false;
  }
}

bool FilterTargetFinder::FilterTargetPreservesRightInput(JoinType type) {
  switch (type) {
    case JoinType::RIGHT:
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
      return true;
    default:
      return false;
  }
}

const filter_equality_graph_t& FilterTargetFinder::GetEqualities(
  const LogicalOperator& op) {
  auto& graph = equality_graphs[op];
  if (!graph) {
    graph = std::make_shared<filter_equality_graph_t>();
    CollectEqualities(op, graph);
  }
  return *graph;
}

bool FilterTargetFinder::CanSkipSubtree(const LogicalOperator& op) {
  auto entry = skippable_subtrees.find(op);
  if (entry != skippable_subtrees.end()) {
    return entry->second;
  }
  const auto result =
    op.type != LogicalOperatorType::LOGICAL_CTE_REF &&
    op.type != LogicalOperatorType::LOGICAL_RECURSIVE_CTE &&
    !op.HasOwnSideEffects() && !op.HasOwnVolatileExpressions() &&
    absl::c_all_of(op.children,
                   [&](const std::unique_ptr<LogicalOperator>& child) {
                     return CanSkipSubtree(*child);
                   });
  skippable_subtrees.emplace(op, result);
  return result;
}

void FilterTargetFinder::CollectEqualities(
  const LogicalOperator& op,
  const std::shared_ptr<filter_equality_graph_t>& graph) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalComparisonJoin>(op);
      if (join.join_type != JoinType::INNER) {
        return;
      }
      CollectJoinFilterEqualities(join, *graph);
      break;
    }
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      break;
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      auto& projection = downCast<LogicalProjection>(op);
      for (idx_t i = 0; i < projection.expressions.size(); i++) {
        auto& expr = *projection.expressions[i];
        if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
          continue;
        }
        auto& column = downCast<BoundColumnRefExpression>(expr);
        if (column.Depth() == 0) {
          AddFilterEquality(
            *graph, ColumnBinding(projection.table_index, ProjectionIndex(i)),
            column.Binding());
        }
      }
      break;
    }
    default:
      return;
  }
  equality_graphs.emplace(op, graph);
  for (auto& child : op.children) {
    CollectEqualities(*child, graph);
  }
}

// The traversal borrows only from its immutable input columns, never from the
// growing worklist. Copies become owned filter columns only after equality
// expansion has finished.
struct EquivalentFilterColumn {
  std::reference_wrapper<const JoinFilterPushdownColumn> source;
  ColumnBinding binding;

  struct Hash {
    hash_t operator()(const EquivalentFilterColumn& column) const {
      auto& source = column.source.get();
      auto result = CombineHash(duckdb::Hash(source.join_filter_idx),
                                ColumnBindingHashFunction()(column.binding));
      result = CombineHash(result, source.storage_type.Hash());
      result = CombineHash(result, duckdb::Hash(uint8_t(source.mode)));
      return source.input_expression
               ? CombineHash(result, source.input_expression->Hash())
               : result;
    }
  };
  struct Equality {
    bool operator()(const EquivalentFilterColumn& a,
                    const EquivalentFilterColumn& b) const {
      return a.binding == b.binding &&
             IsSameFilterOfAnyColumn(a.source.get(), b.source.get());
    }
  };
};

std::vector<JoinFilterPushdownColumn>
FilterTargetFinder::ExpandEquivalentFilterColumns(
  const filter_equality_graph_t& equalities,
  const std::vector<JoinFilterPushdownColumn>& columns) {
  D_ASSERT(!equalities.empty());
  std::vector<EquivalentFilterColumn> pending;
  irs::containers::FlatHashSet<EquivalentFilterColumn,
                               EquivalentFilterColumn::Hash,
                               EquivalentFilterColumn::Equality>
    seen;
  for (auto& column : columns) {
    EquivalentFilterColumn initial{column, column.probe_column_index};
    if (seen.insert(initial).second) {
      pending.push_back(initial);
    }
  }
  for (idx_t i = 0; i < pending.size(); i++) {
    auto entry = equalities.find(pending[i].binding);
    if (entry == equalities.end()) {
      continue;
    }
    for (auto& binding : entry->second) {
      auto inferred = pending[i];
      inferred.binding = binding;
      if (seen.insert(inferred).second) {
        pending.push_back(inferred);
      }
    }
  }
  std::vector<JoinFilterPushdownColumn> result;
  result.reserve(pending.size());
  for (auto& column : pending) {
    auto inferred = column.source.get().Copy();
    inferred.probe_column_index = column.binding;
    result.push_back(std::move(inferred));
  }
  return result;
}

void FilterTargetFinder::FindJoinFilterTargets(
  LogicalOperator& op, const FilterColumns& state,
  std::vector<FilterTarget>& targets) {
  const auto inner =
    op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
    downCast<LogicalComparisonJoin>(op).join_type == JoinType::INNER;
  if (!inner) {
    const auto join_type = downCast<LogicalComparisonJoin>(op).join_type;
    if (FilterTargetPreservesRightInput(join_type)) {
      if (stop_at_breakers) {
        return;
      }
      std::vector<FilterTarget> right_targets;
      FindTargets(*op.children[1], state, right_targets);
      // An empty build can skip the probe input, including expressions outside
      // the filtered branch.
      if (!right_targets.empty() && CanSkipSubtree(*op.children[0])) {
        for (auto& target : right_targets) {
          targets.push_back(std::move(target));
        }
      }
      return;
    }
    if (!FilterTargetPreservesLeftInput(join_type)) {
      return;
    }
  }
  optional_ptr<const filter_equality_graph_t> equalities;
  if (inner && equality_propagation == EqualityPropagation::ENABLED) {
    equalities = GetEqualities(op);
  }
  const auto needs_expansion = equalities &&
                               state.expanded_for.get() != equalities.get() &&
                               !equalities->empty();
  std::vector<JoinFilterPushdownColumn> expanded_columns;
  if (needs_expansion) {
    expanded_columns =
      ExpandEquivalentFilterColumns(*equalities, state.columns);
  }
  // Remapping creates fresh state; unchanged columns share their expansion
  // within the same equality region.
  const FilterColumns child_state(
    needs_expansion ? expanded_columns : state.columns, equalities);
  FindTargets(*op.children[0], child_state, targets);
  if (!inner || stop_at_breakers) {
    return;
  }
  std::vector<FilterTarget> right_targets;
  FindTargets(*op.children[1], child_state, right_targets);
  // An empty build can skip the probe input, including expressions outside the
  // filtered branch.
  if (!right_targets.empty() && CanSkipSubtree(*op.children[0])) {
    for (auto& target : right_targets) {
      targets.push_back(std::move(target));
    }
  }
}

void FilterTargetFinder::FindWindowFilterTargets(
  LogicalWindow& window, const std::vector<JoinFilterPushdownColumn>& columns,
  std::vector<FilterTarget>& targets) {
  std::vector<JoinFilterPushdownColumn> partition_columns;
  for (auto& filter : columns) {
    bool shared_partition =
      filter.probe_column_index.table_index != window.window_index;
    for (auto& expr : window.expressions) {
      bool found = false;
      for (auto& partition :
           downCast<BoundWindowExpression>(*expr).Partitions()) {
        if (partition->GetExpressionClass() !=
            ExpressionClass::BOUND_COLUMN_REF) {
          continue;
        }
        auto& column = downCast<BoundColumnRefExpression>(*partition);
        found |=
          column.Depth() == 0 && column.Binding() == filter.probe_column_index;
      }
      shared_partition &= found;
    }
    if (shared_partition) {
      partition_columns.push_back(filter.Copy());
    }
  }
  FindTargets(*window.children[0], FilterColumns(partition_columns), targets);
}

void FilterTargetFinder::FindTargets(LogicalOperator& op,
                                     const FilterColumns& state,
                                     std::vector<FilterTarget>& targets) {
  const auto& columns = state.columns;
  if (columns.empty() || op.HasOwnVolatileExpressions()) {
    return;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET:
      if (mode == FilterTargetMode::SCANS) {
        FindScanFilterTargets(downCast<LogicalGet>(op), columns, targets);
      }
      break;
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      if (mode != FilterTargetMode::CTE_REFERENCES) {
        break;
      }
      auto& ref = downCast<LogicalCTERef>(op);
      if (ref.is_recurring || ref.correlated_columns != 0) {
        break;
      }
      std::vector<JoinFilterPushdownColumn> accepted;
      for (auto& column : columns) {
        const auto& binding = column.probe_column_index;
        if (binding.table_index == ref.table_index &&
            binding.column_index.IsValid() &&
            binding.column_index.GetIndex() < ref.chunk_types.size()) {
          AcceptColumn(column, ref.chunk_types[binding.column_index.GetIndex()],
                       accepted);
        }
      }
      if (!accepted.empty()) {
        targets.emplace_back(ref, std::move(accepted));
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      std::vector<JoinFilterPushdownColumn> projected_columns;
      PushdownProjectionColumns(downCast<LogicalProjection>(op), columns,
                                projected_columns);
      FindTargets(*op.children[0], FilterColumns(projected_columns), targets);
      break;
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      if (stop_at_breakers) {
        break;
      }
      std::vector<JoinFilterPushdownColumn> group_columns;
      PushdownAggregateColumns(downCast<LogicalAggregate>(op), columns,
                               group_columns);
      FindTargets(*op.children[0], FilterColumns(group_columns), targets);
      break;
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN: {
      auto& join = downCast<LogicalAnyJoin>(op);
      // Only remove left rows where that cannot introduce null-extended rows or
      // change volatile predicates.
      if (join.join_type != JoinType::INNER || join.condition->IsVolatile()) {
        break;
      }
      FindTargets(*join.children[0], state, targets);
      break;
    }
    case LogicalOperatorType::LOGICAL_UNNEST: {
      std::vector<JoinFilterPushdownColumn> input_columns;
      for (auto& filter : columns) {
        if (filter.probe_column_index.table_index !=
            downCast<LogicalUnnest>(op).unnest_index) {
          input_columns.push_back(filter.Copy());
        }
      }
      FindTargets(*op.children[0], FilterColumns(input_columns), targets);
      break;
    }
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_UNION: {
      auto& setop = downCast<LogicalSetOperation>(op);
      if (stop_at_breakers &&
          (op.type != LogicalOperatorType::LOGICAL_UNION || !setop.setop_all)) {
        break;
      }
      FindSetOperationFilterTargets(setop, columns, targets);
      break;
    }
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      FindJoinFilterTargets(op, state, targets);
      break;
    case LogicalOperatorType::LOGICAL_WINDOW:
      if (!stop_at_breakers) {
        FindWindowFilterTargets(downCast<LogicalWindow>(op), columns, targets);
      }
      break;
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      if (CanSkipSubtree(*op.children[0])) {
        FindTargets(*op.children[1], state, targets);
      }
      break;
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      if (!stop_at_breakers) {
        FindTargets(*op.children[0], state, targets);
      }
      break;
    case LogicalOperatorType::LOGICAL_FILTER:
      FindTargets(*op.children[0], state, targets);
      break;
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      if (!cross_secure_views) {
        break;
      }
      // a join filter enters the view as a pushed WHERE filter would, and needs
      // no barrier: it cannot fail, as a cast that can fail is a TRY_CAST that
      // keeps the rows it cannot convert for the join
      // (PreserveRuntimeFilterCastErrors)
      FindTargets(*op.children[0], state, targets);
      break;
    default:
      break;
  }
}

static std::vector<PushdownFilterTarget> ScanTargets(
  std::vector<FilterTarget> found) {
  std::vector<PushdownFilterTarget> targets;
  targets.reserve(found.size());
  for (auto& target : found) {
    targets.emplace_back(downCast<LogicalGet>(target.op),
                         std::move(target.columns));
  }
  return targets;
}

static std::vector<JoinFilterPushdownColumn> SingleColumn(
  const ColumnBinding column) {
  std::vector<JoinFilterPushdownColumn> columns(1);
  columns[0].probe_column_index = column;
  return columns;
}

std::vector<PushdownFilterTarget>
JoinFilterPushdownOptimizer::GetPushdownFilterTargets(
  LogicalOperator& op, const std::vector<JoinFilterPushdownColumn>& columns,
  EqualityPropagation equality_propagation, bool cross_secure_views) {
  FilterTargetFinder finder(FilterTargetMode::SCANS, equality_propagation,
                            cross_secure_views);
  std::vector<FilterTarget> found;
  finder.Find(op, columns, found);
  return ScanTargets(std::move(found));
}

std::vector<PushdownFilterTarget>
JoinFilterPushdownOptimizer::GetPushdownFilterTargets(LogicalOperator& op,
                                                      ColumnBinding column,
                                                      bool for_scan_order) {
  FilterTargetFinder finder(FilterTargetMode::SCANS,
                            EqualityPropagation::DISABLED, false,
                            for_scan_order);
  std::vector<FilterTarget> found;
  finder.Find(op, SingleColumn(column), found);
  return ScanTargets(std::move(found));
}

std::vector<PushdownFilterTarget>
JoinFilterPushdownOptimizer::GetBoundFilterTargets(LogicalOperator& producer,
                                                   ColumnBinding column,
                                                   bool for_scan_order) {
  D_ASSERT(producer.type ==
           LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY);
  FilterTargetFinder finder(FilterTargetMode::SCANS,
                            EqualityPropagation::DISABLED, false,
                            for_scan_order, true);
  std::vector<FilterTarget> found;
  finder.FindBelow(producer, SingleColumn(column), found);
  return ScanTargets(std::move(found));
}

void JoinFilterPushdownOptimizer::GetCTEFilterTargets(
  LogicalOperator& op, const std::vector<JoinFilterPushdownColumn>& columns,
  reference_map_t<LogicalCTERef, std::vector<JoinFilterPushdownColumn>>&
    targets) {
  FilterTargetFinder finder(FilterTargetMode::CTE_REFERENCES);
  std::vector<FilterTarget> result;
  finder.Find(op, columns, result);
  for (auto& target : result) {
    auto& cte_columns = targets[downCast<LogicalCTERef>(target.op)];
    absl::c_move(target.columns, std::back_inserter(cte_columns));
  }
}

bool JoinFilterPushdownOptimizer::IsFiltering(
  const LogicalOperator& op,
  reference_map_t<const LogicalOperator, bool>& filtering) {
  auto entry = filtering.find(op);
  if (entry != filtering.end()) {
    return entry->second;
  }
  bool result = false;
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET:
      result = downCast<LogicalGet>(op).table_filters.HasFilters();
      break;
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_TOP_N:
      result = true;
      break;
    default:
      for (auto& child : op.children) {
        if (IsFiltering(*child, filtering)) {
          result = true;
          break;
        }
      }
      break;
  }
  filtering.emplace(op, result);
  return result;
}

static void CollectReadCTEs(const LogicalOperator& op,
                            const cte_definitions_t& cte_definitions,
                            irs::containers::FlatHashSet<TableIndex>& ctes) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    const auto cte_index = downCast<LogicalCTERef>(op).cte_index;
    const auto cte = cte_definitions.find(cte_index);
    if (cte != cte_definitions.end() && ctes.insert(cte_index).second) {
      CollectReadCTEs(*cte->second->children[0], cte_definitions, ctes);
    }
  }
  for (auto& child : op.children) {
    CollectReadCTEs(*child, cte_definitions, ctes);
  }
}

bool JoinFilterPushdownOptimizer::SelectsOuterRows(
  const LogicalComparisonJoin& join, const cte_definitions_t& cte_definitions) {
  if (join.join_type != JoinType::SEMI && join.join_type != JoinType::ANTI) {
    return false;
  }
  auto& rows = SourceOfRows(*join.children[0]);
  if (rows.type != LogicalOperatorType::LOGICAL_CTE_REF) {
    return false;
  }
  const auto cte_index = downCast<LogicalCTERef>(rows).cte_index;
  const auto cte = cte_definitions.find(cte_index);
  if (cte == cte_definitions.end() || !cte->second->holds_outer_rows) {
    return false;
  }
  irs::containers::FlatHashSet<TableIndex> read_ctes;
  CollectReadCTEs(*join.children[1], cte_definitions, read_ctes);
  return read_ctes.contains(cte_index);
}

static void SimplifyJoinFilterCastChain(JoinFilterPushdownColumn& column,
                                        ExpressionType comparison) {
  if (comparison != ExpressionType::COMPARE_EQUAL ||
      column.mode != JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION ||
      !IsJoinFilterPushdownIntegralType(column.storage_type) ||
      !column.input_expression) {
    return;
  }
  const auto& cast_functions = CastFunctionSet::Get();
  optional_ptr<const Expression> current = column.input_expression.get();
  idx_t cast_count = 0;
  while (BoundCastExpression::IsCast(*current)) {
    auto& cast = downCast<BoundFunctionExpression>(*current);
    const auto& source_type = BoundCastExpression::Child(cast).GetReturnType();
    const auto& target_type = cast.GetReturnType();
    if (!IsJoinFilterPushdownIntegralType(source_type) ||
        !IsJoinFilterPushdownIntegralType(target_type) ||
        !RuntimeFilterCastUtil::IsBuiltinCast(cast) ||
        cast_functions.CanOverrideDefaultCast(source_type, target_type)) {
      return;
    }
    cast_count++;
    current = BoundCastExpression::Child(cast);
  }
  const bool is_compressed =
    CMUtils::GetExpressionType(*column.input_expression) ==
    CMExpressionType::CAST;
  if ((cast_count < 2 && !is_compressed) ||
      current->GetExpressionClass() != ExpressionClass::BOUND_REF ||
      cast_functions.CanOverrideDefaultCast(
        column.storage_type, column.input_expression->GetReturnType())) {
    return;
  }
  // Successful integer casts preserve the value; extra filter matches are
  // harmless.
  auto target_type = column.input_expression->GetReturnType();
  column.input_expression =
    std::make_unique<BoundReferenceExpression>(column.storage_type, idx_t(0));
  if (target_type != column.storage_type) {
    column.input_expression = BoundCastExpression::AddDefaultCastToType(
      std::move(column.input_expression), target_type, true);
  }
}

bool JoinFilterPushdownOptimizer::CanGenerateJoinFilters(
  const LogicalComparisonJoin& join) {
  // a RIGHT ANTI join emits the build rows without a match: its probe rows only
  // mark build rows as matched. a probe row whose key is not in the build side
  // cannot mark anything, so it can be filtered out like for a RIGHT SEMI join
  if (join.join_type != JoinType::RIGHT_ANTI &&
      !JoinFilterPushdownUtil::JoinTypeIsSupported(join.join_type)) {
    return false;
  }
  for (auto& condition : join.conditions) {
    auto& expression = condition.IsComparison() ? condition.GetLHS()
                                                : condition.GetJoinExpression();
    if (expression.IsVolatile()) {
      return false;
    }
  }
  return true;
}

static void KeepPushedConditions(JoinFilterPushdownInfo& info) {
  std::vector<optional_idx> positions(info.join_condition.size());
  std::vector<idx_t> pushed_conditions;
  for (auto& filter : info.probe_info) {
    for (auto& column : filter.columns) {
      auto& position = positions[column.join_filter_idx];
      if (!position.IsValid()) {
        position = pushed_conditions.size();
        pushed_conditions.push_back(
          info.join_condition[column.join_filter_idx]);
      }
      column.join_filter_idx = position.GetIndex();
    }
  }
  info.join_condition = std::move(pushed_conditions);
}

void JoinFilterPushdownOptimizer::GenerateJoinFilters(
  LogicalComparisonJoin& join) {
  static constexpr idx_t MIN_SCANNED_ROWS_PER_TEXT_KEY = 32;
  const auto can_pushdown =
    CanGenerateJoinFilters(join) && !SelectsOuterRows(join, cte_definitions);
  const auto can_collect_probe_bounds =
    join.conditions.size() == 1 && join.conditions[0].IsComparison() &&
    join.conditions[0].GetComparisonType() == ExpressionType::COMPARE_EQUAL &&
    !join.conditions[0].GetLHS().IsVolatile() &&
    PrefixRangeFilter::SupportedType(
      join.conditions[0].GetRHS().GetReturnType()) &&
    (!can_pushdown || join.conditions[0].GetRHS().GetReturnType().IsIntegral());
  if (!can_pushdown && !can_collect_probe_bounds) {
    return;
  }
  // re-order conditions here - otherwise this will happen later on and
  // invalidate the indexes we generate
  PhysicalComparisonJoin::ReorderConditions(join.conditions);
  auto pushdown_info = std::make_unique<JoinFilterPushdownInfo>();

  std::vector<JoinFilterPushdownColumn> pushdown_columns;
  for (idx_t cond_idx = 0; cond_idx < join.conditions.size(); cond_idx++) {
    auto& cond = join.conditions[cond_idx];
    if (!cond.IsComparison()) {
      continue;
    }
    switch (cond.GetComparisonType()) {
      case ExpressionType::COMPARE_EQUAL:
      case ExpressionType::COMPARE_LESSTHAN:
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      case ExpressionType::COMPARE_GREATERTHAN:
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        break;
      default:
        continue;
    }

    if (can_pushdown) {
      JoinFilterPushdownColumn pushdown_col;
      if (!JoinFilterPushdownUtil::PushdownJoinFilterExpression(cond.GetLHS(),
                                                                pushdown_col)) {
        continue;
      }
      pushdown_col.join_filter_idx = pushdown_info->join_condition.size();
      pushdown_col.comparison = cond.GetComparisonType();
      pushdown_columns.push_back(std::move(pushdown_col));
    }
    pushdown_info->join_condition.push_back(cond_idx);
  }
  if (pushdown_info->join_condition.empty() && !can_collect_probe_bounds) {
    // could not generate any filters - bail-out
    return;
  }
  // recurse the query tree to find the LogicalGets in which we can push the
  // filter info
  std::vector<PushdownFilterTarget> pushdown_filter_targets;
  if (!pushdown_columns.empty()) {
    pushdown_filter_targets = GetPushdownFilterTargets(
      *join.children[0], pushdown_columns, EqualityPropagation::ENABLED, true);
  }
  auto& context = optimizer.GetContext();
  const auto build_rows = join.children[1]->EstimateCardinality(context);
  for (auto& target : pushdown_filter_targets) {
    const auto scanned_rows = target.get.EstimateCardinality(context);
    std::vector<JoinFilterPushdownColumn> get_columns;
    for (auto& column : target.columns) {
      if (column.passes_compression &&
          build_rows > scanned_rows / MIN_SCANNED_ROWS_PER_TEXT_KEY) {
        continue;
      }
      const auto comparison =
        join.conditions[pushdown_info->join_condition[column.join_filter_idx]]
          .GetComparisonType();
      if (comparison == ExpressionType::COMPARE_NOT_DISTINCT_FROM &&
          column.mode != JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION) {
        continue;
      }
      SimplifyJoinFilterCastChain(column, comparison);
      get_columns.push_back(std::move(column));
    }
    if (get_columns.empty()) {
      continue;
    }
    auto& get = target.get;
    // pushdown info can be applied to this LogicalGet - push the dynamic table
    // filter set
    if (!get.dynamic_filters) {
      get.dynamic_filters = std::make_shared<DynamicTableFilterSet>();
    }

    JoinFilterPushdownFilter get_filter;
    get_filter.dynamic_filters = get.dynamic_filters;
    get_filter.columns = std::move(get_columns);
    if (get.has_estimated_cardinality) {
      get_filter.estimated_scan_cardinality = get.estimated_cardinality;
    }
    pushdown_info->probe_info.push_back(std::move(get_filter));
  }

  auto cte_entry = cte_filters.find(join);
  if (cte_entry != cte_filters.end()) {
    for (auto& filter : cte_entry->second) {
      for (auto& column : filter.columns) {
        auto condition_idx = column.join_filter_idx;
        auto entry = absl::c_find(pushdown_info->join_condition, condition_idx);
        D_ASSERT(entry != pushdown_info->join_condition.end());
        column.join_filter_idx =
          NumericCast<idx_t>(entry - pushdown_info->join_condition.begin());
        SimplifyJoinFilterCastChain(column, ExpressionType::COMPARE_EQUAL);
      }
      pushdown_info->probe_info.push_back(std::move(filter));
    }
  }

  if (pushdown_info->probe_info.empty()) {
    if (!can_collect_probe_bounds) {
      return;
    }
    // A join-local probe filter can use the build bounds even when pushdown
    // found no destination.
    if (!JoinFilterPushdownUtil::CanBuildProbeFilter(
          join.children[1]->EstimateCardinality(context),
          join.children[0]->EstimateCardinality(context))) {
      return;
    }
    pushdown_info->join_condition = {0};
  } else {
    KeepPushedConditions(*pushdown_info);
  }

  // set up the min/max aggregates for each of the filters
  for (auto& join_condition : pushdown_info->join_condition) {
    for (const auto& aggr_name : {MinFun::Name, MaxFun::Name}) {
      FunctionBinder function_binder(context);
      std::vector<std::unique_ptr<Expression>> aggr_children;
      aggr_children.push_back(join.conditions[join_condition].GetRHS().Copy());
      // the one-argument overload of the min/max set is the plain aggregate,
      // min(x, n) takes two
      auto aggr = GetBuiltinAggregateFunction(
        context, aggr_name, {aggr_children[0]->GetReturnType()});
      auto aggr_expr = function_binder.BindAggregateFunction(
        aggr, std::move(aggr_children), nullptr, AggregateType::NON_DISTINCT);
      if (aggr_expr->GetChildren().size() != 1) {
        // min/max with collation - not supported
        return;
      }
      pushdown_info->min_max_aggregates.push_back(std::move(aggr_expr));
    }
  }
  pushdown_info->build_side_has_filter =
    IsFiltering(*join.children[1], filtering);
  pushdown_info->probe_side_has_groups =
    CTEInlining::EndsInAggregate(*join.children[0]);

  // set up the filter pushdown in the join itself
  join.filter_pushdown = std::move(pushdown_info);
}

void JoinFilterPushdownOptimizer::VisitOperator(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    // Runtime filters disable build-side reuse across recursive iterations.
    VisitOperator(*op.children[0]);
    return;
  }
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    auto& cte = downCast<LogicalMaterializedCTE>(op);
    cte_definitions.emplace(cte.table_index, &cte);
  }
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    // comparison join - try to generate join filters (if possible)
    GenerateJoinFilters(downCast<LogicalComparisonJoin>(op));
  }
  LogicalOperatorVisitor::VisitOperator(op);
}

}  // namespace duckdb
