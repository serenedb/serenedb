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

#include "server/optimizer/compressed_materialization.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/operator/operators.hpp"
#include "server/function/scalar/variant/functions.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/topn.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Utility
//===--------------------------------------------------------------------===//
CMChildInfo::CMChildInfo(LogicalOperator& op,
                         const column_binding_set_t& referenced_bindings)
  : bindings_before(op.GetColumnBindings()),
    types(op.types),
    can_compress(bindings_before.size(), true) {
  for (const auto& binding : referenced_bindings) {
    for (idx_t binding_idx = 0; binding_idx < bindings_before.size();
         binding_idx++) {
      if (binding == bindings_before[binding_idx]) {
        can_compress[binding_idx] = false;
      }
    }
  }
}

CMBindingInfo::CMBindingInfo(ColumnBinding binding_p, const LogicalType& type_p)
  : binding(binding_p),
    type(type_p),
    materialization_type(CompressedMaterializationType::INVALID) {}

CompressedMaterializationInfo::CompressedMaterializationInfo(
  LogicalOperator& op, std::vector<idx_t>&& child_idxs_p,
  const column_binding_set_t& referenced_bindings)
  : child_idxs(std::move(child_idxs_p)) {
  child_info.reserve(child_idxs.size());
  for (const auto& child_idx : child_idxs) {
    child_info.emplace_back(*op.children[child_idx], referenced_bindings);
  }
}

CompressExpression::CompressExpression(
  std::unique_ptr<Expression> expression_p,
  std::unique_ptr<BaseStatistics> stats_p,
  CompressedMaterializationType materialization_type_p)
  : expression(std::move(expression_p)),
    stats(std::move(stats_p)),
    materialization_type(materialization_type_p) {}

//===--------------------------------------------------------------------===//
// CMHelper hpp
//===--------------------------------------------------------------------===//
struct CMHelper {
  static bool TypeRequiresRestore(
    CompressedMaterializationType materialization_type);

  static std::unique_ptr<LogicalProjection> CreateProjection(
    const Optimizer& optimizer, const LogicalOperator& source,
    std::vector<std::unique_ptr<Expression>> projections);
  static std::unique_ptr<Expression> CreateDefaultStatsAwareCast(
    ClientContext& context, std::unique_ptr<Expression> input,
    const LogicalType& target_type, const BaseStatistics& input_stats,
    std::unique_ptr<BaseStatistics>& result_stats);
  static std::unique_ptr<BaseStatistics> PropagateDefaultCastStatistics(
    ClientContext& context, const LogicalType& source_type,
    const LogicalType& target_type, const BaseStatistics& input_stats);

  static void RemapBindingMap(
    CompressedMaterializationInfo& info,
    const std::vector<ReplacementBinding>& replacement_bindings);

  static optional_ptr<std::unique_ptr<Expression>> RestoredValue(
    const BoundFunctionExpression& compress, Expression& restore);

  static LogicalType GetIntegralOffsetType(uint64_t range);
  static bool GetIntegralOffsetCompressInfo(const LogicalType& type,
                                            const BaseStatistics& stats,
                                            LogicalType& offset_type,
                                            Value& min, uint64_t& range);
  static LogicalType GetSameWidthIntegralType(const LogicalType& type,
                                              bool use_signed);
  static bool IntegralRangeFits(hugeint_t min, hugeint_t max,
                                const LogicalType& target_type);
  static LogicalType GetIntegralCastType(const LogicalType& source_type,
                                         const LogicalType& offset_type,
                                         const BaseStatistics& stats);
  static std::unique_ptr<CompressExpression> CreateIntegralCastCompress(
    ClientContext& context, std::unique_ptr<Expression>& input,
    const LogicalType& target_type, const BaseStatistics& stats);
  static std::unique_ptr<CompressExpression> CreateIntegralFunctionCompress(
    std::unique_ptr<Expression> input, const LogicalType& source_type,
    const LogicalType& target_type, const Value& min, uint64_t range,
    const BaseStatistics& stats);

  static std::unique_ptr<BaseStatistics> CreateStringCompressStats(
    const BaseStatistics& stats, LogicalType& target_type,
    const uint32_t max_string_length);
  static bool GetStringCompressInfo(const BaseStatistics& stats,
                                    LogicalType& target_type,
                                    uint32_t& max_string_length);
  static std::unique_ptr<CompressExpression> CreateStringFunctionCompress(
    std::unique_ptr<Expression> input, const LogicalType& target_type,
    std::unique_ptr<BaseStatistics> compress_stats);
  static bool GetVariantCompressInfo(
    const BaseStatistics& stats, LogicalType& shredded_type,
    std::unique_ptr<BaseStatistics>& typed_stats);

  //! Whether all (non-null) values are non-empty POINTs with XY vertices (so
  //! they fit in a UHUGEINT)
  static bool GeometryIsAllPointXY(const BaseStatistics& stats);
};

//===--------------------------------------------------------------------===//
// CMHelper cpp
//===--------------------------------------------------------------------===//
bool CMHelper::TypeRequiresRestore(
  CompressedMaterializationType materialization_type) {
  return materialization_type != CompressedMaterializationType::INVALID;
}

std::unique_ptr<LogicalProjection> CMHelper::CreateProjection(
  const Optimizer& optimizer, const LogicalOperator& source,
  std::vector<std::unique_ptr<Expression>> projections) {
  const auto table_index = optimizer.binder.GenerateTableIndex();
  auto projection =
    std::make_unique<LogicalProjection>(table_index, std::move(projections));
  if (source.has_estimated_cardinality) {
    projection->SetEstimatedCardinality(source.estimated_cardinality);
  }
  return projection;
}

std::unique_ptr<Expression> CMHelper::CreateDefaultStatsAwareCast(
  ClientContext& context, std::unique_ptr<Expression> input,
  const LogicalType& target_type, const BaseStatistics& input_stats,
  std::unique_ptr<BaseStatistics>& result_stats) {
  auto result = BoundCastExpression::AddSessionFreeCastToType(std::move(input),
                                                              target_type);
  if (!BoundCastExpression::IsCast(*result)) {  // LCOV_EXCL_START
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Expected a cast in CMHelper::CreateDefaultStatsAwareCast"));
  }  // LCOV_EXCL_STOP
  auto& cast = downCast<BoundFunctionExpression>(*result);
  CMUtils::MarkCast(cast);
  result_stats =
    BoundCastExpression::PropagateStatistics(cast, input_stats, context);
  if (!result_stats) {  // LCOV_EXCL_START
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "Could not propagate cast statistics in compressed materialization"));
  }
  // LCOV_EXCL_STOP
  return result;
}

std::unique_ptr<BaseStatistics> CMHelper::PropagateDefaultCastStatistics(
  ClientContext& context, const LogicalType& source_type,
  const LogicalType& target_type, const BaseStatistics& input_stats) {
  CastFunctionSet default_casts;
  GetCastFunctionInput get_input(context);
  auto bound_cast =
    default_casts.GetCastFunction(source_type, target_type, get_input);
  return bound_cast.PropagateStatistics(source_type, target_type, input_stats,
                                        context);
}

void CMHelper::RemapBindingMap(
  CompressedMaterializationInfo& info,
  const std::vector<ReplacementBinding>& replacement_bindings) {
  auto& binding_map = info.binding_map;
  for (const auto& replacement_binding : replacement_bindings) {
    auto it = binding_map.find(replacement_binding.old_binding);
    if (it == binding_map.end()) {
      continue;
    }
    auto& binding_info = it->second;
    if (binding_info.binding == replacement_binding.old_binding) {
      binding_info.binding = replacement_binding.new_binding;
    }

    if (it->first == replacement_binding.old_binding) {
      auto binding_info_local = std::move(binding_info);
      binding_map.erase(it);
      binding_map.emplace(replacement_binding.new_binding,
                          std::move(binding_info_local));
    }
  }
}

optional_ptr<std::unique_ptr<Expression>> CMHelper::RestoredValue(
  const BoundFunctionExpression& compress, Expression& restore) {
  if (restore.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  const auto compress_type = CMUtils::GetExpressionType(compress);
  if (compress_type != CMExpressionType::COMPRESS &&
      compress_type != CMExpressionType::CAST) {
    return nullptr;
  }
  auto& restore_function = downCast<BoundFunctionExpression>(restore);
  const auto restore_type = compress_type == CMExpressionType::CAST
                              ? CMExpressionType::CAST
                              : CMExpressionType::DECOMPRESS;
  auto& arguments = compress.GetChildren();
  auto& restore_arguments = restore_function.GetChildrenMutable();
  if (CMUtils::GetExpressionType(restore_function) != restore_type ||
      restore_arguments.size() != arguments.size() ||
      restore_arguments[0]->GetReturnType() != compress.GetReturnType()) {
    return nullptr;
  }
  for (idx_t argument_idx = 1; argument_idx < arguments.size();
       argument_idx++) {
    if (!arguments[argument_idx]->Equals(*restore_arguments[argument_idx])) {
      return nullptr;
    }
  }
  return restore_arguments[0];
}

LogicalType CMHelper::GetIntegralOffsetType(const uint64_t range) {
  if (range <= std::numeric_limits<uint8_t>::max()) {
    return LogicalType::UTINYINT;
  }
  if (range <= std::numeric_limits<uint16_t>::max()) {
    return LogicalType::USMALLINT;
  }
  if (range <= std::numeric_limits<uint32_t>::max()) {
    return LogicalType::UINTEGER;
  }
  D_ASSERT(range <= std::numeric_limits<uint64_t>::max());
  return LogicalType::UBIGINT;
}

bool CMHelper::GetIntegralOffsetCompressInfo(const LogicalType& type,
                                             const BaseStatistics& stats,
                                             LogicalType& offset_type,
                                             Value& min, uint64_t& range) {
  if (!stats.CanHaveNoNull()) {
    // All NULL
    offset_type = LogicalType::UTINYINT;
    range = 0;
    min = Value(type);
    return true;
  }
  // The range must fit UBIGINT (it does not for wide HUGEINT ranges, in which
  // case we just return)
  hugeint_t lower;
  hugeint_t upper;
  hugeint_t span;
  if (!NumericStats::TryCastRange(stats, lower, upper) ||
      !TrySubtractOperator::Operation(upper, lower, span) ||
      !TryCast::Operation(span, range)) {
    return false;
  }
  offset_type = GetIntegralOffsetType(range);
  min = NumericStats::Min(stats);
  return true;
}

LogicalType CMHelper::GetSameWidthIntegralType(const LogicalType& type,
                                               const bool use_signed) {
  switch (GetTypeIdSize(type.InternalType())) {
    case 1:
      return use_signed ? LogicalType::TINYINT : LogicalType::UTINYINT;
    case 2:
      return use_signed ? LogicalType::SMALLINT : LogicalType::USMALLINT;
    case 4:
      return use_signed ? LogicalType::INTEGER : LogicalType::UINTEGER;
    case 8:
      return use_signed ? LogicalType::BIGINT : LogicalType::UBIGINT;
    default:
      return LogicalType::INVALID;
  }
}

bool CMHelper::IntegralRangeFits(hugeint_t min, hugeint_t max,
                                 const LogicalType& target_type) {
  const auto bits = GetTypeIdSize(target_type.InternalType()) * 8;
  const auto lowest =
    target_type.IsSigned() ? -(hugeint_t(1) << (bits - 1)) : hugeint_t(0);
  const auto highest =
    (hugeint_t(1) << (target_type.IsSigned() ? bits - 1 : bits)) - 1;
  return min >= lowest && max <= highest;
}

LogicalType CMHelper::GetIntegralCastType(const LogicalType& source_type,
                                          const LogicalType& offset_type,
                                          const BaseStatistics& stats) {
  if (GetTypeIdSize(source_type.InternalType()) <=
      GetTypeIdSize(offset_type.InternalType())) {
    return LogicalType::INVALID;
  }

  const auto preferred_signed = source_type.IsSigned();
  auto preferred_type = GetSameWidthIntegralType(offset_type, preferred_signed);
  if (!stats.CanHaveNoNull()) {
    return preferred_type;
  }
  hugeint_t min;
  hugeint_t max;
  if (!NumericStats::TryCastRange(stats, min, max)) {
    return LogicalType::INVALID;
  }

  auto alternate_type =
    GetSameWidthIntegralType(offset_type, !preferred_signed);
  if (preferred_type.IsValid() && IntegralRangeFits(min, max, preferred_type)) {
    return preferred_type;
  }
  if (alternate_type.IsValid() && IntegralRangeFits(min, max, alternate_type)) {
    return alternate_type;
  }
  return LogicalType::INVALID;
}

std::unique_ptr<CompressExpression> CMHelper::CreateIntegralCastCompress(
  ClientContext& context, std::unique_ptr<Expression>& input,
  const LogicalType& target_type, const BaseStatistics& stats) {
  const auto source_type = input->GetReturnType();
  auto compress_stats =
    PropagateDefaultCastStatistics(context, source_type, target_type, stats);
  if (!compress_stats) {
    return nullptr;
  }
  if (!PropagateDefaultCastStatistics(context, target_type, source_type,
                                      *compress_stats)) {
    return nullptr;
  }
  auto compress_expr = CreateDefaultStatsAwareCast(
    context, std::move(input), target_type, stats, compress_stats);
  return std::make_unique<CompressExpression>(
    std::move(compress_expr), std::move(compress_stats),
    CompressedMaterializationType::CAST);
}

std::unique_ptr<CompressExpression> CMHelper::CreateIntegralFunctionCompress(
  std::unique_ptr<Expression> input, const LogicalType& source_type,
  const LogicalType& target_type, const Value& min, const uint64_t range,
  const BaseStatistics& stats) {
  // the compression functions are registered for (de)serialization only - their
  // bind throws, so they are constructed and specialized here rather than
  // resolved through the catalog
  auto compress_function =
    CMIntegralCompressFun::GetFunction(source_type, target_type);
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.emplace_back(std::move(input));
  arguments.emplace_back(std::make_unique<BoundConstantExpression>(min));

  BoundScalarFunction bound_function(compress_function);
  bound_function.SetReturnType(target_type);
  auto compress_expr = std::make_unique<BoundFunctionExpression>(
    std::move(bound_function), std::move(arguments), nullptr);

  auto compress_stats = BaseStatistics::CreateEmpty(target_type);
  compress_stats.CopyBase(stats);
  VisitPhysicalType(target_type.InternalType(), [&]<typename T>() {
    if constexpr (std::is_unsigned_v<T> && !std::is_same_v<T, bool>) {
      NumericStats::SetMin<T>(compress_stats, 0);
      NumericStats::SetMax<T>(compress_stats, UnsafeNumericCast<T>(range));
    }
  });

  return std::make_unique<CompressExpression>(
    std::move(compress_expr), compress_stats.ToUnique(),
    CompressedMaterializationType::FUNCTION);
}

//===--------------------------------------------------------------------===//
// CompressedMaterialization
//===--------------------------------------------------------------------===//
CompressedMaterialization::CompressedMaterialization(
  Optimizer& optimizer_p, LogicalOperator& root_p,
  statistics_map_t& statistics_map_p, bool& types_resolved_p,
  bool& removed_expressions_p,
  const std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>&
    path_p)
  : optimizer(optimizer_p),
    context(optimizer.context),
    root(&root_p),
    statistics_map(statistics_map_p),
    types_resolved(types_resolved_p),
    removed_expressions(removed_expressions_p),
    path(path_p) {}

#ifdef D_ASSERT_IS_ENABLED
static void CollectOperatorTypes(const LogicalOperator& op,
                                 std::vector<std::vector<LogicalType>>& types) {
  types.push_back(op.types);
  for (auto& child : op.children) {
    CollectOperatorTypes(*child, types);
  }
}
#endif

void CompressedMaterialization::ReplaceAbove(
  ColumnBindingReplacer& replacer, optional_ptr<LogicalOperator> first,
  LogicalOperator& replaced_subtree) {
  AncestorBindingReplacer ancestors(replacer);
  bool passes_through = !first || ancestors.Replace(*first);
  if (passes_through && materializing_parent) {
    passes_through = ancestors.Replace(*materializing_parent);
  }
  for (idx_t path_idx = path.size() - 1; passes_through && path_idx > 0;
       path_idx--) {
    passes_through = ancestors.Replace(*path[path_idx - 1].get());
  }
  ancestors.Verify(*root, replaced_subtree);
}

void CompressedMaterialization::GetReferencedBindings(
  const Expression& root_expr, column_binding_set_t& referenced_bindings) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    root_expr, [&](const BoundColumnRefExpression& col_ref) {
      referenced_bindings.insert(col_ref.Binding());
    });
}

bool CompressedMaterialization::IsVariantWrapperFunction(
  const BoundFunctionExpression& expr) {
  const auto& function_name = expr.Function().GetName();
  return function_name == "variant_comparator" ||
         function_name == "variant_normalize";
}

optional_ptr<const BoundColumnRefExpression>
CompressedMaterialization::TryGetVariantWrapperColumnRef(
  const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& function_expr = downCast<BoundFunctionExpression>(expr);
  if (!IsVariantWrapperFunction(function_expr) ||
      function_expr.GetChildren().size() != 1) {
    return nullptr;
  }
  auto& child = *function_expr.GetChildren()[0];
  if (child.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
      child.GetReturnType().id() != LogicalTypeId::VARIANT) {
    return nullptr;
  }
  return downCast<BoundColumnRefExpression>(child);
}

optional_ptr<BaseStatistics> CompressedMaterialization::GetVariantWrapperStats(
  const Expression& expr) {
  auto colref = TryGetVariantWrapperColumnRef(expr);
  if (!colref) {
    return nullptr;
  }
  auto stats_it = statistics_map.find(colref->Binding());
  if (stats_it == statistics_map.end()) {
    return nullptr;
  }
  return stats_it->second.get();
}

void CompressedMaterialization::UpdateBindingInfo(
  CompressedMaterializationInfo& info, const ColumnBinding& binding,
  CompressedMaterializationType materialization_type) {
  auto& binding_map = info.binding_map;
  auto binding_it = binding_map.find(binding);
  if (binding_it == binding_map.end()) {
    return;
  }

  auto& binding_info = binding_it->second;
  binding_info.materialization_type = materialization_type;
  if (!binding_info.stats) {
    auto stats_it = statistics_map.find(binding);
    if (stats_it != statistics_map.end() && stats_it->second) {
      binding_info.stats = stats_it->second->ToUnique();
    }
  }
}

bool CompressedMaterialization::KeepsManyRows(LogicalTopN& top_n) {
  static constexpr idx_t FEW_ROWS = 5000;
  static constexpr idx_t LEAST_SHARE = 8;
  const auto kept = top_n.limit + top_n.offset;
  return kept > FEW_ROWS &&
         kept >= top_n.children[0]->EstimateCardinality(context) / LEAST_SHARE;
}

void CompressedMaterialization::Compress(std::unique_ptr<LogicalOperator>& op) {
  if (TopN::CanOptimize(*op)) {  // Let's not mess with the TopN optimizer
    return;
  }

  switch (op->type) {
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      break;
    case LogicalOperatorType::LOGICAL_TOP_N:
      if (!KeepsManyRows(downCast<LogicalTopN>(*op))) {
        return;
      }
      break;
    default:
      return;
  }

  if (!types_resolved) {
    root->ResolveOperatorTypes();
    types_resolved = true;
  } else {
#ifdef D_ASSERT_IS_ENABLED
    if (DUCKDB_DEBUG_VERIFY_ENABLED()) {
      std::vector<std::vector<LogicalType>> resolved;
      CollectOperatorTypes(*root, resolved);
      root->ResolveOperatorTypes();
      std::vector<std::vector<LogicalType>> reresolved;
      CollectOperatorTypes(*root, reresolved);
      D_ASSERT(resolved == reresolved);
    }
#endif
  }

  switch (op->type) {
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      BucketDateTruncGroups(op);
      if (op->type == LogicalOperatorType::LOGICAL_PROJECTION) {
        materializing_parent = op.get();
        CompressAggregate(op->children[0]);
      } else {
        CompressAggregate(op);
      }
      break;
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      CompressComparisonJoin(op);
      break;
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_TOP_N:
      CompressOrder(op);
      break;
    default:
      break;
  }
}

bool CompressedMaterialization::CreateProjections(
  std::unique_ptr<LogicalOperator>& op, CompressedMaterializationInfo& info) {
  auto& materializing_op = *op;

  bool compressed_anything = false;
  for (idx_t i = 0; i < info.child_idxs.size(); i++) {
    auto& child_info = info.child_info[i];
    std::vector<std::unique_ptr<CompressExpression>> compress_exprs;
    if (TryCompressChild(info, child_info, compress_exprs)) {
      // We can compress: Create a projection on top of the child operator
      const auto child_idx = info.child_idxs[i];
      CreateCompressProjection(materializing_op,
                               materializing_op.children[child_idx],
                               std::move(compress_exprs), info, child_info);
      compressed_anything = true;
    }
  }

  if (compressed_anything) {
    CreateDecompressProjection(op, info);
  }
  return compressed_anything;
}

bool CompressedMaterialization::TryCompressChild(
  CompressedMaterializationInfo& info, const CMChildInfo& child_info,
  std::vector<std::unique_ptr<CompressExpression>>& compress_exprs) {
  // Try to compress each of the column bindings of the child
  bool compressed_anything = false;
  for (idx_t child_i = 0; child_i < child_info.bindings_before.size();
       child_i++) {
    const auto child_binding = child_info.bindings_before[child_i];
    auto compress_expr =
      GetCompressExpression(child_binding, child_info.types[child_i],
                            child_info.can_compress[child_i]);
    const auto materialization_type =
      compress_expr ? compress_expr->materialization_type
                    : CompressedMaterializationType::INVALID;
    compress_exprs.emplace_back(std::move(compress_expr));
    UpdateBindingInfo(info, child_binding, materialization_type);
    compressed_anything = compressed_anything ||
                          CMHelper::TypeRequiresRestore(materialization_type);
  }
  return compressed_anything;
}

void CompressedMaterialization::CreateCompressProjection(
  LogicalOperator& materializing_op, std::unique_ptr<LogicalOperator>& child_op,
  std::vector<std::unique_ptr<CompressExpression>> compress_exprs,
  CompressedMaterializationInfo& info, CMChildInfo& child_info) {
  if (auto projection = LogicalProjection::Writable(*child_op)) {
    bool cancelled_below = false;
    for (idx_t col_idx = 0; col_idx < compress_exprs.size(); col_idx++) {
      if (auto& compress_expr = compress_exprs[col_idx]) {
        cancelled_below |= CompressColumn(*projection, col_idx,
                                          std::move(compress_expr->expression),
                                          *compress_expr->stats);
      }
    }
    if (cancelled_below) {
      InlinePassThroughChildren(*projection);
    }
    projection->table_index = optimizer.binder.GenerateTableIndex();
    projection->ResolveOwnTypes();
  } else {
    std::vector<std::unique_ptr<Expression>> projections;
    projections.reserve(compress_exprs.size());
    for (idx_t col_idx = 0; col_idx < compress_exprs.size(); col_idx++) {
      auto& compress_expr = compress_exprs[col_idx];
      projections.push_back(
        compress_expr
          ? std::move(compress_expr->expression)
          : std::make_unique<BoundColumnRefExpression>(
              child_info.types[col_idx], child_info.bindings_before[col_idx]));
    }
    auto compress_projection =
      CMHelper::CreateProjection(optimizer, *child_op, std::move(projections));
    compress_projection->ResolveOperatorTypes();

    compress_projection->children.emplace_back(std::move(child_op));
    child_op = std::move(compress_projection);
  }

  // Get the new bindings and types
  child_info.bindings_after = child_op->GetColumnBindings();
  const auto& new_types = child_op->types;

  // Initialize a ColumnBindingReplacer with the new bindings and types
  ColumnBindingReplacer replacer;
  auto& replacement_bindings = replacer.replacement_bindings;
  for (idx_t col_idx = 0; col_idx < child_info.bindings_before.size();
       col_idx++) {
    const auto& old_binding = child_info.bindings_before[col_idx];
    const auto& new_binding = child_info.bindings_after[col_idx];
    const auto& new_type = new_types[col_idx];
    replacement_bindings.emplace_back(old_binding, new_binding, new_type);

    auto old_stats = statistics_map.extract(old_binding);
    if (compress_exprs[col_idx]) {
      statistics_map.emplace(new_binding,
                             std::move(compress_exprs[col_idx]->stats));
    } else if (old_stats) {
      statistics_map.emplace(new_binding, std::move(old_stats.mapped()));
    }
  }

  ReplaceAbove(replacer, materializing_op, *child_op);

  // Replace in/out exprs in the binding map too
  CMHelper::RemapBindingMap(info, replacement_bindings);
}

static idx_t CountReferences(
  const std::vector<std::unique_ptr<Expression>>& expressions,
  const ColumnBinding& binding) {
  idx_t count = 0;
  for (auto& expression : expressions) {
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      *expression, [&](const BoundColumnRefExpression& ref) {
        count += ref.Binding() == binding;
      });
  }
  return count;
}

bool CompressedMaterialization::CancelRestoreBelow(
  LogicalProjection& holder, idx_t column,
  const BoundFunctionExpression& compress, const BaseStatistics& stats) {
  auto below = LogicalProjection::Writable(*holder.children[0]);
  auto& slot = holder.expressions[column];
  if (!below ||
      slot->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
    return false;
  }
  auto& ref = downCast<BoundColumnRefExpression>(*slot);
  const auto binding = ref.Binding();
  if (CountReferences(holder.expressions, binding) != 1) {
    return false;
  }
  const auto below_column = binding.column_index.GetIndex();
  auto& below_slot = below->expressions[below_column];
  if (auto value = CMHelper::RestoredValue(compress, *below_slot)) {
    below_slot = std::move(*value);
  } else if (!CancelRestoreBelow(*below, below_column, compress, stats)) {
    return false;
  }
  below->types[below_column] = below_slot->GetReturnType();
  ref.SetReturnType(below->types[below_column]);
  statistics_map[binding] = stats.ToUnique();
  return true;
}

bool CompressedMaterialization::CompressColumn(
  LogicalProjection& projection, idx_t column,
  std::unique_ptr<Expression> compress, const BaseStatistics& stats) {
  auto& function = downCast<BoundFunctionExpression>(*compress);
  if (CancelRestoreBelow(projection, column, function, stats)) {
    return true;
  }
  auto& slot = projection.expressions[column];
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    compress,
    [&](BoundColumnRefExpression&, std::unique_ptr<Expression>& argument) {
      argument = std::move(slot);
    });
  if (auto value =
        CMHelper::RestoredValue(function, *function.GetChildrenMutable()[0])) {
    slot = std::move(*value);
  } else {
    slot = std::move(compress);
  }
  return false;
}

void CompressedMaterialization::InlinePassThroughChildren(
  LogicalProjection& projection) {
  while (projection.children[0]->type ==
         LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& child = projection.children[0]->expressions;
    if (!absl::c_all_of(child,
                        [](const std::unique_ptr<Expression>& expression) {
                          return expression->GetExpressionClass() ==
                                 ExpressionClass::BOUND_COLUMN_REF;
                        }) ||
        !LogicalProjection::TryInlineChild(projection)) {
      return;
    }
  }
}

bool CompressedMaterialization::CompressIntoChildProjection(
  LogicalOperator& aggregate, ColumnBinding binding,
  CompressExpression& compress) {
  auto projection = LogicalProjection::Writable(*aggregate.children[0]);
  if (!projection) {
    return false;
  }
  const auto column = binding.column_index.GetIndex();
  if (CompressColumn(*projection, column, std::move(compress.expression),
                     *compress.stats)) {
    InlinePassThroughChildren(*projection);
  }
  projection->types[column] = projection->expressions[column]->GetReturnType();
  ColumnBindingReplacer replacer;
  replacer.replacement_bindings.emplace_back(binding, binding,
                                             projection->types[column]);
  replacer.stop_operator = *projection;
  replacer.VisitOperator(aggregate);
  statistics_map[binding] = compress.stats->ToUnique();
  return true;
}

std::unique_ptr<Expression> CompressedMaterialization::CreateRestoreExpression(
  std::unique_ptr<Expression> input, const CMBindingInfo& binding_info,
  const BaseStatistics& stats) {
  switch (binding_info.materialization_type) {
    case CompressedMaterializationType::INVALID:
      return input;
    case CompressedMaterializationType::FUNCTION:
      return GetDecompressExpression(std::move(input), binding_info.type,
                                     stats);
    case CompressedMaterializationType::CAST: {
      auto source_type = input->GetReturnType();
      auto source_stats = CMHelper::PropagateDefaultCastStatistics(
        context, binding_info.type, source_type, stats);
      if (!source_stats) {  // LCOV_EXCL_START
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG(
            "Could not obtain compressed statistics for cast restoration"));
      }  // LCOV_EXCL_STOP
      std::unique_ptr<BaseStatistics> result_stats;
      return CMHelper::CreateDefaultStatsAwareCast(context, std::move(input),
                                                   binding_info.type,
                                                   *source_stats, result_stats);
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Invalid compressed materialization type"));
  }
}

void CompressedMaterialization::CreateDecompressProjection(
  std::unique_ptr<LogicalOperator>& op, CompressedMaterializationInfo& info) {
  const auto bindings = op->GetColumnBindings();
  op->ResolveOwnTypes();
  const auto& types = op->types;

  auto parent = materializing_parent;
  if (!parent && path.size() > 1) {
    parent = path[path.size() - 2].get().get();
  }
  const bool feeds_projection =
    parent && parent->type == LogicalOperatorType::LOGICAL_PROJECTION;
  column_binding_set_t read_bindings;
  if (feeds_projection) {
    for (auto& expression : parent->expressions) {
      GetReferencedBindings(*expression, read_bindings);
    }
  }

  // Create decompress expressions for everything we compressed
  column_binding_map_t<std::vector<std::reference_wrapper<CMBindingInfo>>>
    binding_infos;
  for (auto& entry : info.binding_map) {
    binding_infos[entry.second.binding].emplace_back(entry.second);
  }
  std::vector<std::unique_ptr<Expression>> decompress_exprs(bindings.size());
  std::vector<optional_ptr<BaseStatistics>> statistics(bindings.size());
  bool casts_only = true;
  bool restores = false;
  std::vector<idx_t> read_columns;
  read_columns.reserve(bindings.size());
  for (idx_t col_idx = 0; col_idx < bindings.size(); col_idx++) {
    if (feeds_projection && !read_bindings.contains(bindings[col_idx])) {
      continue;
    }
    read_columns.push_back(col_idx);
    auto infos = binding_infos.find(bindings[col_idx]);
    if (infos == binding_infos.end()) {
      continue;
    }
    auto& decompress_expr = decompress_exprs[col_idx];
    for (auto& binding_info : infos->second) {
      statistics[col_idx] = binding_info.get().stats.get();
      casts_only &= binding_info.get().materialization_type !=
                    CompressedMaterializationType::FUNCTION;
      if (CMHelper::TypeRequiresRestore(
            binding_info.get().materialization_type)) {
        if (!decompress_expr) {
          decompress_expr = std::make_unique<BoundColumnRefExpression>(
            types[col_idx], bindings[col_idx]);
        }
        decompress_expr = CreateRestoreExpression(
          std::move(decompress_expr), binding_info.get(), *statistics[col_idx]);
        restores = true;
      }
    }
  }
  if (!restores) {
    return;
  }

  if (casts_only &&
      LogicalProjection::TryInline(
        parent, decompress_exprs, [&](const BoundColumnRefExpression& ref) {
          return optional_idx(NumericCast<idx_t>(
            absl::c_find(bindings, ref.Binding()) - bindings.begin()));
        })) {
    return;
  }
  std::vector<std::unique_ptr<Expression>> restored_columns;
  restored_columns.reserve(read_columns.size());
  for (const auto col_idx : read_columns) {
    restored_columns.push_back(decompress_exprs[col_idx]
                                 ? std::move(decompress_exprs[col_idx])
                                 : std::make_unique<BoundColumnRefExpression>(
                                     types[col_idx], bindings[col_idx]));
  }

  // Replace op with a projection
  auto decompress_projection =
    CMHelper::CreateProjection(optimizer, *op, std::move(restored_columns));

  decompress_projection->children.emplace_back(std::move(op));
  op = std::move(decompress_projection);

  // Check if we're placing a projection on top of the root
  if (RefersToSameObject(*op->children[0], *root)) {
    root = op;
    return;
  }

  // Get the new bindings and types
  auto new_bindings = op->GetColumnBindings();
  op->ResolveOwnTypes();
  auto& new_types = op->types;

  // Initialize a ColumnBindingReplacer with the new bindings and types
  ColumnBindingReplacer replacer;
  auto& replacement_bindings = replacer.replacement_bindings;
  for (idx_t position = 0; position < read_columns.size(); position++) {
    const auto col_idx = read_columns[position];
    const auto& old_binding = bindings[col_idx];
    const auto& new_binding = new_bindings[position];
    const auto& new_type = new_types[position];
    replacement_bindings.emplace_back(old_binding, new_binding, new_type);

    // only publish statistics that describe the column type: for variant
    // wrapper group expressions, binding_info holds the wrapped VARIANT stats
    // while the restored column is the wrapper output
    if (statistics[col_idx] && statistics[col_idx]->GetType() == new_type) {
      statistics_map[new_binding] = statistics[col_idx]->ToUnique();
    } else {
      // pass-through column: move the statistics of the old binding (if any) to
      // the new binding, so that references rebound to the decompress
      // projection keep their statistics
      auto stats_it = statistics_map.find(old_binding);
      if (stats_it != statistics_map.end() && stats_it->second &&
          stats_it->second->GetType() == new_type) {
        auto old_stats = std::move(stats_it->second);
        statistics_map.erase(stats_it);
        statistics_map[new_binding] = std::move(old_stats);
      }
    }
  }

  ReplaceAbove(replacer, nullptr, *op);
}

std::unique_ptr<CompressExpression>
CompressedMaterialization::GetCompressExpression(const ColumnBinding& binding,
                                                 const LogicalType& type,
                                                 const bool& can_compress) {
  auto it = statistics_map.find(binding);
  if (can_compress && it != statistics_map.end() && it->second) {
    auto input = std::make_unique<BoundColumnRefExpression>(type, binding);
    const auto& stats = *it->second;
    return GetCompressExpression(std::move(input), stats);
  }
  return nullptr;
}

std::unique_ptr<CompressExpression>
CompressedMaterialization::GetCompressExpression(
  std::unique_ptr<Expression> input, const BaseStatistics& stats) {
  const auto& type = input->GetReturnType();
  if (type.IsAggregateState()) {
    return nullptr;
  }
  if (stats.GetType().id() == LogicalTypeId::VARIANT &&
      input->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& function_expr = downCast<BoundFunctionExpression>(*input);
    if (IsVariantWrapperFunction(function_expr) &&
        function_expr.GetChildren().size() == 1) {
      return GetVariantCompress(
        std::move(function_expr.GetChildrenMutable()[0]), stats);
    }
  }
  if (type != stats.GetType()) {  // LCOV_EXCL_START
    return nullptr;
  }  // LCOV_EXCL_STOP
  if (type.IsIntegral()) {
    return GetIntegralCompress(std::move(input), stats);
  }
  switch (type.id()) {
    case LogicalTypeId::VARCHAR:
      return GetStringCompress(std::move(input), stats);
    case LogicalTypeId::GEOMETRY:
      return GetGeometryCompress(std::move(input), stats);
    case LogicalTypeId::VARIANT:
      return GetVariantCompress(std::move(input), stats);
    default:
      return nullptr;
  }
}

std::unique_ptr<CompressExpression>
CompressedMaterialization::GetIntegralCompress(
  std::unique_ptr<Expression> input, const BaseStatistics& stats) {
  const auto& type = input->GetReturnType();
  if (GetTypeIdSize(type.InternalType()) == 1) {
    return nullptr;
  }

  LogicalType cast_type;
  uint64_t range;
  Value min;
  if (!CMHelper::GetIntegralOffsetCompressInfo(type, stats, cast_type, min,
                                               range)) {
    // We don't have enough stats to do anything
    return nullptr;
  }

  // Check if type that fits the range is smaller than the input type
  if (GetTypeIdSize(cast_type.InternalType()) ==
      GetTypeIdSize(type.InternalType())) {
    return nullptr;
  }
  D_ASSERT(GetTypeIdSize(cast_type.InternalType()) <
           GetTypeIdSize(type.InternalType()));

  const auto value_preserving_cast_type =
    CMHelper::GetIntegralCastType(type, cast_type, stats);
  if (value_preserving_cast_type.IsValid()) {
    auto result = CMHelper::CreateIntegralCastCompress(
      context, input, value_preserving_cast_type, stats);
    if (result) {
      return result;
    }
  }

  return CMHelper::CreateIntegralFunctionCompress(std::move(input), type,
                                                  cast_type, min, range, stats);
}

std::unique_ptr<BaseStatistics> CMHelper::CreateStringCompressStats(
  const BaseStatistics& stats, LogicalType& target_type,
  const uint32_t max_string_length) {
  auto compress_stats = BaseStatistics::CreateEmpty(target_type);
  compress_stats.CopyBase(stats);
  if (target_type.id() != LogicalTypeId::USMALLINT ||
      !StringStats::HasMinMax(stats)) {
    return compress_stats.ToUnique();
  }

  auto min_string = StringStats::Min(stats);
  auto max_string = StringStats::Max(stats);
  if (max_string.empty() &&
      StringStats::GetMaxType(stats) != StringStatsType::EXACT_STATS) {
    return compress_stats.ToUnique();
  }

  uint8_t min_numeric = 0;
  if (max_string_length != 0 && !min_string.empty()) {
    min_numeric = *reinterpret_cast<const uint8_t*>(min_string.data());
  }
  uint8_t max_numeric = 0;
  if (max_string_length != 0 && !max_string.empty()) {
    max_numeric = *reinterpret_cast<const uint8_t*>(max_string.data());
  }

  Value min_val = Value::USMALLINT(min_numeric);
  Value max_val = Value::USMALLINT(max_numeric + 1);
  if (max_numeric < std::numeric_limits<uint8_t>::max()) {
    target_type = LogicalType::UTINYINT;
    compress_stats = BaseStatistics::CreateEmpty(target_type);
    compress_stats.CopyBase(stats);
    min_val = Value::UTINYINT(min_numeric);
    max_val = Value::UTINYINT(max_numeric + 1);
  }

  NumericStats::SetMin(compress_stats, min_val);
  NumericStats::SetMax(compress_stats, max_val);
  return compress_stats.ToUnique();
}

bool CMHelper::GetStringCompressInfo(const BaseStatistics& stats,
                                     LogicalType& target_type,
                                     uint32_t& max_string_length) {
  if (!stats.CanHaveNoNull()) {
    // All NULL
    target_type = LogicalType::UTINYINT;
    max_string_length = 0;
    return true;
  }
  if (!StringStats::HasMaxStringLength(stats)) {
    return false;
  }

  max_string_length = StringStats::MaxStringLength(stats);
  for (const auto& compressed_type : CMUtils::StringTypes()) {
    if (max_string_length < GetTypeIdSize(compressed_type.InternalType())) {
      target_type = compressed_type;
      return true;
    }
  }
  return false;
}

std::unique_ptr<CompressExpression> CMHelper::CreateStringFunctionCompress(
  std::unique_ptr<Expression> input, const LogicalType& target_type,
  std::unique_ptr<BaseStatistics> compress_stats) {
  auto compress_function = CMStringCompressFun::GetFunction(target_type);
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.emplace_back(std::move(input));

  BoundScalarFunction bound_function(compress_function);
  bound_function.SetReturnType(target_type);

  auto compress_expr = std::make_unique<BoundFunctionExpression>(
    std::move(bound_function), std::move(arguments), nullptr);
  return std::make_unique<CompressExpression>(
    std::move(compress_expr), std::move(compress_stats),
    CompressedMaterializationType::FUNCTION);
}

std::unique_ptr<CompressExpression>
CompressedMaterialization::GetStringCompress(std::unique_ptr<Expression> input,
                                             const BaseStatistics& stats) {
  LogicalType cast_type = LogicalType::INVALID;
  uint32_t max_string_length = 0;
  if (!CMHelper::GetStringCompressInfo(stats, cast_type, max_string_length)) {
    // We don't have enough stats to do anything
    return nullptr;
  }
  auto compress_stats =
    CMHelper::CreateStringCompressStats(stats, cast_type, max_string_length);
  return CMHelper::CreateStringFunctionCompress(std::move(input), cast_type,
                                                std::move(compress_stats));
}

bool CMHelper::GeometryIsAllPointXY(const BaseStatistics& stats) {
  if (stats.GetType().id() != LogicalTypeId::GEOMETRY) {
    return false;
  }
  if (stats.GetStatsType() != StatisticsType::GEOMETRY_STATS) {
    return false;
  }
  // Only POINT-XY geometries are present (and at least one is). Empty points
  // are fine: they are stored as a single XY vertex with NaN coordinates, so
  // the WKB blob is always exactly 21 bytes.
  if (!GeometryStats::GetTypes(stats).HasOnly(GeometryType::POINT,
                                              VertexType::XY)) {
    return false;
  }
  return true;
}

std::unique_ptr<CompressExpression>
CompressedMaterialization::GetGeometryCompress(
  std::unique_ptr<Expression> input, const BaseStatistics& stats) {
  if (!CMHelper::GeometryIsAllPointXY(stats)) {
    // We can only pack POINT-XY geometries into a UHUGEINT
    return nullptr;
  }

  const auto target_type = LogicalType::UHUGEINT;
  auto compress_function = CMGeometryPointCompressFun::GetFunction();
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.emplace_back(std::move(input));

  BoundScalarFunction bound_function(compress_function);
  bound_function.SetReturnType(target_type);
  auto compress_expr = std::make_unique<BoundFunctionExpression>(
    std::move(bound_function), std::move(arguments), nullptr);

  auto compress_stats = BaseStatistics::CreateEmpty(target_type);
  compress_stats.CopyBase(stats);
  return std::make_unique<CompressExpression>(
    std::move(compress_expr), compress_stats.ToUnique(),
    CompressedMaterializationType::FUNCTION);
}

bool CMHelper::GetVariantCompressInfo(
  const BaseStatistics& stats, LogicalType& shredded_type,
  std::unique_ptr<BaseStatistics>& typed_stats) {
  if (stats.GetType().id() != LogicalTypeId::VARIANT) {
    return false;
  }
  if (!VariantStats::IsShredded(stats)) {
    return false;
  }
  auto structured_type = VariantStats::GetShreddedStructuredType(stats);
  if (structured_type.IsNested()) {
    // We can only compress VARIANT columns that are shredded on a primitive
    // type
    return false;
  }
  auto& shredded_stats = VariantStats::GetShreddedStats(stats);
  if (!VariantShreddedStats::IsFullyShredded(shredded_stats)) {
    // Partially shredded - some values do not fit the shredded type, the cast
    // would fail for those
    return false;
  }
  switch (structured_type.id()) {
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::UUID:
      break;
    default:
      // We require that equal values of the shredded type always have identical
      // VARIANT binary representations, e.g., FLOAT/DOUBLE ("-0.0" == "0.0")
      // and INTERVAL ('1 month' == '30 days') do not qualify
      return false;
  }
  auto& typed = VariantStats::GetTypedStats(shredded_stats);
  if (typed.GetType() != structured_type) {  // LCOV_EXCL_START
    return false;
  }  // LCOV_EXCL_STOP
  typed_stats = typed.ToUnique();
  if (stats.CanHaveNull()) {
    // Both SQL NULL and the VARIANT null value become SQL NULL when casting to
    // the shredded type (and they are indistinguishable at the top level of a
    // VARIANT column, so this is lossless)
    typed_stats->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }
  shredded_type = structured_type;
  return true;
}

std::unique_ptr<CompressExpression>
CompressedMaterialization::GetVariantCompress(std::unique_ptr<Expression> input,
                                              const BaseStatistics& stats) {
  LogicalType shredded_type;
  std::unique_ptr<BaseStatistics> typed_stats;
  if (!CMHelper::GetVariantCompressInfo(stats, shredded_type, typed_stats)) {
    return nullptr;
  }

  // VARIANT comparison keys are wrapped by the binder. For fully shredded
  // primitive variants, comparing the shredded value gives the same
  // equality/order semantics without materializing comparator blobs.
  if (input->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& function_expr = downCast<BoundFunctionExpression>(*input);
    if (IsVariantWrapperFunction(function_expr) &&
        function_expr.GetChildren().size() == 1) {
      input = std::move(function_expr.GetChildrenMutable()[0]);
    }
  }

  auto cast_expr = BoundCastExpression::AddCastToType(context, std::move(input),
                                                      shredded_type);

  // Try to compress the shredded type further using the typed statistics
  if (shredded_type.IsIntegral() &&
      GetTypeIdSize(shredded_type.InternalType()) > 1) {
    LogicalType offset_type;
    uint64_t range;
    Value min;
    if (CMHelper::GetIntegralOffsetCompressInfo(shredded_type, *typed_stats,
                                                offset_type, min, range) &&
        GetTypeIdSize(offset_type.InternalType()) <
          GetTypeIdSize(shredded_type.InternalType())) {
      // We always use the offset compress function (not a value-preserving
      // cast) so that decompression can unambiguously derive how to restore the
      // shredded type from the statistics alone
      return CMHelper::CreateIntegralFunctionCompress(
        std::move(cast_expr), shredded_type, offset_type, min, range,
        *typed_stats);
    }
  } else if (shredded_type.id() == LogicalTypeId::VARCHAR) {
    LogicalType string_type = LogicalType::INVALID;
    uint32_t max_string_length = 0;
    if (CMHelper::GetStringCompressInfo(*typed_stats, string_type,
                                        max_string_length)) {
      auto compress_stats = CMHelper::CreateStringCompressStats(
        *typed_stats, string_type, max_string_length);
      return CMHelper::CreateStringFunctionCompress(
        std::move(cast_expr), string_type, std::move(compress_stats));
    }
  }

  // Just the cast to the shredded type, this is still a lot cheaper to
  // materialize than VARIANT. We mark it as FUNCTION (rather than CAST) so that
  // decompression goes through GetVariantDecompress
  return std::make_unique<CompressExpression>(
    std::move(cast_expr), std::move(typed_stats),
    CompressedMaterializationType::FUNCTION);
}

std::unique_ptr<Expression> CompressedMaterialization::GetDecompressExpression(
  std::unique_ptr<Expression> input, const LogicalType& result_type,
  const BaseStatistics& stats) {
  const auto& type = result_type;
  if (type.id() == LogicalTypeId::VARIANT) {
    return GetVariantDecompress(std::move(input), result_type, stats);
  }
  if (type.id() == LogicalTypeId::BLOB &&
      stats.GetType().id() == LogicalTypeId::VARIANT) {
    auto variant =
      GetVariantDecompress(std::move(input), LogicalType::VARIANT(), stats);
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(std::move(variant));
    return BindBuiltinScalarFunction(context, VariantComparatorFun::Name,
                                     std::move(arguments));
  }
  if (type.id() == LogicalTypeId::GEOMETRY) {
    return GetGeometryDecompress(std::move(input), result_type, stats);
  }
  if (TypeIsIntegral(type.InternalType())) {
    return GetIntegralDecompress(std::move(input), result_type, stats);
  }
  switch (type.id()) {
    case LogicalTypeId::VARCHAR:
      return GetStringDecompress(std::move(input), result_type, stats);
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Type other than integral/string/variant marked for decompression!"));
  }
}

std::unique_ptr<Expression> CompressedMaterialization::GetGeometryDecompress(
  std::unique_ptr<Expression> input, const LogicalType& result_type,
  const BaseStatistics& stats) {
  D_ASSERT(result_type.id() == LogicalTypeId::GEOMETRY);
  auto decompress_function = CMGeometryPointDecompressFun::GetFunction();
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.emplace_back(std::move(input));

  BoundScalarFunction bound_function(decompress_function);
  bound_function.SetReturnType(result_type);
  auto result = std::make_unique<BoundFunctionExpression>(
    std::move(bound_function), std::move(arguments), nullptr);
  return std::move(result);
}

std::unique_ptr<Expression> CompressedMaterialization::GetIntegralDecompress(
  std::unique_ptr<Expression> input, const LogicalType& result_type,
  const BaseStatistics& stats) {
  D_ASSERT(!stats.CanHaveNoNull() || NumericStats::HasMinMax(stats));
  auto decompress_function =
    CMIntegralDecompressFun::GetFunction(input->GetReturnType(), result_type);
  const auto min =
    !stats.CanHaveNoNull() ? Value(result_type) : NumericStats::Min(stats);
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.emplace_back(std::move(input));
  arguments.emplace_back(std::make_unique<BoundConstantExpression>(min));

  BoundScalarFunction bound_function(decompress_function);
  bound_function.SetReturnType(result_type);

  auto result = std::make_unique<BoundFunctionExpression>(
    std::move(bound_function), std::move(arguments), nullptr);
  return std::move(result);
}

std::unique_ptr<Expression> CompressedMaterialization::GetStringDecompress(
  std::unique_ptr<Expression> input, const LogicalType& result_type,
  const BaseStatistics& stats) {
  D_ASSERT(!stats.CanHaveNoNull() || StringStats::HasMaxStringLength(stats));
  auto decompress_function =
    CMStringDecompressFun::GetFunction(input->GetReturnType());
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.emplace_back(std::move(input));

  BoundScalarFunction bound_function(decompress_function);
  bound_function.SetReturnType(result_type);

  auto result = std::make_unique<BoundFunctionExpression>(
    std::move(bound_function), std::move(arguments), nullptr);
  return std::move(result);
}

std::unique_ptr<Expression> CompressedMaterialization::GetVariantDecompress(
  std::unique_ptr<Expression> input, const LogicalType& result_type,
  const BaseStatistics& stats) {
  D_ASSERT(result_type.id() == LogicalTypeId::VARIANT);
  LogicalType shredded_type;
  std::unique_ptr<BaseStatistics> typed_stats;
  if (!CMHelper::GetVariantCompressInfo(stats, shredded_type, typed_stats)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Could not obtain compress info for VARIANT decompression!"));
  }
  if (input->GetReturnType() != shredded_type) {
    // The cast to the shredded type was compressed further, decompress to the
    // shredded type first
    if (shredded_type.IsIntegral()) {
      input =
        GetIntegralDecompress(std::move(input), shredded_type, *typed_stats);
    } else if (shredded_type.id() == LogicalTypeId::VARCHAR) {
      input =
        GetStringDecompress(std::move(input), shredded_type, *typed_stats);
    } else {  // LCOV_EXCL_START
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Cannot decompress to the shredded type of a VARIANT!"));
    }  // LCOV_EXCL_STOP
  }
  return BoundCastExpression::AddCastToType(context, std::move(input),
                                            result_type);
}

}  // namespace duckdb
