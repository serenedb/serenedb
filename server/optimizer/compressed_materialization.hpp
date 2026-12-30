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

#pragma once

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/top_n.hpp"

namespace duckdb {

class Optimizer;
class ClientContext;
class LogicalOperator;
class LogicalAggregate;
class LogicalProjection;
class Expression;
class BoundColumnRefExpression;
class BoundFunctionExpression;
class ColumnBindingReplacer;
struct JoinCondition;

enum class CompressedMaterializationType : uint8_t {
  INVALID = 0,
  //! Use the opaque internal (de-)compress functions
  FUNCTION = 1,
  //! Use down- and upcasts that are transparent to subsequent optimizers
  CAST = 2,
};

struct CMChildInfo {
 public:
  CMChildInfo(LogicalOperator& op,
              const column_binding_set_t& referenced_bindings);

 public:
  //! Bindings and types before compressing
  std::vector<ColumnBinding> bindings_before;
  std::vector<LogicalType>& types;
  //! Whether the input binding is eligible for compression
  std::vector<bool> can_compress;

  //! Bindings after compressing
  std::vector<ColumnBinding> bindings_after;
};

struct CMBindingInfo {
 public:
  explicit CMBindingInfo(ColumnBinding binding_p, const LogicalType& type_p)
    : binding(binding_p), type(type_p) {}

 public:
  ColumnBinding binding;

  //! Type before compressing
  LogicalType type;
  CompressedMaterializationType materialization_type{
    CompressedMaterializationType::INVALID};
  std::unique_ptr<BaseStatistics> stats;
};

struct CompressedMaterializationInfo {
 public:
  CompressedMaterializationInfo(
    LogicalOperator& op, std::vector<idx_t>&& child_idxs,
    const column_binding_set_t& referenced_bindings);

 public:
  //! Mapping from incoming bindings to outgoing bindings
  column_binding_map_t<CMBindingInfo> binding_map;

  //! Operator child info
  std::vector<idx_t> child_idxs;
  std::vector<CMChildInfo> child_info;
};

struct CompressExpression {
 public:
  CompressExpression(std::unique_ptr<Expression> expression_p,
                     std::unique_ptr<BaseStatistics> stats_p,
                     CompressedMaterializationType materialization_type_p)
    : expression(std::move(expression_p)),
      stats(std::move(stats_p)),
      materialization_type(materialization_type_p) {}

 public:
  std::unique_ptr<Expression> expression;
  std::unique_ptr<BaseStatistics> stats;
  CompressedMaterializationType materialization_type;
};

using statistics_map_t = column_binding_map_t<std::unique_ptr<BaseStatistics>>;

//! The CompressedMaterialization optimizer compressed columns using
//! projections, based on available statistics, but only if the data enters a
//! materializing operator
class CompressedMaterialization {
 private:
  struct VariantJoinKeyInfo {
    optional_ptr<const Expression> child;
    LogicalType shredded_type;
    std::unique_ptr<BaseStatistics> typed_stats;
  };

  //! Somewhat defensive constants that try to limit when compressed
  //! materialization is triggered for joins We only consider compressed
  //! materialization for joins when the build cardinality is greater than this
  static constexpr idx_t JOIN_BUILD_CARDINALITY_THRESHOLD = 1048576;
  //! If the cardinality > threshold, we always perform compressed
  //! materialization if there are this many columns
  static constexpr idx_t JOIN_BUILD_COLUMN_COUNT_THRESHOLD = 20;
  //! If not, we perform compressed materialization if join result cardinality >
  //! build cardinality * this threshold
  static constexpr double JOIN_CARDINALITY_RATIO_THRESHOLD = 8;

 public:
  CompressedMaterialization(
    Optimizer& optimizer, LogicalOperator& root,
    statistics_map_t& statistics_map, bool& types_resolved,
    bool& removed_expressions,
    const std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>&
      path);

  void Compress(std::unique_ptr<LogicalOperator>& op);

 private:
  //! Compress materializing operators
  void BucketDateTruncGroups(std::unique_ptr<LogicalOperator>& op);
  void CompressAggregate(std::unique_ptr<LogicalOperator>& op);
  bool CompressOrderedDistinct(std::unique_ptr<LogicalOperator>& op);
  void PullUpSortKeys(LogicalAggregate& aggregate);
  void CompressComparisonJoin(std::unique_ptr<LogicalOperator>& op);
  void CompressOrder(std::unique_ptr<LogicalOperator>& op);

  //! Update statistics after compressing
  void UpdateComparisonJoinStats(LogicalOperator& join);
  void UpdateOrderStats(std::vector<BoundOrderByNode>& orders);
  bool KeepsManyRows(LogicalTopN& top_n);

  //! Adds bindings referenced in expression to referenced_bindings
  static void GetReferencedBindings(const Expression& expression,
                                    column_binding_set_t& referenced_bindings);
  static bool IsVariantWrapperFunction(const BoundFunctionExpression& expr);
  static optional_ptr<const BoundColumnRefExpression>
  TryGetVariantWrapperColumnRef(const Expression& expr);
  //! Updates CMBindingInfo in the binding_map in info
  void UpdateBindingInfo(CompressedMaterializationInfo& info,
                         const ColumnBinding& binding,
                         CompressedMaterializationType materialization_type);
  optional_ptr<BaseStatistics> GetVariantWrapperStats(const Expression& expr);

  //! Create (de)compress projections around the operator
  bool CreateProjections(std::unique_ptr<LogicalOperator>& op,
                         CompressedMaterializationInfo& info);
  bool TryCompressChild(
    CompressedMaterializationInfo& info, const CMChildInfo& child_info,
    std::vector<std::unique_ptr<CompressExpression>>& compress_expressions);
  void CreateCompressProjection(
    LogicalOperator& materializing_op,
    std::unique_ptr<LogicalOperator>& child_op,
    std::vector<std::unique_ptr<CompressExpression>> compress_exprs,
    CompressedMaterializationInfo& info, CMChildInfo& child_info);
  bool CompressIntoChildProjection(LogicalOperator& aggregate,
                                   ColumnBinding binding,
                                   CompressExpression& compress);
  bool CompressColumn(LogicalProjection& projection, idx_t column,
                      std::unique_ptr<Expression> compress,
                      const BaseStatistics& stats);
  bool CancelRestoreBelow(LogicalProjection& holder, idx_t column,
                          const BoundFunctionExpression& compress,
                          const BaseStatistics& stats);
  void InlinePassThroughChildren(LogicalProjection& projection);
  void ReplaceAbove(ColumnBindingReplacer& replacer,
                    optional_ptr<LogicalOperator> first,
                    LogicalOperator& replaced_subtree);
  void CreateDecompressProjection(std::unique_ptr<LogicalOperator>& op,
                                  CompressedMaterializationInfo& info);
  std::unique_ptr<Expression> CreateRestoreExpression(
    std::unique_ptr<Expression> input, const CMBindingInfo& binding_info,
    const BaseStatistics& stats);

  //! Create expressions that apply a scalar compression function
  std::unique_ptr<CompressExpression> GetCompressExpression(
    const ColumnBinding& binding, const LogicalType& type,
    const bool& can_compress);
  std::unique_ptr<CompressExpression> GetCompressExpression(
    std::unique_ptr<Expression> input, const BaseStatistics& stats);
  std::unique_ptr<CompressExpression> GetIntegralCompress(
    std::unique_ptr<Expression> input, const BaseStatistics& stats);
  std::unique_ptr<CompressExpression> GetStringCompress(
    std::unique_ptr<Expression> input, const BaseStatistics& stats);
  std::unique_ptr<CompressExpression> GetGeometryCompress(
    std::unique_ptr<Expression> input, const BaseStatistics& stats);
  static bool GetVariantCompressInfo(
    const BaseStatistics& stats, LogicalType& shredded_type,
    std::unique_ptr<BaseStatistics>& typed_stats);
  std::unique_ptr<CompressExpression> GetVariantCompress(
    std::unique_ptr<Expression> input, const BaseStatistics& stats);
  bool TryGetVariantJoinKeyInfo(const Expression& expr,
                                VariantJoinKeyInfo& result);
  static std::unique_ptr<BaseStatistics> CastVariantJoinKeyStats(
    const VariantJoinKeyInfo& key_info, const LogicalType& target_type);
  std::unique_ptr<Expression> CreateVariantJoinKeyCast(
    std::unique_ptr<Expression> input, const LogicalType& shredded_type,
    const LogicalType& target_type);
  bool TryCompressVariantComparisonJoinKey(JoinCondition& condition);

  //! Create an expression that applies a scalar decompression function
  std::unique_ptr<Expression> GetDecompressExpression(
    std::unique_ptr<Expression> input, const LogicalType& result_type,
    const BaseStatistics& stats);
  std::unique_ptr<Expression> GetIntegralDecompress(
    std::unique_ptr<Expression> input, const LogicalType& result_type,
    const BaseStatistics& stats);
  std::unique_ptr<Expression> GetStringDecompress(
    std::unique_ptr<Expression> input, const LogicalType& result_type,
    const BaseStatistics& stats);
  std::unique_ptr<Expression> GetGeometryDecompress(
    std::unique_ptr<Expression> input, const LogicalType& result_type,
    const BaseStatistics& stats);
  std::unique_ptr<Expression> GetVariantDecompress(
    std::unique_ptr<Expression> input, const LogicalType& result_type,
    const BaseStatistics& stats);

 private:
  Optimizer& optimizer;
  ClientContext& context;
  //! The root of the query plan
  optional_ptr<LogicalOperator> root;
  //! The map of ColumnBinding -> statistics for the various nodes
  statistics_map_t& statistics_map;
  bool& types_resolved;
  bool& removed_expressions;
  const std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>>&
    path;
  optional_ptr<LogicalOperator> materializing_parent;
  column_binding_set_t bucketed_groups;
};

}  // namespace duckdb
