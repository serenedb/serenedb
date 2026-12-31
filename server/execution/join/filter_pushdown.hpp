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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/projection_index.hpp"
#include "iresearch/utils/constants.hpp"
#include "server/optimizer/runtime_filter_cast.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/table_filter.hpp"
#include "server/planner/operator/join_type.hpp"

namespace duckdb {

class DataChunk;
class DynamicTableFilterSet;
class LogicalGet;
class JoinHashTable;
class PhysicalOperator;
class PhysicalComparisonJoin;
class BloomFilter;
struct GlobalUngroupedAggregateState;
struct LocalUngroupedAggregateState;

enum class JoinFilterPushdownMode : uint8_t {
  //! The pushed expression can be reconstructed on top of the raw scan value
  //! for BF/PRF runtime filters
  RECONSTRUCT_EXPRESSION,
  //! Only storage-domain filters are safe; BF/PRF reconstruction on raw scan
  //! values is not
  STORAGE_ONLY,
};

struct JoinFilterPushdownColumn {
  //! Clone the owned expression only when changing a column or retaining it in
  //! a target.
  JoinFilterPushdownColumn Copy() const {
    JoinFilterPushdownColumn result;
    result.join_filter_idx = join_filter_idx;
    result.comparison = comparison;
    result.probe_column_index = probe_column_index;
    result.storage_type = storage_type;
    result.mode = mode;
    result.passes_compression = passes_compression;
    result.input_expression =
      input_expression ? input_expression->Copy() : nullptr;
    return result;
  }

  //! Index into JoinFilterPushdownInfo::join_condition for this pushed column
  idx_t join_filter_idx = DConstants::INVALID_INDEX;
  ExpressionType comparison = ExpressionType::COMPARE_EQUAL;
  //! The probe column index to which this filter should be applied
  ColumnBinding probe_column_index;
  //! The type of the value in storage (LogicalGet)
  LogicalType storage_type;
  //! Whether runtime filters can reconstruct the pushed expression, or whether
  //! only storage-domain filters are safe
  JoinFilterPushdownMode mode = JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION;
  bool passes_compression = false;
  //! Filter input over BoundReferenceExpression(0) in the existing scan
  //! projection's type.
  std::unique_ptr<Expression> input_expression;
};

enum class DeferredRuntimeFilterType : uint8_t {
  BLOOM_FILTER,
  PREFIX_RANGE,
};

enum class InFilterMode : uint8_t {
  PRUNING_ONLY,
  ADAPTIVE_ROW_FILTERING,
};

struct DeferredRuntimeFilterPushdown {
  DeferredRuntimeFilterType type = DeferredRuntimeFilterType::BLOOM_FILTER;
  const PhysicalOperator* op = nullptr;
  std::shared_ptr<DynamicTableFilterSet> dynamic_filters;
  JoinFilterPushdownColumn column;
  ProjectionIndex filter_col_idx;
  //! The key column of the hash table the filter is built from
  idx_t key_idx = 0;
};

struct JoinFilterGlobalState {
  ~JoinFilterGlobalState();

  //! Global Min/Max aggregates for filter pushdown
  std::unique_ptr<GlobalUngroupedAggregateState> global_aggregate_state;
  std::vector<DeferredRuntimeFilterPushdown> deferred_runtime_filters;
};

struct JoinFilterLocalState {
  ~JoinFilterLocalState();

  //! Local Min/Max aggregates for filter pushdown
  std::unique_ptr<LocalUngroupedAggregateState> local_aggregate_state;
};

struct JoinFilterPushdownFilter {
  //! The dynamic table filter set where to push filters into
  std::shared_ptr<DynamicTableFilterSet> dynamic_filters;
  //! The columns for which we should generate filters
  std::vector<JoinFilterPushdownColumn> columns;
  //! Target scan estimate for filter costing when intervening operators reduce
  //! the probe cardinality.
  idx_t estimated_scan_cardinality = 0;
};

struct PushdownFilterTarget {
  PushdownFilterTarget(LogicalGet& get,
                       std::vector<JoinFilterPushdownColumn> columns_p)
    : get(get), columns(std::move(columns_p)) {}

  LogicalGet& get;
  std::vector<JoinFilterPushdownColumn> columns;
};

struct JoinFilterPushdownUtil {
  static bool PushdownJoinFilterExpression(const Expression& expr,
                                           JoinFilterPushdownColumn& filter);
  static bool JoinTypeIsSupported(JoinType join_type);
  static bool IsRangeComparison(ExpressionType comparison);
  //! Shared size guard for collecting probe-filter min/max and constructing the
  //! filter at finalization.
  static bool CanBuildProbeFilter(idx_t build_count, idx_t probe_count) {
    // Tiny pointer tables are cheap to probe; larger filters need enough probes
    // to amortize construction.
    static constexpr idx_t MIN_BUILD_COUNT = 1024;
    return build_count >= MIN_BUILD_COUNT && build_count <= probe_count / 2;
  }
};

struct JoinFilterPushdownInfo {
  //! The join condition indexes for which we compute the min/max aggregates
  std::vector<idx_t> join_condition;
  //! The probes to push the filter into
  std::vector<JoinFilterPushdownFilter> probe_info;
  //! Min/Max aggregates
  std::vector<std::unique_ptr<Expression>> min_max_aggregates;
  //! Whether the build side has a filter -> we might be able to push down a
  //! bloom filter into the probe side
  bool build_side_has_filter;
  bool probe_side_has_groups = false;

 public:
  //! Bound replicated prefix-range build state independently of the radix
  //! partitions.
  static constexpr idx_t MAX_PREFIX_RANGE_BUILD_MEMORY =
    16ULL * 1024ULL * 1024ULL;
  static idx_t GetMemoryBudget(ClientContext& context);
  static void InitializeBloomFilters(
    ClientContext& context, const PhysicalComparisonJoin& op, JoinHashTable& ht,
    std::shared_ptr<BloomFilter> recycled_filter = nullptr);
  static void FinalizeRuntimeFilters(
    ClientContext& context, JoinHashTable& ht,
    optional_ptr<JoinFilterGlobalState> gstate);

  void ClearFilters(const PhysicalOperator& op) const;
  std::unique_ptr<JoinFilterGlobalState> GetGlobalState(
    ClientContext& context, const PhysicalOperator& op) const;
  std::unique_ptr<JoinFilterLocalState> GetLocalState(
    JoinFilterGlobalState& gstate) const;

  void Sink(DataChunk& chunk, JoinFilterLocalState& lstate) const;
  void Combine(JoinFilterGlobalState& gstate,
               JoinFilterLocalState& lstate) const;
  void Finalize(ClientContext& context, JoinFilterGlobalState& gstate,
                const PhysicalComparisonJoin& op) const;

  std::unique_ptr<DataChunk> FinalizeMinMax(
    JoinFilterGlobalState& gstate) const;
  void RejectProbeRows(const PhysicalOperator& op) const;
  void FinalizeFilters(ClientContext& context, const PhysicalComparisonJoin& op,
                       DataChunk& final_min_max, optional_ptr<JoinHashTable> ht,
                       bool allow_bloom_filters,
                       bool allow_prefix_range_filters,
                       JoinFilterGlobalState& gstate) const;

 private:
  struct FilterFinalizer;

  bool PushInFilter(ClientContext& context,
                    const JoinFilterPushdownFilter& info,
                    const JoinFilterPushdownColumn& column, JoinHashTable& ht,
                    const PhysicalOperator& op, idx_t filter_idx,
                    ProjectionIndex filter_col_idx, InFilterMode mode,
                    optional_ptr<const uhugeint_t> build_key_span) const;

  void DeferRuntimeFilter(DeferredRuntimeFilterType type,
                          const PhysicalOperator& op,
                          const JoinFilterPushdownFilter& info,
                          const JoinFilterPushdownColumn& column,
                          ProjectionIndex filter_col_idx, idx_t key_idx,
                          JoinFilterGlobalState& gstate) const;
  bool CanUseInFilter(const ClientContext& context,
                      optional_ptr<JoinHashTable> ht,
                      const ExpressionType& cmp) const;
  bool CanUseBloomFilter(const JoinFilterPushdownFilter& info,
                         const ClientContext& context,
                         const PhysicalComparisonJoin& op,
                         const ExpressionType& cmp,
                         optional_ptr<JoinHashTable> ht,
                         bool is_filtering) const;
};

}  // namespace duckdb
