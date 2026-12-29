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

#include "iresearch/execution/operator/join/join_filter_pushdown.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/join_hashtable.hpp"
#include "iresearch/execution/operator/aggregate/ungrouped_aggregate_state.hpp"
#include "iresearch/execution/operator/join/physical_comparison_join.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/optimizer/filter_combiner.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/table_filter_set.hpp"
#include "iresearch/planner/table_filter_state.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {

struct JoinFilterPushdownConfig {
  //! Building the bloom filter is costly on the build side to make probing
  //! faster, so only use it if there are less build tuples than probing tuples
  static constexpr double BUILD_TO_PROBE_RATIO_THRESHOLD = 1.0;
  //! If we have a build side without a filter, only build the bloom filter if
  //! the ratio/size is small enough
  static constexpr double NON_FILTERING_RATIO_THRESHOLD = 0.1;
  static constexpr idx_t NON_FILTERING_BUILD_SIDE_THRESHOLD = 4194304;
  //! Max build/probe ratio at which a multi-key join builds per-key-column
  //! filters
  static constexpr double MULTI_KEY_RATIO_THRESHOLD = 0.05;
  //! A join is expected to stay in memory while its estimated build side is
  //! below this share of the memory budget
  static constexpr idx_t LIKELY_IN_MEMORY_BUILD_MEMORY_FRACTION = 4;
  static constexpr idx_t MAX_MEMORY_FRACTION = 64;
  //! A build side with more rows than the threshold can still have few distinct
  //! values in one of its key columns, e.g. the partition key of a multi-column
  //! join. Counting them requires a scan of the key column, so only build sides
  //! up to this many rows are scanned.
  static constexpr idx_t IN_FILTER_MAX_BUILD_SCAN_COUNT = 65536;
  static constexpr idx_t SMALL_EXACT_PRF_BITS = 1ULL << 26;
};

idx_t JoinFilterPushdownInfo::GetMemoryBudget(ClientContext& context) {
  return BufferManager::GetBufferManager(context).GetMaxMemory() /
         JoinFilterPushdownConfig::MAX_MEMORY_FRACTION;
}

//! Whether the build side is expected to exceed the memory budget and spill
static bool JoinIsLikelyExternal(ClientContext& context,
                                 const PhysicalComparisonJoin& op) {
  SDB_IF_FAILURE("force_external") { return true; }
  idx_t row_width = sizeof(data_ptr_t) +
                    sizeof(hash_t);  // per-row pointer table and hash overhead
  for (auto& type : op.children[1].get().GetTypes()) {
    row_width += GetTypeIdSize(type.InternalType());
  }
  const auto memory_budget =
    BufferManager::GetBufferManager(context).GetMaxMemory();
  return op.children[1].get().estimated_cardinality >
         memory_budget /
           JoinFilterPushdownConfig::LIKELY_IN_MEMORY_BUILD_MEMORY_FRACTION /
           row_width;
}

//! Whether to accumulate bloom filters during Sink. Only an external join needs
//! that: its finalize only ever materializes some partitions, so a filter built
//! there would be incomplete, while every row passes through Sink. An in-memory
//! join builds its filters during finalize instead, where the actual build
//! count and the competing filter choices are known. The estimate-based checks
//! mirror CanUseBloomFilter, which decides publication once the actual build
//! count is known.
static bool ShouldBuildBloomFilterInSink(ClientContext& context,
                                         const PhysicalComparisonJoin& op) {
  if (!op.filter_pushdown || op.filter_pushdown->probe_info.empty()) {
    return false;
  }
  const auto equality_count = absl::c_count_if(
    op.conditions, [](const JoinCondition& cond) { return cond.IsEquality(); });
  if (equality_count == 0) {
    return false;
  }
  const auto build_estimate =
    static_cast<double>(op.children[1].get().estimated_cardinality);
  const auto probe_estimate =
    static_cast<double>(op.children[0].get().estimated_cardinality);
  if (build_estimate >
      JoinFilterPushdownConfig::BUILD_TO_PROBE_RATIO_THRESHOLD *
        probe_estimate) {
    return false;
  }
  if (equality_count > 1 &&
      build_estimate >
        JoinFilterPushdownConfig::MULTI_KEY_RATIO_THRESHOLD * probe_estimate) {
    return false;
  }
  if (!op.filter_pushdown->build_side_has_filter &&
      !op.filter_pushdown->probe_side_has_groups &&
      build_estimate > JoinFilterPushdownConfig::NON_FILTERING_RATIO_THRESHOLD *
                         probe_estimate &&
      build_estimate >
        JoinFilterPushdownConfig::NON_FILTERING_BUILD_SIDE_THRESHOLD) {
    return false;
  }
  return JoinIsLikelyExternal(context, op);
}

JoinFilterGlobalState::~JoinFilterGlobalState() = default;

JoinFilterLocalState::~JoinFilterLocalState() = default;

void JoinFilterPushdownInfo::ClearFilters(const PhysicalOperator& op) const {
  for (auto& info : probe_info) {
    info.dynamic_filters->ClearFilters(op);
  }
}

std::unique_ptr<JoinFilterGlobalState> JoinFilterPushdownInfo::GetGlobalState(
  ClientContext& context, const PhysicalOperator& op) const {
  // clear any previously set filters
  // we can have previous filters for this operator in case of e.g. recursive
  // CTEs
  ClearFilters(op);
  auto result = std::make_unique<JoinFilterGlobalState>();
  result->global_aggregate_state =
    std::make_unique<GlobalUngroupedAggregateState>(
      BufferAllocator::Get(context), min_max_aggregates);
  return result;
}

std::unique_ptr<JoinFilterLocalState> JoinFilterPushdownInfo::GetLocalState(
  JoinFilterGlobalState& gstate) const {
  auto result = std::make_unique<JoinFilterLocalState>();
  result->local_aggregate_state =
    std::make_unique<LocalUngroupedAggregateState>(
      *gstate.global_aggregate_state);
  return result;
}

void JoinFilterPushdownInfo::InitializeBloomFilters(
  ClientContext& context, const PhysicalComparisonJoin& op, JoinHashTable& ht,
  std::shared_ptr<BloomFilter> recycled_filter) {
  // a published filter is shared with probe-side scans and immutable, so it
  // cannot be reused
  if (recycled_filter && recycled_filter->IsPublished()) {
    recycled_filter.reset();
  }
  if (!ShouldBuildBloomFilterInSink(context, op)) {
    ht.SetBloomFilters({});
    // an in-memory join builds its filter during finalize, which can still
    // reuse the allocation; an iteration without a filter must not clear a slot
    // that finalize has not consumed yet
    if (recycled_filter) {
      ht.SetRecycledBloomFilter(std::move(recycled_filter));
    }
    return;
  }
  const auto build_estimate =
    std::max<idx_t>(op.children[1].get().estimated_cardinality, 1);
  if (!ht.HasSingleEqualityKey()) {
    // the hash table hashes all keys together, so each pushed key column gets a
    // filter of its own
    std::vector<idx_t> key_idxs;
    key_idxs.reserve(op.conditions.size());
    for (auto& info : op.filter_pushdown->probe_info) {
      for (auto& column : info.columns) {
        const auto key_idx =
          op.filter_pushdown->join_condition[column.join_filter_idx];
        if (op.conditions[key_idx].IsEquality() &&
            column.mode == JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION &&
            !absl::c_linear_search(key_idxs, key_idx)) {
          key_idxs.push_back(key_idx);
        }
      }
    }
    ht.InitializeBloomFilters(key_idxs, build_estimate,
                              GetMemoryBudget(context));
    return;
  }
  if (!recycled_filter) {
    recycled_filter = std::make_shared<BloomFilter>();
  }
  recycled_filter->Initialize(context, build_estimate);
  ht.SetBloomFilter(0, std::move(recycled_filter));
}

void JoinFilterPushdownInfo::Sink(DataChunk& chunk,
                                  JoinFilterLocalState& lstate) const {
  // if we are pushing any filters into a probe-side, compute the min/max over
  // the columns that we are pushing
  for (idx_t pushdown_idx = 0; pushdown_idx < join_condition.size();
       pushdown_idx++) {
    auto join_condition_idx = join_condition[pushdown_idx];
    for (idx_t i = 0; i < 2; i++) {
      idx_t aggr_idx = pushdown_idx * 2 + i;
      lstate.local_aggregate_state->Sink(chunk, join_condition_idx, aggr_idx,
                                         chunk.size());
    }
  }
}

void JoinFilterPushdownInfo::Combine(JoinFilterGlobalState& gstate,
                                     JoinFilterLocalState& lstate) const {
  gstate.global_aggregate_state->Combine(*lstate.local_aggregate_state);
}

static idx_t InFilterMaxBuildScanCount(idx_t dynamic_or_filter_threshold) {
  return std::max<idx_t>(
    dynamic_or_filter_threshold,
    JoinFilterPushdownConfig::IN_FILTER_MAX_BUILD_SCAN_COUNT);
}

bool JoinFilterPushdownInfo::CanUseInFilter(const ClientContext& context,
                                            optional_ptr<JoinHashTable> ht,
                                            const ExpressionType& cmp) const {
  auto dynamic_or_filter_threshold =
    Settings::Get<DynamicOrFilterThresholdSetting>(context);
  if (dynamic_or_filter_threshold <= 1) {
    return false;
  }
  return ht && ht->Count() > 1 &&
         ht->Count() <=
           InFilterMaxBuildScanCount(dynamic_or_filter_threshold) &&
         IsEqualityComparison(cmp);
}

bool JoinFilterPushdownInfo::CanUseBloomFilter(
  const JoinFilterPushdownFilter& info, const ClientContext& context,
  const PhysicalComparisonJoin& op, const ExpressionType& cmp,
  optional_ptr<JoinHashTable> ht, bool is_filtering) const {
  if (!ht) {
    return false;
  }

  // bf is only supported for equality conditions
  if (!IsEqualityComparison(cmp)) {
    return false;
  }

  auto build_count = ht->Count();
  if (build_count == 0) {
    build_count = ht->GetSinkCollection().Count();
  }
  auto probe_cardinality = op.children[0].get().estimated_cardinality;
  if (is_filtering) {
    probe_cardinality =
      std::max(info.estimated_scan_cardinality, probe_cardinality);
  }
  const double build_to_probe_ratio =
    static_cast<double>(build_count) / static_cast<double>(probe_cardinality);
  if (build_to_probe_ratio >
      JoinFilterPushdownConfig::BUILD_TO_PROBE_RATIO_THRESHOLD) {
    return false;
  }

  // if we have a build side without a filter, only build the bloom filter if
  // the ratio/size is small enough
  if (!is_filtering &&
      build_to_probe_ratio >
        JoinFilterPushdownConfig::NON_FILTERING_RATIO_THRESHOLD &&
      build_count >
        JoinFilterPushdownConfig::NON_FILTERING_BUILD_SIDE_THRESHOLD) {
    return false;
  }

  // per-key filters only pay off when the build side is much smaller than the
  // probe side
  if (!ht->HasSingleEqualityKey() &&
      build_to_probe_ratio >
        JoinFilterPushdownConfig::MULTI_KEY_RATIO_THRESHOLD) {
    return false;
  }

  return true;
}

struct RuntimeFilterInput {
  std::unique_ptr<Expression> expression;
  bool preserves_cast_errors;
};

static RuntimeFilterInput CreateRuntimeFilterInputExpression(
  const JoinFilterPushdownColumn& column, const LogicalType& runtime_type) {
  bool preserves_cast_errors = false;
  auto expression = RuntimeFilterCastUtil::CreateRuntimeFilterInputExpression(
    column, preserves_cast_errors);
  D_ASSERT(
    expression->GetReturnType() ==
    RuntimeFilterCastUtil::GetRuntimeFilterInputType(column, runtime_type));
  return {std::move(expression), preserves_cast_errors};
}

static std::unique_ptr<Expression> RetainRuntimeFilterNulls(
  std::unique_ptr<Expression> filter_expr,
  std::unique_ptr<Expression> null_check_input) {
  if (!null_check_input) {
    return filter_expr;
  }
  // Retain NULL join keys and inputs whose original cast can fail.
  auto null_check = ExpressionFilter::CreateNullCheckExpression(
    std::move(null_check_input), ExpressionType::OPERATOR_IS_NULL);
  return std::make_unique<BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_OR, std::move(null_check),
    std::move(filter_expr));
}

void JoinFilterPushdownInfo::DeferRuntimeFilter(
  DeferredRuntimeFilterType type, const PhysicalOperator& op,
  const JoinFilterPushdownFilter& info, const JoinFilterPushdownColumn& column,
  ProjectionIndex filter_col_idx, idx_t key_idx,
  JoinFilterGlobalState& gstate) const {
  gstate.deferred_runtime_filters.emplace_back(
    type, &op, info.dynamic_filters, column.Copy(), filter_col_idx, key_idx);
}

std::unique_ptr<DataChunk> JoinFilterPushdownInfo::FinalizeMinMax(
  JoinFilterGlobalState& gstate) const {
  // finalize the min/max aggregates
  std::vector<LogicalType> min_max_types;
  min_max_types.reserve(min_max_aggregates.size());
  for (auto& aggr_expr : min_max_aggregates) {
    min_max_types.push_back(aggr_expr->GetReturnType());
  }
  auto final_min_max = std::make_unique<DataChunk>();
  final_min_max->Initialize(Allocator::DefaultAllocator(), min_max_types, 1);

  gstate.global_aggregate_state->Finalize(*final_min_max);
  return final_min_max;
}

static std::unique_ptr<ExpressionFilter>
CreateSelectivityOptionalExpressionFilter(
  std::unique_ptr<Expression> child_expr, const LogicalType& column_type,
  SelectivityOptionalFilterType type) {
  float selectivity_threshold;
  idx_t n_vectors_to_check;
  GetThresholdAndVectorsToCheck(type, selectivity_threshold,
                                n_vectors_to_check);
  return std::make_unique<ExpressionFilter>(
    CreateSelectivityOptionalFilterExpression(
      std::move(child_expr), column_type, selectivity_threshold,
      n_vectors_to_check));
}

static std::unique_ptr<Expression> CreateRuntimeFilterExpression(
  JoinHashTable& ht, const DeferredRuntimeFilterPushdown& deferred,
  float selectivity_threshold, idx_t n_vectors_to_check) {
  const auto key_idx = deferred.key_idx;
  const auto is_bloom_filter =
    deferred.type == DeferredRuntimeFilterType::BLOOM_FILTER;
  // a filter that is not sealed does not describe the complete build side -
  // publishing it would drop rows - and a filter that saturated is not worth
  // the hashing it costs the scan
  if (is_bloom_filter && !ht.HasPublishableBloomFilter(key_idx)) {
    return nullptr;
  }
  const auto key_name = ht.conditions[key_idx].GetRHS().ToString();
  const auto key_type = ht.conditions[key_idx].GetLHS().GetReturnType();
  auto filter_input_type =
    RuntimeFilterCastUtil::GetRuntimeFilterInputType(deferred.column, key_type);
  auto input = CreateRuntimeFilterInputExpression(deferred.column, key_type);
  const auto filters_null_values =
    !input.preserves_cast_errors && !ht.NullValuesAreEqual(key_idx);
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(input.expression));

  if (is_bloom_filter) {
    auto bloom_filter = ht.GetBloomFilter(key_idx);
    // the filter escapes to probe-side scans here, so a later recursive
    // iteration must not reuse it
    bloom_filter->EnsurePublished();
    return std::make_unique<BoundFunctionExpression>(
      BoundScalarFunction(BloomFilterScalarFun::GetFunction(filter_input_type)),
      std::move(children),
      std::make_unique<BloomFilterFunctionData>(
        std::move(bloom_filter), filters_null_values, key_name, key_type,
        selectivity_threshold, n_vectors_to_check));
  }
  auto prefix_range_filter = ht.GetPrefixRangeFilter(key_idx);
  D_ASSERT(prefix_range_filter && prefix_range_filter->IsInitialized());
  ht.EnsurePrefixRangeFilterPublished(key_idx);
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(PrefixRangeScalarFun::GetFunction(filter_input_type)),
    std::move(children),
    std::make_unique<PrefixRangeFunctionData>(
      prefix_range_filter, filters_null_values, key_name, key_type,
      selectivity_threshold, n_vectors_to_check));
}

static void PublishDeferredRuntimeFilters(ClientContext& context,
                                          JoinHashTable& ht,
                                          JoinFilterGlobalState& gstate) {
  for (auto& deferred : gstate.deferred_runtime_filters) {
    float selectivity_threshold;
    idx_t n_vectors_to_check;
    GetThresholdAndVectorsToCheck(
      deferred.type == DeferredRuntimeFilterType::BLOOM_FILTER
        ? SelectivityOptionalFilterType::BF
        : SelectivityOptionalFilterType::PRF,
      selectivity_threshold, n_vectors_to_check);
    auto filter_expr = CreateRuntimeFilterExpression(
      ht, deferred, selectivity_threshold, n_vectors_to_check);
    if (!filter_expr) {
      continue;
    }
    deferred.dynamic_filters->PushFilter(
      *deferred.op, deferred.filter_col_idx,
      std::make_unique<ExpressionFilter>(
        CreateSelectivityOptionalFilterExpression(
          std::move(filter_expr), deferred.column.storage_type,
          selectivity_threshold, n_vectors_to_check)));
    DUCKDB_LOG(context, PhysicalOperatorLogType, *deferred.op,
               "PhysicalHashJoin", "PublishRuntimeFilter",
               {{"kind", std::string(magic_enum::enum_name(deferred.type))},
                {"storage_type", deferred.column.storage_type.ToString()},
                {"reconstruction_mode",
                 std::string(magic_enum::enum_name(deferred.column.mode))},
                {"uses_try_cast",
                 absl::StrCat(RuntimeFilterCastUtil::RuntimeFilterUsesTryCast(
                   deferred.column))}});
  }
  gstate.deferred_runtime_filters.clear();
}

static void CreateDynamicMinMaxFilter(const PhysicalComparisonJoin& op,
                                      const JoinFilterPushdownFilter& info,
                                      const ProjectionIndex& filter_col_idx,
                                      std::unique_ptr<Expression> filter_expr,
                                      const LogicalType& column_type,
                                      bool selectivity_optional) {
  if (!filter_expr) {
    return;
  }
  if (selectivity_optional) {
    info.dynamic_filters->PushFilter(op, filter_col_idx,
                                     CreateSelectivityOptionalExpressionFilter(
                                       std::move(filter_expr), column_type,
                                       SelectivityOptionalFilterType::MIN_MAX));
  } else {
    info.dynamic_filters->PushFilter(
      op, filter_col_idx,
      std::make_unique<ExpressionFilter>(
        CreateOptionalFilterExpression(std::move(filter_expr), column_type)));
  }
}

static std::unique_ptr<Expression> CreateComparisonExpressionFilter(
  ExpressionType comparison_type, std::unique_ptr<Expression> input,
  const Value& constant, const LogicalType& comparison_logical_type) {
  auto constant_value = constant.DefaultTryCastAs(comparison_logical_type);
  if (!constant_value) {
    return nullptr;
  }
  return BoundComparisonExpression::Create(
    comparison_type, std::move(input),
    std::make_unique<BoundConstantExpression>(std::move(*constant_value)));
}

static std::unique_ptr<Expression> CreateComparisonExpressionFilter(
  ExpressionType comparison_type, const Value& constant,
  const LogicalType& column_type) {
  auto column = std::make_unique<BoundReferenceExpression>(column_type, 0ULL);
  return CreateComparisonExpressionFilter(comparison_type, std::move(column),
                                          constant, column_type);
}

static std::unique_ptr<Expression> CreateJoinFilterComparisonExpression(
  const JoinFilterPushdownColumn& column, ExpressionType comparison_type,
  const Value& constant, const LogicalType& comparison_logical_type,
  bool reconstruct_expression, bool retain_nulls) {
  if (!reconstruct_expression) {
    D_ASSERT(!retain_nulls);
    return CreateComparisonExpressionFilter(comparison_type, constant,
                                            comparison_logical_type);
  }
  auto input =
    CreateRuntimeFilterInputExpression(column, comparison_logical_type);
  auto input_type = input.expression->GetReturnType();
  std::unique_ptr<Expression> null_check_input;
  if (input.preserves_cast_errors || retain_nulls) {
    null_check_input = input.expression->Copy();
  }
  if (comparison_type == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
    comparison_type = ExpressionType::COMPARE_EQUAL;
  }
  auto filter_expr = CreateComparisonExpressionFilter(
    comparison_type, std::move(input.expression), constant, input_type);
  if (!filter_expr) {
    return nullptr;
  }
  return RetainRuntimeFilterNulls(std::move(filter_expr),
                                  std::move(null_check_input));
}

static bool CollectInFilterValues(ClientContext& context,
                                  TupleDataCollection& collection,
                                  column_t column_index,
                                  const LogicalType& filter_input_type,
                                  idx_t threshold, bool retain_nulls,
                                  std::vector<Value>& in_list) {
  const auto total_count = collection.Count();
  if (total_count == 0) {
    return false;
  }
  TupleDataScanState scan_state;
  collection.InitializeScan(scan_state, {column_index},
                            TupleDataPinProperties::UNPIN_AFTER_DONE);
  DataChunk build_keys;
  collection.InitializeScanChunk(scan_state, build_keys);
  GroupedAggregateHashTable distinct_keys(context, Allocator::Get(context),
                                          {filter_input_type});
  const auto needs_cast = build_keys.data[0].GetType() != filter_input_type;
  DataChunk keys;
  if (needs_cast) {
    keys.Initialize(context, {filter_input_type});
  } else {
    keys.InitializeEmpty({filter_input_type});
  }
  in_list.reserve(std::min(total_count, threshold + 1));
  Vector addresses(LogicalType::POINTER);
  SelectionVector new_groups(STANDARD_VECTOR_SIZE);
  CastFunctionSet cast_functions;
  GetCastFunctionInput cast_input;
  idx_t scanned_count = 0;
  // Read one chunk at a time so oversized filters can stop early.
  while (collection.Scan(scan_state, build_keys)) {
    keys.Reset();
    const auto count = build_keys.size();
    scanned_count += count;
    auto& build_vector = build_keys.data[0];
    if (!needs_cast) {
      keys.data[0].Reference(build_vector);
    } else {
      std::string error;
      if (!VectorOperations::TryCast(cast_functions, cast_input, build_vector,
                                     keys.data[0], count, &error)) {
        return false;
      }
    }
    keys.CheckCardinality(count);
    const auto new_count =
      distinct_keys.FindOrCreateGroups(keys, addresses, new_groups);
    for (idx_t i = 0; i < new_count; i++) {
      auto value = keys.data[0].GetValue(new_groups.get_index(i));
      if (value.IsNull()) {
        if (retain_nulls) {
          continue;
        }
        return false;
      }
      in_list.push_back(std::move(value));
      if (in_list.size() > threshold) {
        return false;
      }
    }
  }
  return scanned_count == total_count;
}

bool JoinFilterPushdownInfo::PushInFilter(
  ClientContext& context, const JoinFilterPushdownFilter& info,
  const JoinFilterPushdownColumn& column, JoinHashTable& ht,
  const PhysicalOperator& op, idx_t filter_idx, ProjectionIndex filter_col_idx,
  InFilterMode mode, optional_ptr<const uhugeint_t> build_key_span) const {
  // Generate an IN filter by scanning the build-side key column.
  auto build_idx = join_condition[filter_idx];
  const auto& runtime_type = ht.conditions[build_idx].GetLHS().GetReturnType();

  const auto retain_nulls = ht.conditions[build_idx].GetComparisonType() ==
                            ExpressionType::COMPARE_NOT_DISTINCT_FROM;
  const auto reconstruct_expression =
    retain_nulls ||
    RuntimeFilterCastUtil::RequiresRuntimeFilterExpressionReconstruction(
      column);
  auto filter_input_type = column.storage_type;
  std::unique_ptr<Expression> filter_input;
  std::unique_ptr<Expression> null_check_input;
  if (reconstruct_expression) {
    auto input = CreateRuntimeFilterInputExpression(column, runtime_type);
    filter_input_type = input.expression->GetReturnType();
    if (input.preserves_cast_errors || retain_nulls) {
      null_check_input = input.expression->Copy();
    }
    filter_input = std::move(input.expression);
  } else {
    filter_input = std::make_unique<BoundReferenceExpression>(
      column.storage_type, static_cast<idx_t>(0));
  }

  auto max_distinct_keys =
    Settings::Get<DynamicOrFilterThresholdSetting>(context);
  if (build_key_span && runtime_type.IsIntegral() &&
      filter_input_type == runtime_type &&
      *build_key_span < max_distinct_keys) {
    // Seeing more than max - min distinct integers fills the range, so an IN
    // filter adds nothing.
    max_distinct_keys = build_key_span->lower;
  }
  std::vector<Value> in_list;
  if (!CollectInFilterValues(context, ht.GetDataCollection(), build_idx,
                             filter_input_type, max_distinct_keys, retain_nulls,
                             in_list)) {
    return false;
  }

  // An IN filter is only useful when the values are not dense.
  if (in_list.empty() || FilterCombiner::IsDenseRange(in_list)) {
    return false;
  }

  auto in_expr = ExpressionFilter::CreateInExpression(std::move(filter_input),
                                                      std::move(in_list));
  in_expr =
    RetainRuntimeFilterNulls(std::move(in_expr), std::move(null_check_input));
  if (mode == InFilterMode::ADAPTIVE_ROW_FILTERING &&
      column.mode == JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION &&
      ExpressionFilterExecutor::TryCreate(
        *in_expr, Settings::Get<FilterReorderSetting>(context))) {
    auto filter = CreateSelectivityOptionalExpressionFilter(
      std::move(in_expr), column.storage_type,
      SelectivityOptionalFilterType::IN_FILTER);
    info.dynamic_filters->PushFilter(op, filter_col_idx, std::move(filter));
    return true;
  }
  auto filter = std::make_unique<ExpressionFilter>(
    CreateOptionalFilterExpression(std::move(in_expr), column.storage_type));
  info.dynamic_filters->PushFilter(op, filter_col_idx, std::move(filter));
  return true;
}

static void CreateDynamicMinMaxFilters(
  const PhysicalComparisonJoin& op, const JoinFilterPushdownFilter& info,
  const JoinFilterPushdownColumn& column, ProjectionIndex filter_col_idx,
  ExpressionType cmp, const Value& min_val, const Value& max_val,
  const LogicalType& condition_type, bool reconstruct_expression,
  bool selectivity_optional) {
  auto filter_column_type =
    reconstruct_expression ? column.storage_type : condition_type;
  const auto retain_nulls = cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
  switch (cmp) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO: {
      CreateDynamicMinMaxFilter(
        op, info, filter_col_idx,
        CreateJoinFilterComparisonExpression(
          column, ExpressionType::COMPARE_GREATERTHANOREQUALTO, min_val,
          condition_type, reconstruct_expression, retain_nulls),
        filter_column_type, selectivity_optional);
      break;
    }
    default:
      break;
  }
  switch (cmp) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO: {
      CreateDynamicMinMaxFilter(
        op, info, filter_col_idx,
        CreateJoinFilterComparisonExpression(
          column, ExpressionType::COMPARE_LESSTHANOREQUALTO, max_val,
          condition_type, reconstruct_expression, retain_nulls),
        filter_column_type, selectivity_optional);
      break;
    }
    default:
      break;
  }
}

static idx_t BloomFilterBitBudget(idx_t ht_count) {
  return BloomFilter::GetNumberOfSectors(ht_count) * 64;
}

struct JoinFilterPushdownCandidate {
  const JoinFilterPushdownFilter& info;
  const JoinFilterPushdownColumn& column;
  Value build_min;
  Value build_max;
  Value min_val;
  Value max_val;
  bool reconstruct_expression;
  bool can_emit_runtime_filter;
  bool keeps_range;
};

struct JoinFilterPushdownInfo::FilterFinalizer {
  const JoinFilterPushdownInfo& pushdown;
  ClientContext& context;
  const PhysicalComparisonJoin& op;
  DataChunk& final_min_max;
  optional_ptr<JoinHashTable> ht;
  JoinFilterGlobalState& gstate;
  bool allow_bloom_filters;
  bool allow_prefix_range_filters;

 public:
  std::vector<JoinFilterPushdownCandidate> PrepareCandidates() const;
  //! A zero bit budget disables runtime filters when the per-key share is too
  //! small.
  idx_t SetRuntimeFilterBudget(
    std::span<const JoinFilterPushdownCandidate> candidates);
  void FinalizeCandidate(const JoinFilterPushdownCandidate& candidate,
                         idx_t prefix_range_bit_budget);
};

std::vector<JoinFilterPushdownCandidate>
JoinFilterPushdownInfo::FilterFinalizer::PrepareCandidates() const {
  std::vector<JoinFilterPushdownCandidate> candidates;
  // Prepare each destination once before dividing the budget among distinct
  // keys.
  for (auto& info : pushdown.probe_info) {
    for (auto& pushdown_column : info.columns) {
      auto filter_idx = pushdown_column.join_filter_idx;
      D_ASSERT(filter_idx != DConstants::INVALID_INDEX);
      D_ASSERT(filter_idx < pushdown.join_condition.size());
      const auto key_idx = pushdown.join_condition[filter_idx];
      const auto cmp = op.conditions[key_idx].GetComparisonType();
      auto build_min = final_min_max.data[filter_idx * 2].GetValue(0);
      auto build_max = final_min_max.data[filter_idx * 2 + 1].GetValue(0);
      if (build_min.IsNull() || build_max.IsNull()) {
        // min/max is NULL
        // this can happen in case all values in the RHS column are NULL, but
        // they are still pushed into the hash table e.g. because they are part
        // of a RIGHT join
        continue;
      }

      const bool retain_nulls =
        cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
      const bool reconstruct_filter_expression =
        retain_nulls ||
        RuntimeFilterCastUtil::RequiresRuntimeFilterExpressionReconstruction(
          pushdown_column);

      Value min_val;
      Value max_val;
      if (pushdown_column.storage_type.IsValid() &&
          !reconstruct_filter_expression) {
        // Cast to storage type, skip if fails
        auto cast_min =
          build_min.DefaultTryCastAs(pushdown_column.storage_type);
        auto cast_max =
          build_max.DefaultTryCastAs(pushdown_column.storage_type);
        if (!cast_min || !cast_max || cast_min->IsNull() ||
            cast_max->IsNull()) {
          continue;
        }
        min_val = std::move(*cast_min);
        max_val = std::move(*cast_max);
      } else {
        min_val = build_min;
        max_val = build_max;
      }

      auto condition_type = min_val.type();
      auto runtime_filter_input_type =
        RuntimeFilterCastUtil::GetRuntimeFilterInputType(pushdown_column,
                                                         condition_type);
      const bool can_emit_runtime_filter =
        ht && (allow_bloom_filters || allow_prefix_range_filters) &&
        pushdown_column.mode ==
          JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION &&
        runtime_filter_input_type ==
          ht->conditions[key_idx].GetLHS().GetReturnType() &&
        !Value::NotDistinctFrom(min_val, max_val) &&
        pushdown.CanUseBloomFilter(
          info, context, op, cmp, ht,
          pushdown.build_side_has_filter || pushdown.probe_side_has_groups);
      const bool keeps_range =
        can_emit_runtime_filter &&
        !pushdown.CanUseBloomFilter(info, context, op, cmp, ht,
                                    pushdown.build_side_has_filter);
      candidates.emplace_back(info, pushdown_column, std::move(build_min),
                              std::move(build_max), std::move(min_val),
                              std::move(max_val), reconstruct_filter_expression,
                              can_emit_runtime_filter, keeps_range);
    }
  }
  return candidates;
}

idx_t JoinFilterPushdownInfo::FilterFinalizer::SetRuntimeFilterBudget(
  std::span<const JoinFilterPushdownCandidate> candidates) {
  if (!ht || ht->HasSingleEqualityKey()) {
    return std::numeric_limits<idx_t>::max();
  }

  std::vector<bool> runtime_filter_keys(op.conditions.size(), false);
  idx_t runtime_filter_count = 0;
  for (auto& candidate : candidates) {
    const auto key_idx =
      pushdown.join_condition[candidate.column.join_filter_idx];
    if (candidate.can_emit_runtime_filter && !runtime_filter_keys[key_idx]) {
      runtime_filter_keys[key_idx] = true;
      runtime_filter_count++;
    }
  }
  const auto budget_share = std::max<idx_t>(runtime_filter_count, 1);
  const auto memory_budget = GetMemoryBudget(context);
  ht->SetBloomFilterBudget(memory_budget / budget_share);
  // Leave room for at least one complete build lane as well as the published
  // bitmaps.
  const auto prefix_range_budget =
    std::min(memory_budget, MAX_PREFIX_RANGE_BUILD_MEMORY);
  const auto column_budget = prefix_range_budget / budget_share;
  return column_budget >= 128 ? ((column_budget - 64) / 8) * 64 : 0;
}

void JoinFilterPushdownInfo::FilterFinalizer::FinalizeCandidate(
  const JoinFilterPushdownCandidate& candidate, idx_t prefix_range_bit_budget) {
  auto& info = candidate.info;
  auto& pushdown_column = candidate.column;
  const auto filter_idx = pushdown_column.join_filter_idx;
  const auto key_idx = pushdown.join_condition[filter_idx];
  const auto cmp = op.conditions[key_idx].GetComparisonType();
  auto& filter_col_idx = pushdown_column.probe_column_index.column_index;
  auto& min_val = candidate.min_val;
  auto& max_val = candidate.max_val;
  const auto& condition_type = min_val.type();
  const bool retain_nulls = cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
  const auto reconstruct_filter_expression = candidate.reconstruct_expression;
  const auto can_emit_runtime_filters =
    prefix_range_bit_budget > 0 && candidate.can_emit_runtime_filter;
  if (Value::NotDistinctFrom(min_val, max_val)) {
    // A single build value produces one comparison, including for non-equality
    // joins.
    auto filter_expr = CreateJoinFilterComparisonExpression(
      pushdown_column, cmp, min_val, condition_type,
      reconstruct_filter_expression, retain_nulls);
    if (filter_expr) {
      info.dynamic_filters->PushFilter(
        op, filter_col_idx,
        std::make_unique<ExpressionFilter>(std::move(filter_expr)));
    }
    return;
  }
  if (cmp != ExpressionType::COMPARE_EQUAL && !retain_nulls) {
    // Non-equality comparisons need a half-open range.
    CreateDynamicMinMaxFilters(op, info, pushdown_column, filter_col_idx, cmp,
                               min_val, max_val, condition_type,
                               reconstruct_filter_expression, true);
    return;
  }

  uhugeint_t span;
  const auto can_compute_span = PrefixRangeFilter::TryComputeSpan(
    candidate.build_min, candidate.build_max, span);
  const auto can_emit_prf =
    allow_prefix_range_filters && can_emit_runtime_filters &&
    PrefixRangeFilter::SupportedType(
      ht->conditions[key_idx].GetLHS().GetReturnType()) &&
    can_compute_span;

  const auto prf_bits = [&]() -> optional_idx {
    if (!can_emit_prf) {
      return {};
    }
    const auto exact_bits = std::min<idx_t>(
      JoinFilterPushdownConfig::SMALL_EXACT_PRF_BITS, prefix_range_bit_budget);
    if (ht->GetPrefixRangeFilter(key_idx) || span < exact_bits) {
      return exact_bits;
    }
    auto build_count = ht->Count();
    if (build_count == 0) {
      build_count = ht->GetSinkCollection().Count();
    }
    const auto bloom_filter_bits =
      std::min(BloomFilterBitBudget(build_count), prefix_range_bit_budget);
    return span <= bloom_filter_bits ? optional_idx(bloom_filter_bits)
                                     : optional_idx();
  }();
  const auto registered_prf = prf_bits.IsValid();
  if (registered_prf) {
    if (!ht->GetPrefixRangeFilter(key_idx)) {
      ht->InitializePrefixRangeFilter(key_idx, candidate.build_min,
                                      candidate.build_max, prf_bits.GetIndex());
    }
    pushdown.DeferRuntimeFilter(DeferredRuntimeFilterType::PREFIX_RANGE, op,
                                info, pushdown_column, filter_col_idx, key_idx,
                                gstate);
  }
  const auto has_bloom_filter =
    can_emit_runtime_filters && ht->HasPublishableBloomFilter(key_idx);
  const auto can_use_bloom = !registered_prf && allow_bloom_filters &&
                             can_emit_runtime_filters &&
                             (has_bloom_filter || allow_prefix_range_filters);
  bool pushed_in_filter = false;
  if (pushdown.CanUseInFilter(context, ht, cmp)) {
    // String prefixes can leave false positives that a small IN filter removes.
    const auto prefer_prf =
      registered_prf &&
      ht->conditions[key_idx].GetLHS().GetReturnType().InternalType() !=
        PhysicalType::VARCHAR;
    const auto mode = prefer_prf || can_use_bloom
                        ? InFilterMode::PRUNING_ONLY
                        : InFilterMode::ADAPTIVE_ROW_FILTERING;
    pushed_in_filter = pushdown.PushInFilter(
      context, info, pushdown_column, *ht, op, filter_idx, filter_col_idx, mode,
      can_compute_span ? &span : nullptr);
  }
  // Keep multi-key min/max filters for their complementary statistics pruning.
  if (registered_prf && ht->HasSingleEqualityKey() && !candidate.keeps_range) {
    return;
  }

  if (!pushed_in_filter) {
    CreateDynamicMinMaxFilters(op, info, pushdown_column, filter_col_idx, cmp,
                               min_val, max_val, condition_type,
                               reconstruct_filter_expression, true);
  }
  if (can_use_bloom) {
    if (!has_bloom_filter) {
      // Build during finalize only when it materializes the whole build side;
      // an external join has a complete filter from Sink.
      ht->SetBuildBloomFilter(key_idx);
    }
    pushdown.DeferRuntimeFilter(DeferredRuntimeFilterType::BLOOM_FILTER, op,
                                info, pushdown_column, filter_col_idx, key_idx,
                                gstate);
  }
}

void JoinFilterPushdownInfo::RejectProbeRows(const PhysicalOperator& op) const {
  for (auto& info : probe_info) {
    const auto column =
      absl::c_find_if(info.columns, [](const JoinFilterPushdownColumn& entry) {
        return entry.storage_type.IsValid() && !entry.storage_type.IsNested();
      });
    if (column == info.columns.end()) {
      continue;
    }
    std::vector<Value> no_match;
    no_match.emplace_back(column->storage_type);
    info.dynamic_filters->PushFilter(
      op, column->probe_column_index.column_index,
      std::make_unique<ExpressionFilter>(ExpressionFilter::CreateInExpression(
        std::make_unique<BoundReferenceExpression>(column->storage_type,
                                                   idx_t(0)),
        std::move(no_match))));
  }
}

void JoinFilterPushdownInfo::FinalizeFilters(
  ClientContext& context, const PhysicalComparisonJoin& op,
  DataChunk& final_min_max, optional_ptr<JoinHashTable> ht,
  bool allow_bloom_filters, bool allow_prefix_range_filters,
  JoinFilterGlobalState& gstate) const {
  if (probe_info.empty()) {
    return;
  }
  for (idx_t i = 0; i < join_condition.size(); i++) {
    if (!ComparisonAcceptsNulls(
          op.conditions[join_condition[i]].GetComparisonType()) &&
        final_min_max.data[i * 2].GetValue(0).IsNull()) {
      RejectProbeRows(op);
      return;
    }
  }

  FilterFinalizer finalizer{*this,
                            context,
                            op,
                            final_min_max,
                            ht,
                            gstate,
                            allow_bloom_filters,
                            allow_prefix_range_filters};
  auto candidates = finalizer.PrepareCandidates();
  const auto prefix_range_bit_budget =
    finalizer.SetRuntimeFilterBudget(candidates);
  for (auto& candidate : candidates) {
    finalizer.FinalizeCandidate(candidate, prefix_range_bit_budget);
  }
}

void JoinFilterPushdownInfo::Finalize(ClientContext& context,
                                      JoinFilterGlobalState& gstate,
                                      const PhysicalComparisonJoin& op) const {
  const auto final_min_max = FinalizeMinMax(gstate);
  FinalizeFilters(context, op, *final_min_max, nullptr, true, true, gstate);
}

void JoinFilterPushdownInfo::FinalizeRuntimeFilters(
  ClientContext& context, JoinHashTable& ht,
  optional_ptr<JoinFilterGlobalState> filter_state) {
  ht.SealBloomFilters();
  if (filter_state) {
    PublishDeferredRuntimeFilters(context, ht, *filter_state);
  }
  ht.finalized = true;
}

}  // namespace duckdb
