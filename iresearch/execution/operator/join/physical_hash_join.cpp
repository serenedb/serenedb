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

#include "iresearch/execution/operator/join/physical_hash_join.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <mutex>
#include <optional>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/projection_index.hpp"
#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/join_hashtable.hpp"
#include "iresearch/execution/operator/join/physical_delim_join.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/function/aggregate/distributive_function_utils.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/parallel/base_pipeline_event.hpp"
#include "iresearch/parallel/executor_task.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/parallel_destroy_task.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/number_of_cores.hpp"

namespace duckdb {

PhysicalHashJoin::PhysicalHashJoin(
  PhysicalPlan& physical_plan, LogicalOperator& op, PhysicalOperator& left,
  PhysicalOperator& right, std::vector<JoinCondition> conds, JoinType join_type,
  const std::vector<ProjectionIndex>& left_projection_map,
  const std::vector<ProjectionIndex>& right_projection_map,
  std::vector<LogicalType> delim_types, idx_t estimated_cardinality,
  std::unique_ptr<JoinFilterPushdownInfo> pushdown_info_p)
  : PhysicalComparisonJoin(physical_plan, op, PhysicalOperatorType::HASH_JOIN,
                           std::move(conds), join_type, estimated_cardinality),
    delim_types(std::move(delim_types)) {
  D_ASSERT(join_type != JoinType::MARK || !predicate);
  filter_pushdown = std::move(pushdown_info_p);

  children.push_back(left);
  children.push_back(right);

  auto& lhs_input_types = children[0].get().GetTypes();
  auto& rhs_input_types = children[1].get().GetTypes();

  for (auto& condition : conditions) {
    D_ASSERT(condition.IsComparison());
    condition_types.push_back(condition.GetLHS().GetReturnType());
  }

  std::vector<idx_t> probe_cols;
  std::vector<idx_t> build_cols;

  if (predicate) {
    ExtractResidualPredicateColumns(predicate, lhs_input_types.size(),
                                    probe_cols, build_cols);
    residual_info = std::make_unique<ResidualPredicateInfo>();
  }

  // build lhs_output_columns
  lhs_output_columns.col_idxs = FillProjectionMap(left, left_projection_map);
  for (auto& lhs_col : lhs_output_columns.col_idxs) {
    lhs_output_columns.col_types.push_back(lhs_input_types[lhs_col]);
  }

  // initialize residual predicate structures if present
  if (residual_info) {
    InitializeResidualPredicate(lhs_input_types, probe_cols);
  } else {
    // lhs_probe_columns = lhs_output_columns
    lhs_probe_columns = lhs_output_columns;
    lhs_output_in_probe.reserve(lhs_output_columns.col_idxs.size());
    for (idx_t i = 0; i < lhs_output_columns.col_idxs.size(); i++) {
      lhs_output_in_probe.push_back(i);
    }
  }

  // store probe types
  if (residual_info) {
    residual_info->probe_types = lhs_probe_columns.col_types;
  }

  // handle build side (RHS)
  InitializeBuildSide(lhs_input_types, rhs_input_types, right_projection_map,
                      build_cols);
}

PhysicalHashJoin::PhysicalHashJoin(PhysicalPlan& physical_plan,
                                   LogicalOperator& op, PhysicalOperator& left,
                                   PhysicalOperator& right,
                                   std::vector<JoinCondition> cond,
                                   JoinType join_type,
                                   idx_t estimated_cardinality)
  : PhysicalHashJoin(physical_plan, op, left, right, std::move(cond), join_type,
                     {}, {}, {}, estimated_cardinality, nullptr) {}

void PhysicalHashJoin::ExtractResidualPredicateColumns(
  std::unique_ptr<Expression>& predicate, idx_t probe_column_count,
  std::vector<idx_t>& probe_column_ids, std::vector<idx_t>& build_column_ids) {
  irs::containers::NodeHashSet<idx_t> probe_cols;
  irs::containers::NodeHashSet<idx_t> build_cols;

  ExpressionIterator::EnumerateExpression(
    predicate, [&](std::unique_ptr<Expression>& expr) {
      if (expr->GetExpressionClass() == ExpressionClass::BOUND_REF) {
        auto& ref = downCast<BoundReferenceExpression>(*expr);
        idx_t col_idx = ref.Index();

        if (col_idx < probe_column_count) {
          // Probe (LHS) column
          probe_cols.insert(col_idx);
        } else {
          // Build (RHS) column
          build_cols.insert(col_idx);
        }
      }
    });

  probe_column_ids.assign(probe_cols.begin(), probe_cols.end());
  build_column_ids.assign(build_cols.begin(), build_cols.end());
}

void PhysicalHashJoin::InitializeResidualPredicate(
  const std::vector<LogicalType>& lhs_input_types,
  const std::vector<idx_t>& probe_cols) {
  D_ASSERT(residual_info);
  // build lhs_probe_columns (output + predicate columns)
  irs::containers::NodeHashSet<idx_t> required_probe_cols;
  for (auto col : lhs_output_columns.col_idxs) {
    required_probe_cols.insert(col);
  }
  for (auto col : probe_cols) {
    required_probe_cols.insert(col);
  }

  lhs_probe_columns.col_idxs.assign(required_probe_cols.begin(),
                                    required_probe_cols.end());
  absl::c_sort(lhs_probe_columns.col_idxs);

  for (auto col_idx : lhs_probe_columns.col_idxs) {
    lhs_probe_columns.col_types.push_back(lhs_input_types[col_idx]);
  }

  // build mapping for predicate probe columns
  for (auto predicate_col_idx : probe_cols) {
    for (idx_t i = 0; i < lhs_probe_columns.col_idxs.size(); i++) {
      if (lhs_probe_columns.col_idxs[i] == predicate_col_idx) {
        residual_info->probe_input_to_probe_map[predicate_col_idx] = i;
        break;
      }
    }
  }

  // build lhs_output_in_probe mapping
  lhs_output_in_probe.reserve(lhs_output_columns.col_idxs.size());
  for (auto output_col_idx : lhs_output_columns.col_idxs) {
    for (idx_t i = 0; i < lhs_probe_columns.col_idxs.size(); i++) {
      if (lhs_probe_columns.col_idxs[i] == output_col_idx) {
        lhs_output_in_probe.push_back(i);
        break;
      }
    }
  }
}

void PhysicalHashJoin::InitializeBuildSide(
  const std::vector<LogicalType>& lhs_input_types,
  const std::vector<LogicalType>& rhs_input_types,
  const std::vector<ProjectionIndex>& right_projection_map,
  const std::vector<idx_t>& build_cols) {
  irs::containers::NodeHashMap<idx_t, idx_t> build_columns_in_conditions;
  irs::containers::NodeHashMap<idx_t, idx_t> build_input_to_layout;

  // Only consider comparison conditions for the hash join conditions
  idx_t cond_idx = 0;
  for (auto& condition : conditions) {
    if (condition.GetRHS().GetExpressionClass() == ExpressionClass::BOUND_REF) {
      auto build_input_idx =
        downCast<BoundReferenceExpression>(condition.GetRHS()).Index();
      build_columns_in_conditions.emplace(build_input_idx, cond_idx);
    }
    cond_idx++;
  }

  // handle SEMI/ANTI/MARK joins
  if (join_type == JoinType::ANTI || join_type == JoinType::SEMI ||
      join_type == JoinType::MARK) {
    MapResidualBuildColumns(lhs_input_types, rhs_input_types, build_cols,
                            build_columns_in_conditions, build_input_to_layout);

    if (residual_info) {
      residual_info->build_input_to_layout_map =
        std::move(build_input_to_layout);
    }
    return;
  }

  // for other join types
  auto right_projection_map_copy =
    FillProjectionMap(children[1].get(), right_projection_map);

  // map ALL predicate columns (both in conditions and not)
  MapResidualBuildColumns(lhs_input_types, rhs_input_types, build_cols,
                          build_columns_in_conditions, build_input_to_layout);

  // build rhs_output_columns
  for (auto& rhs_col : right_projection_map_copy) {
    auto& rhs_col_type = rhs_input_types[rhs_col];
    idx_t rhs_col_with_offset = lhs_input_types.size() + rhs_col;

    auto it = build_columns_in_conditions.find(rhs_col);
    if (it != build_columns_in_conditions.end()) {
      // it's in join conditions
      rhs_output_columns.col_idxs.push_back(it->second);
    } else {
      // check if already in payload (from predicate)
      auto layout_it = build_input_to_layout.find(rhs_col_with_offset);
      if (layout_it != build_input_to_layout.end()) {
        rhs_output_columns.col_idxs.push_back(layout_it->second);
      } else {
        // new column - add to payload
        idx_t layout_pos =
          condition_types.size() + payload_columns.col_idxs.size();
        payload_columns.col_idxs.push_back(rhs_col);
        payload_columns.col_types.push_back(rhs_col_type);
        rhs_output_columns.col_idxs.push_back(layout_pos);
      }
    }
    rhs_output_columns.col_types.push_back(rhs_col_type);
  }

  if (residual_info) {
    residual_info->build_input_to_layout_map = std::move(build_input_to_layout);
  }
}

void PhysicalHashJoin::MapResidualBuildColumns(
  const std::vector<LogicalType>& lhs_input_types,
  const std::vector<LogicalType>& rhs_input_types,
  const std::vector<idx_t>& build_cols,
  const irs::containers::NodeHashMap<idx_t, idx_t>& build_columns_in_conditions,
  irs::containers::NodeHashMap<idx_t, idx_t>& build_input_to_layout) {
  if (!residual_info) {
    return;
  }

  for (auto rhs_idx_with_offset : build_cols) {
    idx_t rhs_idx = rhs_idx_with_offset - lhs_input_types.size();
    auto it = build_columns_in_conditions.find(rhs_idx);

    if (it != build_columns_in_conditions.end()) {
      // column IS in conditions
      build_input_to_layout[rhs_idx_with_offset] = it->second;
    } else {
      // column NOT in conditions - add to payload
      idx_t layout_pos =
        condition_types.size() + payload_columns.col_idxs.size();
      build_input_to_layout[rhs_idx_with_offset] = layout_pos;
      payload_columns.col_idxs.push_back(rhs_idx);
      payload_columns.col_types.push_back(rhs_input_types[rhs_idx]);
    }
  }
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
//! Check for producers that can change a build column's dictionary between
//! chunks.
static bool BuildSideHasMultipleSources(const PhysicalOperator& op) {
  switch (op.type) {
    case PhysicalOperatorType::UNION:
    case PhysicalOperatorType::RECURSIVE_CTE:
    case PhysicalOperatorType::RECURSIVE_KEY_CTE:
      return true;
    case PhysicalOperatorType::CTE_SCAN:
    case PhysicalOperatorType::RECURSIVE_CTE_SCAN:
    case PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN:
      // CTE producers are not children of their scans and may forward different
      // dictionaries.
      return true;
    case PhysicalOperatorType::HASH_JOIN:
      return downCast<PhysicalHashJoin>(op).HasMultipleSources();
    case PhysicalOperatorType::LEFT_DELIM_JOIN:
    case PhysicalOperatorType::RIGHT_DELIM_JOIN:
      // The output flows out of the wrapped join, which is not among the
      // children.
      return BuildSideHasMultipleSources(downCast<PhysicalDelimJoin>(op).join);
    default:
      break;
  }
  if (op.IsSink() && op.children.size() == 1) {
    // Single-input sinks materialize their input and become the source of a new
    // pipeline.
    return false;
  }
  for (const auto& child : op.children) {
    if (BuildSideHasMultipleSources(child.get())) {
      return true;
    }
  }
  return false;
}

bool PhysicalHashJoin::HasMultipleSources() const {
  auto state = multiple_sources.load(std::memory_order_relaxed);
  if (state == 0) {
    const bool result = BuildSideHasMultipleSources(children[0].get()) ||
                        BuildSideHasMultipleSources(children[1].get());
    state = result ? 2 : 1;
    multiple_sources.store(state, std::memory_order_relaxed);
  }
  return state == 2;
}

//! Whether a column of the build side may arrive as a dictionary for some
//! chunks only, e.g. when a projection computes it (CASE) or when it is a probe
//! column of a hash join below. Its row-store slot can then not be narrowed
static bool BuildColumnIsComputed(const PhysicalOperator& op,
                                  idx_t column_idx) {
  switch (op.type) {
    case PhysicalOperatorType::PROJECTION: {
      auto& select_list = downCast<PhysicalProjection>(op).select_list;
      if (column_idx >= select_list.size()) {
        return true;
      }
      auto& expr = *select_list[column_idx];
      if (expr.GetExpressionClass() != ExpressionClass::BOUND_REF) {
        return true;
      }
      return BuildColumnIsComputed(
        op.children[0].get(), downCast<BoundReferenceExpression>(expr).Index());
    }
    case PhysicalOperatorType::FILTER:
      return BuildColumnIsComputed(op.children[0].get(), column_idx);
    case PhysicalOperatorType::HASH_JOIN:
      // a probe column is forwarded as it arrives, but read back from the row
      // store when the probe side spills
      return column_idx <
             downCast<PhysicalHashJoin>(op).lhs_output_columns.col_idxs.size();
    case PhysicalOperatorType::UNNEST:
    case PhysicalOperatorType::CROSS_PRODUCT:
    case PhysicalOperatorType::INOUT_FUNCTION:
      // input columns are forwarded either sliced (keeping the dictionary) or
      // as a constant of a single row
      return true;
    default:
      return false;
  }
}

//! Synchronisation state for the first-chunk publication of the
//! TupleDataLayout: the canonical layout shared by all per-thread JHTs, plus
//! the per-column decision on whether to narrow the row-store slot.
struct LayoutGate {
  //! Recreated by Reset(): the flag must be re-armed for the next recursive CTE
  //! iteration
  std::optional<std::once_flag> publish_once{std::in_place};
  std::shared_ptr<TupleDataLayout> layout_ptr;
  //! Per narrowed build column: slot width, owned dictionary (+ NULL slot) and
  //! upstream dictionary id; shared by all threads, nullptr when no column is
  //! narrowed
  std::shared_ptr<const DictSurvivingInfo> dict_info;

  void Reset() {
    publish_once.emplace();
    layout_ptr.reset();
    dict_info.reset();
  }
};

//! Build the row layout [conditions, build payload, (found flag), hash],
//! narrowing a payload column to its dict-index slot when dict_info narrows it.
//! Shared by publisher and empty-input fallback to avoid drift.
static std::shared_ptr<TupleDataLayout> BuildJoinLayout(
  const std::vector<LogicalType>& cond_types,
  const std::vector<LogicalType>& build_types, JoinType join_type,
  optional_ptr<const DictSurvivingInfo> dict_info) {
  std::vector<LogicalType> layout_types(cond_types);
  layout_types.reserve(cond_types.size() + build_types.size() + 2);
  for (idx_t col = 0; col < build_types.size(); col++) {
    auto dict_column = dict_info ? dict_info->Get(col) : nullptr;
    if (dict_column) {
      layout_types.emplace_back(
        DictSurvivingInfo::IndexType(dict_column->index_width));
    } else {
      layout_types.emplace_back(build_types[col]);
    }
  }
  if (PropagatesBuildSide(join_type)) {
    layout_types.emplace_back(LogicalType::BOOLEAN);
  }
  layout_types.emplace_back(LogicalType::HASH);

  auto layout = std::make_shared<TupleDataLayout>();
  layout->Initialize(layout_types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
  return layout;
}

static idx_t GetPartitioningSpaceRequirement(ClientContext& context,
                                             const TupleDataLayout& layout,
                                             const idx_t radix_bits,
                                             const idx_t num_threads) {
  auto& buffer_manager = BufferManager::GetBufferManager(context);
  D_ASSERT(layout.GetRowWidth() > 0);
  const auto tuples_per_block =
    std::max<idx_t>(buffer_manager.GetBlockSize() / layout.GetRowWidth(), 1);
  auto blocks_per_chunk =
    (STANDARD_VECTOR_SIZE + tuples_per_block) / tuples_per_block + 1;
  if (!layout.AllConstant()) {
    blocks_per_chunk += 2;
  }
  const auto size_per_partition =
    blocks_per_chunk * buffer_manager.GetBlockAllocSize();
  return num_threads * RadixPartitioning::NumberOfPartitions(radix_bits) *
         size_per_partition;
}

class HashJoinGlobalSinkState : public GlobalSinkState {
 public:
  static constexpr idx_t INITIAL_RADIX_BITS = 4;

  HashJoinGlobalSinkState(const PhysicalHashJoin& op_p,
                          ClientContext& context_p)
    : finalized(false),
      context(context_p),
      op(op_p),
      num_threads(TaskScheduler::QueryThreads(context)),
      temporary_memory_state(
        TemporaryMemoryManager::Get(context).Register(context)),
      string_reference_limits(context, *temporary_memory_state),
      active_local_states(0),
      total_size(0),
      max_partition_size(0),
      max_partition_count(0),
      probe_side_requirement(0),
      scanned_data(false) {
    hash_table = op.InitializeHashTable(context, INITIAL_RADIX_BITS);
    // Reserve the initial partition buffers before upstream hash tables are
    // finalized.
    const auto build_layout =
      BuildJoinLayout(hash_table->condition_types, hash_table->build_types,
                      hash_table->join_type, nullptr);
    auto minimum_reservation = std::min(
      temporary_memory_state->GetMinimumReservation(),
      GetPartitioningSpaceRequirement(context, *build_layout,
                                      hash_table->GetRadixBits(), num_threads));
    temporary_memory_state->SetMinimumReservation(minimum_reservation);
    temporary_memory_state->SetRemainingSize(minimum_reservation);
    temporary_memory_state->UpdateReservation(context);

    // Multiple build producers can change dictionaries after the layout has
    // been published.
    build_side_multi_source = BuildSideHasMultipleSources(op.children[1].get());
    // Set probe types
    probe_types = op.children[0].get().GetTypes();
    probe_types.emplace_back(LogicalType::HASH);
    probe_layout.Initialize(probe_types,
                            TupleDataValidityType::CAN_HAVE_NULL_VALUES);

    InitializePerExecutionState(context);
  }

  //! Establishes the per-execution decisions, both at construction and at a
  //! recursive iteration reset: filter-pushdown participation and the sink
  //! bloom filter.
  void InitializePerExecutionState(
    ClientContext& context,
    std::shared_ptr<BloomFilter> recycled_filter = nullptr) {
    external = SDB_FAILURE_ARMED("force_external");
    global_filter_state.reset();
    if (op.filter_pushdown) {
      global_filter_state = op.filter_pushdown->GetGlobalState(context, op);
    }
    JoinFilterPushdownInfo::InitializeBloomFilters(context, op, *hash_table,
                                                   std::move(recycled_filter));
  }

  ~HashJoinGlobalSinkState() override {
    DUCKDB_LOG(context, PhysicalOperatorLogType, op, "PhysicalHashJoin",
               "GetData",
               {{"total_probe_matches",
                 absl::StrCat(hash_table->probe_matches.GetTotal())}});
  }

  void ScheduleFinalize(Pipeline& pipeline, Event& event);
  void InitializeProbeSpill();
  //! First-chunk election: build the canonical layout (with per-column slot
  //! narrowing) and publish it. Idempotent and safe to call concurrently; only
  //! the first thread runs the slow path.
  void PublishLayoutIfFirst(class HashJoinLocalSinkState& lstate,
                            DataChunk& payload_chunk);

  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& context) override {
    // Keep the previous iteration's bloom filter so its allocation can be
    // reused.
    auto recycled_bloom_filter = hash_table->HasSingleEqualityKey()
                                   ? hash_table->GetBloomFilter(0)
                                   : nullptr;
    // Use single-partition mode on subsequent iterations to avoid 16-partition
    // overhead for small joins.
    hash_table->ResetForNewIterationSinglePartition();
    finalized = false;
    active_local_states = 0;
    total_size = 0;
    max_partition_size = 0;
    max_partition_count = 0;
    probe_side_requirement = 0;
    local_hash_tables.clear();
    owned_local_hash_tables.clear();
    probe_spill.reset();
    scanned_data = false;
    preserve_build_for_reuse = false;
    temporary_memory_state->SetZero();
    keep_local_hash_tables = true;
    InitializePerExecutionState(context, std::move(recycled_bloom_filter));
    // The next iteration's first chunk publishes the layout afresh: the rerun
    // build may deliver a different dictionary (or none), so neither a narrowed
    // slot nor the dictionary it indexes into can be carried over.
    // ResetForNewIterationSinglePartition returned the global JHT to the
    // unpublished state accordingly.
    layout_gate.Reset();
    GlobalSinkState::Reset(context);
  }

 public:
  //! Whether or not the hash table has been finalized
  bool finalized;
  //! Whether we are doing an external + some sizes
  bool external;
  bool keep_local_hash_tables = false;
  //! True iff the build subtree funnels multiple producer pipelines into this
  //! sink (UNION ALL / recursive CTE); disables dict-surviving because the
  //! first-chunk layout election is unsound there.
  bool build_side_multi_source = false;
  ClientContext& context;
  const PhysicalHashJoin& op;

  const idx_t num_threads;
  //! Temporary memory state for managing this operator's memory usage
  std::unique_ptr<TemporaryMemoryState> temporary_memory_state;
  StringReferenceLimits string_reference_limits;

  //! Global HT used by the join
  std::unique_ptr<JoinHashTable> hash_table;
  //! The number of active local states
  std::atomic<idx_t> active_local_states;

  void UpdateInMemoryBuildSize(idx_t size) {
    total_size = size;
    temporary_memory_state->SetMinimumReservation(size);
    temporary_memory_state->SetRemainingSizeAndUpdateReservation(context, size);
    DUCKDB_LOG(context, PhysicalOperatorLogType, op, "PhysicalHashJoin",
               "BuildReservation",
               {{"build_size", absl::StrCat(size)},
                {"reservation",
                 absl::StrCat(temporary_memory_state->GetReservation())}});
  }

  //! The memory available to the hash table: the reservation minus what
  //! partitioning the probe side requires
  idx_t GetMaxExternalHTSize() const {
    const auto reservation = temporary_memory_state->GetReservation();
    const auto retained_size =
      probe_side_requirement + hash_table->GetRetainedDictionarySize();
    return reservation > retained_size ? reservation - retained_size : 0;
  }

  idx_t GetMaxInMemoryHTSize() const {
    // The external minimum reservation can exceed the memory limit.
    return std::min(temporary_memory_state->GetReservation(),
                    BufferManager::GetBufferManager(context).GetMaxMemory());
  }

  idx_t total_size;
  idx_t max_partition_size;
  idx_t max_partition_count;
  idx_t probe_side_requirement;

  //! Hash tables built by each thread (owned by the corresponding local sink
  //! states)
  std::vector<std::reference_wrapper<JoinHashTable>> local_hash_tables;
  //! Local hash tables whose ownership has been transferred during the normal
  //! one-shot finalize path
  std::vector<std::unique_ptr<JoinHashTable>> owned_local_hash_tables;

  //! Excess probe data gathered during Sink
  std::vector<LogicalType> probe_types;
  TupleDataLayout probe_layout;
  std::unique_ptr<JoinHashTable::ProbeSpill> probe_spill;

  //! Whether or not we have started scanning data using GetData
  std::atomic<bool> scanned_data;
  //! Preserve the finalized build-side state across recursive CTE iterations
  bool preserve_build_for_reuse = false;

  std::unique_ptr<JoinFilterGlobalState> global_filter_state;

  //! Coordinates first-chunk publication of the TupleDataLayout across parallel
  //! sinks.
  LayoutGate layout_gate;
};

class HashJoinLocalSinkState : public LocalSinkState {
 public:
  HashJoinLocalSinkState(const PhysicalHashJoin& op, ClientContext& context,
                         HashJoinGlobalSinkState& gstate)
    : op(op), join_key_executor(context) {
    auto& allocator = BufferAllocator::Get(context);

    for (auto& cond : op.conditions) {
      join_key_executor.AddExpression(cond.GetRHS());
    }
    join_keys.Initialize(allocator, op.condition_types);

    if (!op.payload_columns.col_types.empty()) {
      payload_chunk.InitializeEmpty(op.payload_columns.col_types);
    }

    hash_table =
      op.InitializeHashTable(context, gstate.hash_table->GetRadixBits());
    // All threads share these filters; insertion uses atomic updates.
    hash_table->SetBloomFilters(gstate.hash_table->GetBloomFilters());
    // sink_collection exists only after the layout is published on the first
    // build chunk, so InitializeAppendState runs lazily inside Sink.
    keep_hash_table = gstate.keep_local_hash_tables;

    gstate.active_local_states++;

    if (gstate.global_filter_state) {
      local_filter_state =
        op.filter_pushdown->GetLocalState(*gstate.global_filter_state);
    }
  }

 public:
  const PhysicalHashJoin& op;
  PartitionedTupleDataAppendState append_state;
  //! True once InitializeAppendState has been called against the published
  //! sink_collection
  bool append_state_initialised = false;
  bool keep_hash_table = false;

  ExpressionExecutor join_key_executor;
  DataChunk join_keys;

  DataChunk payload_chunk;

  //! Thread-local HT
  std::unique_ptr<JoinHashTable> hash_table;

  std::unique_ptr<JoinFilterLocalState> local_filter_state;

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate_p) override {
    auto& gstate = downCast<HashJoinGlobalSinkState>(gstate_p);
    join_keys.Reset();
    payload_chunk.Reset();
    if (hash_table) {
      // Drop the row data and the layout: the next iteration's first chunk
      // republishes it, and Sink then reruns the lazy per-thread setup
      // (FinishInitWithLayout + InitializeAppendState) against it.
      hash_table->ResetForNewIterationSinglePartition();
    } else {
      // HT was moved into gstate during a Combine that did not keep local hash
      // tables. Rebuild against the global radix_bits so partition counts stay
      // consistent in PrepareFinalize.
      hash_table = op.InitializeHashTable(context.client,
                                          gstate.hash_table->GetRadixBits());
    }
    append_state_initialised = false;
    // The global state resets before any local one, so these filters belong to
    // the new iteration.
    hash_table->SetBloomFilters(gstate.hash_table->GetBloomFilters());
    keep_hash_table = gstate.keep_local_hash_tables;
    gstate.active_local_states++;
    if (gstate.global_filter_state) {
      local_filter_state =
        op.filter_pushdown->GetLocalState(*gstate.global_filter_state);
    } else {
      local_filter_state.reset();
    }
  }
};

//! Join-level eligibility for preserving build-side dictionary slots.
static bool CanUseDictSurvivingJoin(const PhysicalHashJoin& op,
                                    bool build_side_multi_source) {
  // external is safe here: the dictionary is an in-memory self-owned copy and
  // the index is a plain row-store column, so a spill/repartition preserves
  // both (unlike the pointer-embedding dict-emission/compressed-probe paths) a
  // multi-source build (UNION ALL, CTE) can deliver a later chunk flat or as a
  // different dictionary under the already-narrowed slot, so disqualify the
  // whole join (see BuildSideHasMultipleSources). A FULL/RIGHT join in the
  // build subtree is fine: its second phase only ever delivers NULL-only probe
  // columns, which the reserved NULL index of the owned dictionary encodes.
  return !build_side_multi_source && !op.rhs_output_columns.col_types.empty();
}

void HashJoinGlobalSinkState::PublishLayoutIfFirst(
  HashJoinLocalSinkState& lstate, DataChunk& payload_chunk) {
  std::call_once(*layout_gate.publish_once, [&] {
    const auto& cond_types = lstate.hash_table->condition_types;
    const auto& build_types = lstate.hash_table->build_types;

    std::shared_ptr<const DictSurvivingInfo> dict_info;
    if (CanUseDictSurvivingJoin(op, build_side_multi_source)) {
      // Per-column width decision lives on the JHT
      // (GetDictSurvivingIndexWidth); feed it each arriving vector. The
      // dictionary a narrowed slot indexes into is created here, once, and
      // handed to every thread with the layout: a later chunk may carry no
      // dictionary at all (NULL-only), so no thread can pin it lazily.
      DictSurvivingInfo info;
      info.columns.resize(build_types.size());
      for (idx_t col = 0; col < std::min<idx_t>(build_types.size(),
                                                payload_chunk.ColumnCount());
           col++) {
        auto& incoming = payload_chunk.data[col];
        const auto index_width =
          lstate.hash_table->GetDictSurvivingIndexWidth(col, incoming);
        if (index_width != 0 &&
            !BuildColumnIsComputed(op.children[1].get(),
                                   op.payload_columns.col_idxs[col])) {
          info.columns[col] =
            JoinHashTable::CreateDictSurvivingColumn(incoming, index_width);
        }
      }
      if (info.Any()) {
        dict_info = std::make_shared<DictSurvivingInfo>(std::move(info));
      }
    }

    auto layout = BuildJoinLayout(
      cond_types, build_types, lstate.hash_table->join_type, dict_info.get());
    // global HT receives the same layout so Merge/Combine and finalize-time
    // scans operate against it
    if (hash_table && !hash_table->IsLayoutFinalized()) {
      hash_table->FinishInitWithLayout(layout, dict_info);
    }
    layout_gate.layout_ptr = std::move(layout);
    layout_gate.dict_info = std::move(dict_info);
  });
}

std::unique_ptr<JoinHashTable> PhysicalHashJoin::InitializeHashTable(
  ClientContext& context, const idx_t initial_radix_bits) const {
  auto result = std::make_unique<JoinHashTable>(
    context, *this, conditions, payload_columns.col_types, join_type,
    initial_radix_bits, rhs_output_columns.col_idxs,
    residual_info ? residual_info->Copy() : nullptr,
    predicate ? predicate.get() : nullptr, lhs_output_in_probe);

  if (!delim_types.empty() && join_type == JoinType::MARK) {
    // correlated MARK join
    if (delim_types.size() + 1 == conditions.size()) {
      // the correlated MARK join has one more condition than the amount of
      // correlated columns this is the case in a correlated ANY() expression in
      // this case we need to keep track of additional entries, namely:
      // - (1) the total amount of elements per group
      // - (2) the amount of non-null elements per group
      // we need these to correctly deal with the cases of either:
      // - (1) the group being empty [in which case the result is always false,
      // even if the comparison is NULL]
      // - (2) the group containing a NULL value [in which case FALSE becomes
      // NULL]
      auto& info = result->mark_join_info;

      std::vector<LogicalType> delim_payload_types;
      std::vector<AggregateObject> correlated_aggregates;
      std::unique_ptr<BoundAggregateExpression> aggr;

      // jury-rigging the GroupedAggregateHashTable
      // we need a count_star and a count to get counts with and without NULLs

      FunctionBinder function_binder(context);
      aggr = function_binder.BindAggregateFunction(
        GetBuiltinAggregateFunction(context, CountStarFun::Name, {}), {},
        nullptr, AggregateType::NON_DISTINCT);
      correlated_aggregates.emplace_back(*aggr);
      delim_payload_types.push_back(aggr->GetReturnType());
      info.correlated_aggregates.push_back(std::move(aggr));

      auto count_fun = GetBuiltinAggregateFunction(context, CountFun::Name,
                                                   {LogicalType::BIGINT});
      std::vector<std::unique_ptr<Expression>> children;
      // this is a dummy but we need it to make the hash table understand whats
      // going on
      children.push_back(std::make_unique<BoundReferenceExpression>(
        count_fun->GetReturnType(), 0U));
      aggr = function_binder.BindAggregateFunction(std::move(count_fun),
                                                   std::move(children), nullptr,
                                                   AggregateType::NON_DISTINCT);
      correlated_aggregates.emplace_back(*aggr);
      delim_payload_types.push_back(aggr->GetReturnType());
      info.correlated_aggregates.push_back(std::move(aggr));

      auto& allocator = BufferAllocator::Get(context);
      info.correlated_counts = std::make_unique<GroupedAggregateHashTable>(
        context, allocator, delim_types, delim_payload_types,
        std::move(correlated_aggregates));
      info.correlated_types = delim_types;
      info.group_chunk.InitializeEmpty(delim_types);
      info.result_chunk.Initialize(allocator, delim_payload_types);
    }
  }
  const bool has_row_equality =
    conditions.size() > 1 ||
    (conditions.size() == 1 &&
     conditions[0].GetLHS().GetReturnType().id() == LogicalTypeId::TUPLE);
  if (delim_types.empty() && join_type == JoinType::MARK && has_row_equality) {
    bool all_equal = true;
    for (auto& condition : conditions) {
      all_equal = all_equal && condition.GetComparisonType() ==
                                 ExpressionType::COMPARE_EQUAL;
    }
    if (all_equal) {
      result->InitializeUncorrelatedMarkJoin();
    }
  }
  return result;
}

std::unique_ptr<GlobalSinkState> PhysicalHashJoin::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<HashJoinGlobalSinkState>(*this, context);
}

std::unique_ptr<LocalSinkState> PhysicalHashJoin::GetLocalSinkState(
  ExecutionContext& context) const {
  auto& gstate = downCast<HashJoinGlobalSinkState>(*sink_state);
  return std::make_unique<HashJoinLocalSinkState>(*this, context.client,
                                                  gstate);
}

void PhysicalHashJoin::SetPreserveBuildForRecursiveReuse(bool preserve) const {
  if (!sink_state) {
    return;
  }
  auto& state = downCast<HashJoinGlobalSinkState>(*sink_state);
  state.preserve_build_for_reuse = preserve;
  if (preserve) {
    state.scanned_data = false;
  }
}

bool PhysicalHashJoin::CanPreserveBuildForRecursiveReuse() const {
  if (!sink_state) {
    return false;
  }
  auto& state = downCast<HashJoinGlobalSinkState>(*sink_state);
  return state.preserve_build_for_reuse && !state.external;
}

SinkResultType PhysicalHashJoin::Sink(ExecutionContext& context,
                                      DataChunk& chunk,
                                      OperatorSinkInput& input) const {
  auto& gstate = downCast<HashJoinGlobalSinkState>(input.global_state);
  auto& lstate = downCast<HashJoinLocalSinkState>(input.local_state);

  // resolve the join keys for the right chunk
  lstate.join_keys.Reset();
  lstate.join_key_executor.Execute(chunk, lstate.join_keys);

  if (lstate.local_filter_state) {
    filter_pushdown->Sink(lstate.join_keys, *lstate.local_filter_state);
  }

  if (payload_columns.col_types
        .empty()) {  // there are only keys: place an empty chunk in the payload
    lstate.payload_chunk.SetChildCardinality(chunk.size());
  } else {  // there are payload columns
    lstate.payload_chunk.ReferenceColumns(chunk, payload_columns.col_idxs);
  }

  // first-chunk: publish the canonical layout against the actually-arriving
  // vector types
  gstate.PublishLayoutIfFirst(lstate, lstate.payload_chunk);

  // lazy per-thread setup against the published layout
  if (!lstate.append_state_initialised) {
    lstate.hash_table->FinishInitWithLayout(gstate.layout_gate.layout_ptr,
                                            gstate.layout_gate.dict_info);
    lstate.hash_table->GetSinkCollection().InitializeAppendState(
      lstate.append_state);
    if (const auto& layout = *gstate.layout_gate.layout_ptr;
        !layout.AllConstant() && context.pipeline) {
      auto& references = lstate.hash_table->GetStringReferences();
      references.SetLimits(gstate.string_reference_limits, context.pipeline,
                           gstate.num_threads, layout.GetRowWidth());
      lstate.append_state.chunk_state.string_references = references;
    }
    lstate.append_state_initialised = true;
  }

  // build the HT
  lstate.hash_table->Build(lstate.append_state, lstate.join_keys,
                           lstate.payload_chunk);

  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalHashJoin::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate = downCast<HashJoinGlobalSinkState>(input.global_state);
  auto& lstate = downCast<HashJoinLocalSinkState>(input.local_state);

  // Under deferred layout, a thread that never received a Sink chunk has no
  // sink_collection to flush
  const bool has_layout = lstate.append_state_initialised;
  if (has_layout) {
    lstate.hash_table->GetSinkCollection().FlushAppendState(
      lstate.append_state);
  }
  {
    absl::MutexLock guard(gstate.lock);
    if (!has_layout) {
      // nothing to merge -- drop the empty thread-local hash table
      gstate.active_local_states--;
    } else if (lstate.keep_hash_table) {
      gstate.local_hash_tables.push_back(*lstate.hash_table);
    } else {
      gstate.owned_local_hash_tables.push_back(std::move(lstate.hash_table));
      gstate.local_hash_tables.push_back(
        *gstate.owned_local_hash_tables.back());
    }
    if (gstate.local_hash_tables.size() == gstate.active_local_states) {
      // Set to 0 until PrepareFinalize
      gstate.temporary_memory_state->SetZero();
    }
  }

  auto& client_profiler = QueryProfiler::Get(context.client);
  context.thread.profiler.Flush(*this);
  client_profiler.Flush(context.thread.profiler);
  if (lstate.local_filter_state) {
    filter_pushdown->Combine(*gstate.global_filter_state,
                             *lstate.local_filter_state);
  }

  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//

struct HashJoinBuildConfig {
  static constexpr idx_t PARALLEL_CONSTRUCT_THRESHOLD = 1048576;
  static constexpr idx_t SMALL_PARALLEL_CONSTRUCT_THRESHOLD = 65536;
  static constexpr idx_t SMALL_PARALLEL_MIN_THREADS = 4;
  static constexpr double SKEW_SINGLE_THREADED_THRESHOLD = 0.33;
  static constexpr double SMALL_BUILD_SKEW_THRESHOLD = 0.20;
};

//! If the data is very skewed (many of the exact same key), our finalize will
//! become slow, due to completely slamming the same atomic using
//! compare-and-swaps. We can detect this because we partition the data, and go
//! for a single-threaded finalize instead.
static bool KeysAreSkewed(
  const HashJoinGlobalSinkState& sink,
  double threshold = HashJoinBuildConfig::SKEW_SINGLE_THREADED_THRESHOLD) {
  const auto max_partition_ht_size =
    sink.max_partition_size +
    sink.hash_table->PointerTableSize(sink.max_partition_count);
  const auto skew = static_cast<double>(max_partition_ht_size) /
                    static_cast<double>(sink.total_size);
  return skew > threshold;
}

//! If we have only one thread, always finalize single-threaded. Otherwise, we
//! finalize in parallel if we have at least 1M rows, an unskewed medium input
//! with enough threads, or want to verify parallelism.
static bool FinalizeSingleThreaded(const HashJoinGlobalSinkState& sink) {
  // if only one thread, finalize single-threaded
  const auto num_threads = NumericCast<idx_t>(sink.num_threads);
  if (num_threads == 1) {
    return true;
  }

  // if we want to verify parallelism, finalize parallel
  if (sink.context.config.verify_parallelism) {
    return false;
  }

  const auto& ht = *sink.hash_table;
  if (ht.Count() >= HashJoinBuildConfig::PARALLEL_CONSTRUCT_THRESHOLD) {
    return false;
  }
  if (num_threads < HashJoinBuildConfig::SMALL_PARALLEL_MIN_THREADS ||
      ht.Count() < HashJoinBuildConfig::SMALL_PARALLEL_CONSTRUCT_THRESHOLD) {
    return true;
  }
  return KeysAreSkewed(sink, HashJoinBuildConfig::SMALL_BUILD_SKEW_THRESHOLD);
}

void PhysicalHashJoin::PrepareFinalize(ClientContext& context,
                                       GlobalSinkState& global_state) const {
  auto& gstate = downCast<HashJoinGlobalSinkState>(global_state);
  // If no Sink chunk ever arrived, the layout was never published. Fall back to
  // a default layout (all columns at their native width) so finalize-time scans
  // can dereference data_collection.
  std::call_once(*gstate.layout_gate.publish_once, [&] {
    const auto& cond_types = gstate.hash_table->condition_types;
    const auto& build_types = gstate.hash_table->build_types;
    // no dict_info => BuildJoinLayout keeps every build column at its native
    // width
    gstate.layout_gate.dict_info.reset();
    auto layout = BuildJoinLayout(cond_types, build_types,
                                  gstate.hash_table->join_type, nullptr);
    if (!gstate.hash_table->IsLayoutFinalized()) {
      gstate.hash_table->FinishInitWithLayout(layout);
    }
    gstate.layout_gate.layout_ptr = std::move(layout);
  });
  auto& ht = *gstate.hash_table;

  ht.MergePerfectHashBounds(gstate.local_hash_tables);
  for (const auto& local_ht : gstate.local_hash_tables) {
    ht.GetStringReferences().Absorb(local_ht.get().GetStringReferences());
  }
  gstate.total_size =
    ht.GetTotalSize(gstate.local_hash_tables, gstate.max_partition_size,
                    gstate.max_partition_count);
  gstate.probe_side_requirement = GetPartitioningSpaceRequirement(
    context, gstate.probe_layout, ht.GetRadixBits(), gstate.num_threads);
  const auto max_partition_ht_size =
    gstate.max_partition_size +
    gstate.hash_table->PointerTableSize(gstate.max_partition_count);
  gstate.temporary_memory_state->SetMinimumReservation(
    max_partition_ht_size + gstate.probe_side_requirement +
    ht.GetRetainedDictionarySize());

  gstate.temporary_memory_state->SetMaterializationPenalty(
    gstate.probe_layout.GetRowWidth());
  gstate.temporary_memory_state->SetRemainingSize(gstate.total_size);
}

struct PrefixRangeBuildLane {
  JoinHashTable::PrefixRangeBuildStates& GetStates(JoinHashTable& ht) {
    // Allow build workers to initialize different lanes concurrently.
    std::call_once(initialize_once,
                   [&] { states = ht.InitializePrefixRangeBuildState(); });
    return states;
  }

  JoinHashTable::PrefixRangeBuildStates states;
  idx_t task_count = 0;

 private:
  std::once_flag initialize_once;
};

struct JoinBuildRange {
  idx_t begin;
  idx_t end;
};

static void ExecuteHashJoinFinalizeTask(
  HashJoinGlobalSinkState& sink, const JoinBuildRange& chunk_range,
  bool parallel, optional_ptr<PrefixRangeBuildLane> prefix_range_lane) {
  optional_ptr<JoinHashTable::PrefixRangeBuildStates> prefix_range_states;
  bool prefix_range_parallel = false;
  if (prefix_range_lane) {
    prefix_range_states = prefix_range_lane->GetStates(*sink.hash_table);
    prefix_range_parallel = prefix_range_lane->task_count > 1;
  }
  sink.hash_table->Finalize(chunk_range.begin, chunk_range.end, parallel,
                            prefix_range_states, prefix_range_parallel);
}

//! Event-owned ranges, consumed near their preferred CPU group before stealing.
class JoinBuildQueue {
 public:
  explicit JoinBuildQueue(idx_t partitions)
    : partitions(partitions),
      group_count(GetGroupCount()),
      shards(std::min(partitions, group_count)) {}

  void Add(idx_t partition, idx_t begin, idx_t end) {
    D_ASSERT(begin < end);
    shards[partition * shards.size() / partitions].ranges.emplace_back(begin,
                                                                       end);
    range_count++;
  }

  idx_t Count() const { return range_count; }

  template<typename F>
  void Drain(ClientContext& context, F&& consume) {
    const auto group =
      (TaskScheduler::GetEstimatedCPUId() / CPUS_PER_GROUP) % group_count;
    const auto start = group * shards.size() / group_count;
    for (idx_t pass = 0; pass < shards.size(); pass++) {
      auto& shard = shards[(start + pass) % shards.size()];
      for (idx_t next;
           (next = shard.next.fetch_add(1, std::memory_order_relaxed)) <
           shard.ranges.size();) {
        context.InterruptCheck();
        consume(shard.ranges[next]);
      }
    }
  }

 private:
  static constexpr idx_t CPUS_PER_GROUP = 8;

  static idx_t GetGroupCount() {
    static const auto groups =
      (NumericCast<idx_t>(irs::CountLogicalCores()) + CPUS_PER_GROUP - 1) /
      CPUS_PER_GROUP;
    return groups;
  }

  struct alignas(64) Shard {
    std::vector<JoinBuildRange> ranges;
    std::atomic<idx_t> next{0};
  };
  const idx_t partitions;
  const idx_t group_count;
  std::vector<Shard> shards;
  idx_t range_count = 0;
};

class HashJoinTableInitTask : public ExecutorTask {
 public:
  HashJoinTableInitTask(std::shared_ptr<Event> event_p, ClientContext& context,
                        HashJoinGlobalSinkState& sink_p,
                        const PhysicalOperator& op_p, JoinBuildQueue& queue_p)
    : ExecutorTask(context, std::move(event_p), op_p),
      sink(sink_p),
      queue(queue_p) {}

  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
    queue.Drain(sink.context, [&](const JoinBuildRange& range) {
      sink.hash_table->InitializePointerTable(range.begin, range.end);
    });
    event->FinishTask();
    return TaskExecutionResult::TASK_FINISHED;
  }

  std::string TaskType() const override { return "HashJoinTableInitTask"; }

 private:
  HashJoinGlobalSinkState& sink;
  JoinBuildQueue& queue;
};

class HashJoinTableInitEvent : public BasePipelineEvent {
 public:
  HashJoinTableInitEvent(Pipeline& pipeline_p, HashJoinGlobalSinkState& sink)
    : BasePipelineEvent(pipeline_p), sink(sink) {}

  HashJoinGlobalSinkState& sink;

 public:
  std::vector<std::shared_ptr<Task>> GetTasks() {
    auto& ht = *sink.hash_table;
    const auto entry_count = ht.capacity;
    auto& context = pipeline->GetClientContext();
    std::vector<std::shared_ptr<Task>> finalize_tasks;
    auto num_threads = NumericCast<idx_t>(sink.num_threads);
    // Aim for four ranges per thread, with a minimum range size.
    const idx_t entries_per_task =
      std::max(entry_count / num_threads / 4, MINIMUM_ENTRIES_PER_TASK);
    // With unshifted buckets, partitions share the entire pointer table.
    const auto partitions =
      ht.GetBucketShift()
        ? RadixPartitioning::NumberOfPartitions(ht.GetRadixBits())
        : 1;
    queue = std::make_unique<JoinBuildQueue>(partitions);
    const auto partition_size = entry_count / partitions;
    for (idx_t partition = 0; partition < partitions; partition++) {
      const auto end = (partition + 1) * partition_size;
      for (idx_t begin = partition * partition_size; begin < end;
           begin += entries_per_task) {
        queue->Add(partition, begin, std::min(begin + entries_per_task, end));
      }
    }
    const auto tasks = std::min<idx_t>(queue->Count(), sink.num_threads);
    finalize_tasks.reserve(tasks);
    for (idx_t i = 0; i < tasks; i++) {
      finalize_tasks.push_back(std::make_unique<HashJoinTableInitTask>(
        shared_from_this(), context, sink, sink.op, *queue));
    }
    return finalize_tasks;
  }

  void ExecuteDirectly() {
    sink.hash_table->InitializePointerTable(0, sink.hash_table->capacity);
  }

  void Schedule() override { SetTasks(GetTasks()); }
  static constexpr const idx_t MINIMUM_ENTRIES_PER_TASK = 131072;

 private:
  std::unique_ptr<JoinBuildQueue> queue;
};

class HashJoinFinalizeTask : public ExecutorTask {
 public:
  HashJoinFinalizeTask(
    HashJoinGlobalSinkState& sink_p, std::shared_ptr<Event> event,
    JoinBuildQueue& queue_p, bool parallel_p,
    optional_ptr<PrefixRangeBuildLane> prefix_range_lane_p = nullptr)
    : ExecutorTask(sink_p.context, std::move(event), sink_p.op),
      sink(sink_p),
      parallel(parallel_p),
      prefix_range_lane(prefix_range_lane_p),
      queue(queue_p) {}

  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
    queue.Drain(sink.context, [&](const JoinBuildRange& range) {
      ExecuteHashJoinFinalizeTask(sink, range, parallel, prefix_range_lane);
    });
    event->FinishTask();
    return TaskExecutionResult::TASK_FINISHED;
  }
  std::string TaskType() const override { return "HashJoinFinalizeTask"; }

 private:
  HashJoinGlobalSinkState& sink;
  bool parallel;
  optional_ptr<PrefixRangeBuildLane> prefix_range_lane;
  JoinBuildQueue& queue;
};

class HashJoinFinalizeEvent : public BasePipelineEvent {
 public:
  HashJoinFinalizeEvent(Pipeline& pipeline_p, HashJoinGlobalSinkState& sink)
    : BasePipelineEvent(pipeline_p), sink(sink) {}

  HashJoinGlobalSinkState& sink;

 public:
  std::vector<std::shared_ptr<Task>> GetTasks() {
    auto& ht = *sink.hash_table;
    auto& data_collection = ht.GetDataCollection();
    const bool parallel =
      !FinalizeSingleThreaded(sink) && ht.GetRadixBits() != 0;
    const auto partitions =
      RadixPartitioning::NumberOfPartitions(ht.GetRadixBits());
    queue = std::make_unique<JoinBuildQueue>(partitions);
    if (!parallel) {
      queue->Add(0, 0, data_collection.ChunkCount());
    } else {
      const auto& current_partitions = ht.GetCurrentPartitions();
      for (idx_t partition = 0; partition < partitions; partition++) {
        if (sink.external && !current_partitions.RowIsValidUnsafe(partition)) {
          continue;
        }
        for (const auto& range :
             data_collection.GetChunkRangesForPartition(partition)) {
          for (auto begin = range.first; begin < range.second;
               begin += CHUNKS_PER_TASK) {
            queue->Add(partition, begin,
                       std::min(begin + CHUNKS_PER_TASK, range.second));
          }
        }
      }
    }

    const auto tasks = std::min<idx_t>(queue->Count(), sink.num_threads);
    InitializePrefixRangeLanes(ht, tasks);
    std::vector<std::shared_ptr<Task>> finalize_tasks;
    finalize_tasks.reserve(tasks);
    for (idx_t task_idx = 0; task_idx < tasks; task_idx++) {
      optional_ptr<PrefixRangeBuildLane> lane;
      if (!prefix_range_lanes.empty()) {
        lane = *prefix_range_lanes[task_idx % prefix_range_lanes.size()];
        lane->task_count++;
      }
      finalize_tasks.push_back(std::make_unique<HashJoinFinalizeTask>(
        sink, shared_from_this(), *queue, parallel, lane));
    }
    return finalize_tasks;
  }

  void ExecuteDirectly() {
    auto& ht = *sink.hash_table;
    InitializePrefixRangeLanes(ht, 1);
    optional_ptr<PrefixRangeBuildLane> lane;
    if (!prefix_range_lanes.empty()) {
      lane = *prefix_range_lanes[0];
      lane->task_count = 1;
    }
    ExecuteHashJoinFinalizeTask(sink, {0, ht.GetDataCollection().ChunkCount()},
                                false, lane);
    FinishTasks();
  }

  void Schedule() override { SetTasks(GetTasks()); }

  void FinishEvent() override { FinishTasks(); }

  static constexpr idx_t CHUNKS_PER_TASK = 64;

 private:
  void FinishTasks() {
    for (auto& lane : prefix_range_lanes) {
      if (!lane->states.empty()) {
        sink.hash_table->MergePrefixRangeBuildState(lane->states);
      }
    }
    sink.hash_table->GetDataCollection().VerifyEverythingPinned();
    auto& ht = *sink.hash_table;
    if (!sink.external && ht.TryEnableExactMembershipLookup()) {
      const auto bucket_size = ht.PointerTableSize(ht.Count());
      D_ASSERT(bucket_size <= sink.total_size);
      sink.UpdateInMemoryBuildSize(sink.total_size - bucket_size);
    }

    // Both finalize paths finish writing the chains before reaching here,
    // so dictionary emission is safe on either path
    const auto dictionary_size = sink.hash_table->GetDictionaryReservationSize(
      sink.op, sink.external, sink.op.children[0].get().estimated_cardinality);
    if (dictionary_size > 0) {
      auto& memory = *sink.temporary_memory_state;
      const auto requested_size = sink.total_size + dictionary_size;
      memory.SetRemainingSizeAndUpdateReservation(sink.context, requested_size);
      if (sink.GetMaxInMemoryHTSize() >= requested_size) {
        sink.hash_table->BuildDictionaryArrays(sink.op, dictionary_size);
      }
      const auto retained_size =
        sink.total_size + sink.hash_table->GetMaterializedDictionarySize();
      memory.SetMinimumReservation(retained_size);
      memory.SetRemainingSizeAndUpdateReservation(sink.context, retained_size);
    }

    JoinFilterPushdownInfo::FinalizeRuntimeFilters(
      sink.context, *sink.hash_table, sink.global_filter_state);
  }

  void InitializePrefixRangeLanes(JoinHashTable& ht, idx_t task_count) {
    if (!ht.ShouldBuildPrefixRangeFilter() || task_count == 0) {
      return;
    }
    const auto state_size = ht.GetPrefixRangeBuildStateSize();
    D_ASSERT(state_size > 0);
    const auto memory_budget =
      JoinFilterPushdownInfo::GetMemoryBudget(sink.context);
    const auto build_budget =
      ht.HasSingleEqualityKey()
        ? JoinFilterPushdownInfo::MAX_PREFIX_RANGE_BUILD_MEMORY
        : std::min(JoinFilterPushdownInfo::MAX_PREFIX_RANGE_BUILD_MEMORY,
                   memory_budget);
    const auto lanes_within_budget =
      std::max<idx_t>(build_budget / state_size, 1);
    const auto lane_count = std::min<idx_t>(task_count, lanes_within_budget);
    prefix_range_lanes.reserve(lane_count);
    for (idx_t lane_idx = 0; lane_idx < lane_count; lane_idx++) {
      prefix_range_lanes.push_back(std::make_unique<PrefixRangeBuildLane>());
    }
    if (lane_count == 1) {
      // With one lane there is no initialization to parallelize.
      prefix_range_lanes[0]->GetStates(ht);
    }
  }

  std::vector<std::unique_ptr<PrefixRangeBuildLane>> prefix_range_lanes;
  std::unique_ptr<JoinBuildQueue> queue;
};

void HashJoinGlobalSinkState::ScheduleFinalize(Pipeline& pipeline,
                                               Event& event) {
  if (hash_table->Count() == 0) {
    hash_table->finalized = true;
    return;
  }
  hash_table->AllocatePointerTable(!external && !FinalizeSingleThreaded(*this));

  auto new_init_event =
    std::make_shared<HashJoinTableInitEvent>(pipeline, *this);
  if (FinalizeSingleThreaded(*this)) {
    new_init_event->ExecuteDirectly();
    auto new_finalize_event =
      std::make_shared<HashJoinFinalizeEvent>(pipeline, *this);
    new_finalize_event->ExecuteDirectly();
    return;
  }
  event.InsertEvent(new_init_event);

  auto new_finalize_event =
    std::make_shared<HashJoinFinalizeEvent>(pipeline, *this);
  new_init_event->InsertEvent(std::move(new_finalize_event));
}

void HashJoinGlobalSinkState::InitializeProbeSpill() {
  absl::MutexLock guard(lock);
  if (!probe_spill) {
    probe_spill = std::make_unique<JoinHashTable::ProbeSpill>(
      *hash_table, context, probe_types);
  }
}

//! Computes and registers the runtime filters of an external join. Both
//! external paths call this exactly once, after the whole build side has been
//! merged into the global hash table and before the finalize event is
//! scheduled. Every input is accumulated during Sink, so it does not matter
//! which partitions are materialized.
static void FinalizeExternalRuntimeFilters(ClientContext& context,
                                           const PhysicalHashJoin& op,
                                           HashJoinGlobalSinkState& sink) {
  if (!sink.global_filter_state) {
    return;
  }
  auto& ht = *sink.hash_table;
  if (ht.GetSinkCollection().Count() == 0) {
    return;
  }
  const auto filter_min_max =
    op.filter_pushdown->FinalizeMinMax(*sink.global_filter_state);
  // prefix-range filters are built from the materialized hash table, which only
  // ever holds one round
  op.filter_pushdown->FinalizeFilters(context, op, *filter_min_max, ht, true,
                                      false, *sink.global_filter_state);
}

class HashJoinRepartitionTask : public ExecutorTask {
 public:
  HashJoinRepartitionTask(std::shared_ptr<Event> event_p,
                          ClientContext& context, JoinHashTable& global_ht,
                          JoinHashTable& local_ht, const PhysicalOperator& op_p)
    : ExecutorTask(context, std::move(event_p), op_p),
      global_ht(global_ht),
      local_ht(local_ht) {}

  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
    local_ht.Repartition(global_ht);
    event->FinishTask();
    return TaskExecutionResult::TASK_FINISHED;
  }

  std::string TaskType() const override { return "HashJoinRepartitionTask"; }

 private:
  JoinHashTable& global_ht;
  JoinHashTable& local_ht;
};

class HashJoinRepartitionEvent : public BasePipelineEvent {
 public:
  HashJoinRepartitionEvent(
    Pipeline& pipeline_p, const PhysicalHashJoin& op_p,
    HashJoinGlobalSinkState& sink,
    std::vector<std::reference_wrapper<JoinHashTable>>& local_hts)
    : BasePipelineEvent(pipeline_p),
      op(op_p),
      sink(sink),
      local_hts(local_hts) {}

  const PhysicalHashJoin& op;
  HashJoinGlobalSinkState& sink;
  std::vector<std::reference_wrapper<JoinHashTable>>& local_hts;

 public:
  void Schedule() override {
    auto block_size = sink.hash_table->buffer_manager.GetBlockSize();

    idx_t total_size = 0;
    idx_t total_count = 0;
    for (auto& local_ht : local_hts) {
      auto& sink_collection = local_ht.get().GetSinkCollection();
      total_size += sink_collection.SizeInBytes();
      total_count += sink_collection.Count();
    }
    auto total_blocks = (total_size + block_size - 1) / block_size;
    auto count_per_block = total_count / total_blocks;
    auto blocks_per_vector =
      std::max<idx_t>(STANDARD_VECTOR_SIZE / count_per_block, 2);

    // Assume 8 blocks per partition per thread (4 input, 4 output)
    constexpr auto initial_radix_bits =
      HashJoinGlobalSinkState::INITIAL_RADIX_BITS;
    const auto radix_bits =
      std::max(sink.hash_table->GetRadixBits(), initial_radix_bits);
    auto partition_multiplier =
      RadixPartitioning::NumberOfPartitions(radix_bits - initial_radix_bits);
    auto thread_memory =
      2 * blocks_per_vector * partition_multiplier * block_size;
    auto repartition_threads = std::max<idx_t>(
      sink.temporary_memory_state->GetReservation() / thread_memory, 1);

    if (repartition_threads < local_hts.size()) {
      // Limit the number of threads working on repartitioning based on our
      // memory reservation
      for (idx_t thread_idx = repartition_threads;
           thread_idx < local_hts.size(); thread_idx++) {
        local_hts[thread_idx % repartition_threads].get().Merge(
          local_hts[thread_idx].get());
      }
      auto repartition_end =
        local_hts.begin() +
        static_cast<
          std::vector<std::reference_wrapper<JoinHashTable>>::difference_type>(
          repartition_threads);
      local_hts.erase(repartition_end, local_hts.end());
    }

    auto& context = pipeline->GetClientContext();

    std::vector<std::shared_ptr<Task>> partition_tasks;
    partition_tasks.reserve(local_hts.size());
    for (auto& local_ht : local_hts) {
      partition_tasks.push_back(std::make_unique<HashJoinRepartitionTask>(
        shared_from_this(), context, *sink.hash_table, local_ht.get(), op));
    }
    SetTasks(std::move(partition_tasks));
  }

  void FinishEvent() override {
    local_hts.clear();
    sink.owned_local_hash_tables.clear();
    sink.hash_table->GetStringReferences().Clear();

    // Minimum reservation is now the new smallest partition size
    const auto num_partitions =
      RadixPartitioning::NumberOfPartitions(sink.hash_table->GetRadixBits());
    std::vector<idx_t> partition_sizes(num_partitions, 0);
    std::vector<idx_t> partition_counts(num_partitions, 0);
    sink.hash_table->GetSinkCollection().GetSizesAndCounts(partition_sizes,
                                                           partition_counts);
    sink.total_size = sink.hash_table->GetTotalSize(
      partition_sizes, partition_counts, sink.max_partition_size,
      sink.max_partition_count);
    sink.probe_side_requirement = GetPartitioningSpaceRequirement(
      sink.context, sink.probe_layout, sink.hash_table->GetRadixBits(),
      sink.num_threads);

    sink.temporary_memory_state->SetMinimumReservation(
      sink.max_partition_size +
      sink.hash_table->PointerTableSize(sink.max_partition_count) +
      sink.probe_side_requirement +
      sink.hash_table->GetRetainedDictionarySize());
    sink.temporary_memory_state->SetRemainingSize(sink.total_size);
    sink.temporary_memory_state->UpdateReservation(executor.context);

    FinalizeExternalRuntimeFilters(sink.context, op, sink);

    sink.hash_table->PrepareExternalFinalize(sink.GetMaxExternalHTSize());
    sink.ScheduleFinalize(*pipeline, *this);
  }
};

SinkFinalizeType PhysicalHashJoin::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& sink = downCast<HashJoinGlobalSinkState>(input.global_state);
  auto& ht = *sink.hash_table;

  // the filter covers the whole build side once Sink is done
  ht.SealBloomFilters();

  sink.temporary_memory_state->UpdateReservation(context);
  sink.external = sink.GetMaxInMemoryHTSize() < sink.total_size;
  if (sink.external) {
    // For external join we reduce the load factor, this may even prevent the
    // external join altogether
    ht.load_factor = JoinHashTable::EXTERNAL_LOAD_FACTOR;

    idx_t temp_max_partition_size;
    idx_t temp_max_partition_count;
    idx_t temp_total_size =
      ht.GetTotalSize(sink.local_hash_tables, temp_max_partition_size,
                      temp_max_partition_count);

    if (temp_total_size <= sink.GetMaxInMemoryHTSize()) {
      // We prevented the external join by reducing the load factor. Update the
      // state accordingly
      sink.temporary_memory_state->SetMinimumReservation(temp_total_size);
      sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(
        context, temp_total_size);

      sink.total_size = temp_total_size;
      sink.max_partition_size = temp_max_partition_size;
      sink.max_partition_count = temp_max_partition_count;

      sink.external = false;
    }
  }
  DUCKDB_LOG(context, PhysicalOperatorLogType, *this, "PhysicalHashJoin",
             "Finalize",
             {{"external", absl::StrCat(sink.external)},
              {"build_size", absl::StrCat(sink.total_size)},
              {"reservation",
               absl::StrCat(sink.temporary_memory_state->GetReservation())}});
  if (sink.external) {
    // External Hash Join
    // Recursive preserved-build reuse only applies to the in-memory finalized
    // HT. External hash join runs through repeated build/probe rounds with
    // partition/probe-spill state, so it cannot be treated as a stable
    // materialized build that later recursive iterations may skip entirely.
    sink.preserve_build_for_reuse = false;
    sink.total_size = ht.GetTotalSize(
      sink.local_hash_tables, sink.max_partition_size, sink.max_partition_count,
      JoinHashTable::LookupSizing::HASH_ONLY);
    sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(
      context, sink.total_size);

    const auto max_partition_ht_size =
      sink.max_partition_size + ht.PointerTableSize(sink.max_partition_count);
    const auto
      very_very_skewed =  // No point in repartitioning if it's this skewed
      static_cast<double>(max_partition_ht_size) >=
      0.8 * static_cast<double>(sink.total_size);
    if (!very_very_skewed &&
        max_partition_ht_size > sink.GetMaxExternalHTSize()) {
      // We have to repartition
      const auto radix_bits_before = ht.GetRadixBits();
      ht.SetRepartitionRadixBits(sink.GetMaxExternalHTSize(),
                                 sink.max_partition_size,
                                 sink.max_partition_count);
      DUCKDB_LOG(context, PhysicalOperatorLogType, *this, "PhysicalHashJoin",
                 "Repartition",
                 {{"partitions_before",
                   absl::StrCat(
                     RadixPartitioning::NumberOfPartitions(radix_bits_before))},
                  {"partitions_after",
                   absl::StrCat(RadixPartitioning::NumberOfPartitions(
                     ht.GetRadixBits()))}});
      auto new_event = std::make_shared<HashJoinRepartitionEvent>(
        pipeline, *this, sink, sink.local_hash_tables);
      event.InsertEvent(std::move(new_event));
    } else if (!ht.GetStringReferences().Empty()) {
      event.InsertEvent(std::make_shared<HashJoinRepartitionEvent>(
        pipeline, *this, sink, sink.local_hash_tables));
    } else {
      // No repartitioning!
      for (auto& local_ht : sink.local_hash_tables) {
        ht.Merge(local_ht.get());
      }
      sink.local_hash_tables.clear();
      sink.owned_local_hash_tables.clear();
      FinalizeExternalRuntimeFilters(context, *this, sink);
      sink.hash_table->PrepareExternalFinalize(sink.GetMaxExternalHTSize());
      sink.ScheduleFinalize(pipeline, event);
    }
    sink.finalized = true;
    return SinkFinalizeType::READY;
  }

  // In-memory Hash Join
  sink.temporary_memory_state->SetMinimumReservation(sink.total_size);
  for (auto& local_ht : sink.local_hash_tables) {
    ht.Merge(local_ht.get());
  }
  sink.local_hash_tables.clear();
  if (sink.owned_local_hash_tables.size() >= 64) {
    auto& scheduler = TaskScheduler::GetScheduler(context);
    const auto task_count = std::min<idx_t>(4, scheduler.NumberOfThreads());
    if (task_count > 1) {
      ParallelDestroyTask<decltype(sink.owned_local_hash_tables)>::Schedule(
        scheduler, sink.owned_local_hash_tables.begin(),
        sink.owned_local_hash_tables.end(), task_count);
    }
  }
  sink.owned_local_hash_tables.clear();
  ht.Unpartition();

  const auto use_perfect_hash = ht.TryInitializePerfectHashTable();

  Value min;
  Value max;
  if (sink.global_filter_state && ht.Count() > 0) {
    const auto filter_min_max =
      filter_pushdown->FinalizeMinMax(*sink.global_filter_state);
    min = filter_min_max->data[0].GetValue(0);
    max = filter_min_max->data[1].GetValue(0);
    if (!use_perfect_hash) {
      ht.TryInitializeExactProbeFilter(children[0].get().estimated_cardinality,
                                       min, max);
    }
    filter_pushdown->FinalizeFilters(context, *this, *filter_min_max, ht,
                                     !use_perfect_hash, true,
                                     *sink.global_filter_state);
  }
  if (!use_perfect_hash &&
      (!filter_pushdown || filter_pushdown->probe_info.empty())) {
    ht.InitializeProbeFilter(children[0].get().estimated_cardinality, min, max);
  }
  if (ht.ShouldBuildPrefixRangeFilter()) {
    // Finalize merges the build lanes into one retained bitmap per filtered
    // key.
    sink.UpdateInMemoryBuildSize(sink.total_size +
                                 ht.GetPrefixRangeBuildStateSize());
  }
  sink.ScheduleFinalize(pipeline, event);
  sink.finalized = true;
  if (ht.Count() == 0 && EmptyResultIfRHSIsEmpty()) {
    return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
  }
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
//! Structural gate for the compressed-vector probe paths; evaluated once per
//! operator state. Decides whether to allocate ProbeState::dict_state; Probe()
//! dispatches into the fast paths whenever that allocation is present.
static bool CanUseCompressedProbe(
  const HashJoinGlobalSinkState& sink,
  const std::vector<JoinCondition>& conditions) {
  if (sink.external) {
    // external joins re-finalize the HT mid-probe, invalidating the per-id
    // pointer cache
    return false;
  }
  if (conditions.size() != 1) {
    return false;
  }
  if (!conditions[0].IsEquality()) {
    return false;
  }
  if (conditions[0].GetLHS().GetExpressionClass() !=
      ExpressionClass::BOUND_REF) {
    return false;
  }
  if (conditions[0].GetLHS().GetReturnType().InternalType() ==
      PhysicalType::STRUCT) {
    return false;
  }
  return true;
}

class HashJoinOperatorState : public CachingOperatorState {
 public:
  HashJoinOperatorState(ClientContext& context, const PhysicalHashJoin& op_p,
                        HashJoinGlobalSinkState& sink)
    : op(op_p),
      probe_executor(context),
      scan_structure(*sink.hash_table, join_key_state) {}

  const PhysicalHashJoin& op;
  DataChunk lhs_join_keys;
  TupleDataChunkState join_key_state;
  DataChunk lhs_probe_data;
  DataChunk lhs_output_data;

  ExpressionExecutor probe_executor;
  JoinHashTable::ScanStructure scan_structure;

  JoinHashTable::ProbeSpillLocalAppendState spill_state;
  JoinHashTable::ProbeState probe_state;
  //! Chunk to sink data into for external join
  DataChunk spill_chunk;

 public:
  void Finalize(const PhysicalOperator& op,
                ExecutionContext& context) override {
    scan_structure.dictionary_gather_state.Reset();
    context.thread.profiler.Flush(op);
  }

  bool SupportsReuse() const override { return true; }

  void Reset() override {
    ResetCachingState();
    lhs_join_keys.Reset();
    lhs_probe_data.Reset();
    lhs_output_data.Reset();
    scan_structure.Reset();
    spill_state = JoinHashTable::ProbeSpillLocalAppendState();
    TupleDataCollection::InitializeChunkState(join_key_state,
                                              op.condition_types);
    if (spill_chunk.ColumnCount() != 0) {
      spill_chunk.Reset();
    }
    probe_state.Reset();
    if (CanUseCompressedProbe(downCast<HashJoinGlobalSinkState>(*op.sink_state),
                              op.conditions)) {
      probe_state.dict_state =
        std::make_unique<JoinHashTable::ProbeDictionaryState>();
    }
  }
};

std::unique_ptr<OperatorState> PhysicalHashJoin::GetOperatorState(
  ExecutionContext& context) const {
  auto& allocator = BufferAllocator::Get(context.client);
  auto& sink = downCast<HashJoinGlobalSinkState>(*sink_state);
  auto state =
    std::make_unique<HashJoinOperatorState>(context.client, *this, sink);
  state->lhs_join_keys.Initialize(allocator, condition_types);

  // initialize probe data with ALL probe columns (output + predicate)
  if (!lhs_probe_columns.col_types.empty()) {
    state->lhs_probe_data.InitializeEmpty(lhs_probe_columns.col_types);
  }
  if (!lhs_output_columns.col_types.empty()) {
    state->lhs_output_data.InitializeEmpty(lhs_output_columns.col_types);
  }

  for (auto& cond : conditions) {
    state->probe_executor.AddExpression(cond.GetLHS());
  }
  TupleDataCollection::InitializeChunkState(state->join_key_state,
                                            condition_types);

  if (sink.external) {
    state->spill_chunk.Initialize(
      allocator, sink.probe_types,
      std::vector<bool>(sink.probe_types.size(), false));
    sink.InitializeProbeSpill();
  }

  if (CanUseCompressedProbe(sink, conditions)) {
    // non-null dict_state is the enabling signal for the compressed-vector
    // probe paths in Probe()
    state->probe_state.dict_state =
      std::make_unique<JoinHashTable::ProbeDictionaryState>();
  }

  return std::move(state);
}

void PhysicalHashJoin::InitializeOutputChunk(Allocator& allocator,
                                             DataChunk& chunk) const {
  if (join_type == JoinType::RIGHT_SEMI || join_type == JoinType::RIGHT_ANTI) {
    PhysicalOperator::InitializeOutputChunk(allocator, chunk);
    return;
  }
  // the probe-side output columns are always referenced or sliced from the
  // probe input
  std::vector<bool> initialize(types.size(), true);
  for (idx_t i = 0; i < lhs_output_columns.col_idxs.size(); i++) {
    initialize[i] = false;
  }
  chunk.Initialize(allocator, types, initialize);
}

OperatorResultType PhysicalHashJoin::ExecuteInternal(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate, OperatorState& state_p) const {
  auto& state = downCast<HashJoinOperatorState>(state_p);
  auto& sink = downCast<HashJoinGlobalSinkState>(*sink_state);
  D_ASSERT(sink.finalized);
  D_ASSERT(!sink.scanned_data);

  if (sink.hash_table->Count() == 0) {
    if (sink.hash_table->HasUncorrelatedMarkJoin()) {
      state.lhs_join_keys.Reset();
      state.probe_executor.Execute(input, state.lhs_join_keys);
      state.lhs_probe_data.ReferenceColumns(input, lhs_probe_columns.col_idxs);
      sink.hash_table->ConstructMarkJoinResult(state.lhs_join_keys,
                                               state.lhs_probe_data, chunk);
      return OperatorResultType::NEED_MORE_INPUT;
    }
    if (EmptyResultIfRHSIsEmpty()) {
      return OperatorResultType::FINISHED;
    }
    // for empty result, only need output columns (no predicate evaluation)
    state.lhs_output_data.ReferenceColumns(input, lhs_output_columns.col_idxs);
    ConstructEmptyJoinResult(sink.hash_table->join_type,
                             sink.hash_table->has_null, state.lhs_output_data,
                             chunk);
    return OperatorResultType::NEED_MORE_INPUT;
  }

  if (sink.external && !state.initialized) {
    // some initialization for external hash join
    sink.InitializeProbeSpill();
    state.spill_state = sink.probe_spill->RegisterThread();
    state.initialized = true;
  }

  if (state.scan_structure.is_null) {
    // probe the HT, start by resolving the join keys for the left chunk
    state.lhs_join_keys.Reset();
    state.probe_executor.Execute(input, state.lhs_join_keys);

    // perform the actual probe
    if (sink.external) {
      sink.hash_table->ProbeAndSpill(state.scan_structure, state.lhs_join_keys,
                                     state.join_key_state, state.probe_state,
                                     input, *sink.probe_spill,
                                     state.spill_state, state.spill_chunk);
    } else {
      sink.hash_table->Probe(state.scan_structure, state.lhs_join_keys,
                             state.join_key_state, state.probe_state);
    }
  }

  // pass probe data and mapping to Next
  state.lhs_probe_data.ReferenceColumns(input, lhs_probe_columns.col_idxs);
  state.scan_structure.Next(state.lhs_join_keys, state.lhs_probe_data, chunk);

  if (state.scan_structure.PointersExhausted() && chunk.size() == 0) {
    state.scan_structure.is_null = true;
    return OperatorResultType::NEED_MORE_INPUT;
  }
  return OperatorResultType::HAVE_MORE_OUTPUT;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
enum class HashJoinSourceStage : uint8_t {
  INIT,
  BUILD,
  PROBE,
  SCAN_HT,
  DONE,
};

class HashJoinLocalSourceState;

class HashJoinGlobalSourceState : public GlobalSourceState {
 public:
  HashJoinGlobalSourceState(const PhysicalHashJoin& op, ClientContext& context);

  //! Initialize this source state using the info in the sink
  void Initialize(HashJoinGlobalSinkState& sink);
  //! Try to prepare the next stage
  bool TryPrepareNextStage(HashJoinGlobalSinkState& sink);
  //! Prepare the next build/probe/scan_ht stage for external hash join (must
  //! hold lock)
  void PrepareBuild(HashJoinGlobalSinkState& sink);
  void PrepareProbe(HashJoinGlobalSinkState& sink);
  void PrepareScanHT(HashJoinGlobalSinkState& sink);
  //! Assigns a task to a local source state
  bool AssignTask(HashJoinGlobalSinkState& sink,
                  HashJoinLocalSourceState& lstate);

  idx_t MaxThreads() override {
    D_ASSERT(op.sink_state);
    auto& gstate = downCast<HashJoinGlobalSinkState>(*op.sink_state);

    idx_t count;
    if (gstate.probe_spill) {
      count = probe_count;
    } else if (PropagatesBuildSide(op.join_type)) {
      count = gstate.hash_table->Count();
    } else {
      return 0;
    }
    // An in-memory source only scans the build rows for output after probing.
    idx_t chunks_per_thread = gstate.external ? 120 : 32;
    if (gstate.context.config.verify_parallelism) {
      chunks_per_thread = 1;
    }
    return count / (STANDARD_VECTOR_SIZE * chunks_per_thread);
  }

  bool SupportsReuse() const override { return true; }

 public:
  const PhysicalHashJoin& op;

  //! For synchronizing the external hash join
  std::atomic<HashJoinSourceStage> global_stage;

  //! For HT build synchronization
  idx_t build_chunk_idx = DConstants::INVALID_INDEX;
  idx_t build_chunk_count;
  idx_t build_chunk_done;
  idx_t build_chunks_per_thread = DConstants::INVALID_INDEX;

  //! For probe synchronization
  std::atomic<idx_t> probe_chunk_count;
  std::atomic<idx_t> probe_chunk_done;
  //! Last reported progress, also used while partition masks are being updated
  MonotonicProgress external_progress;

  //! To determine the number of threads
  idx_t probe_count;

  //! For full/outer synchronization
  idx_t full_outer_chunk_idx = DConstants::INVALID_INDEX;
  std::atomic<idx_t> full_outer_chunk_count;
  std::atomic<idx_t> full_outer_chunk_done;
  //! Chunks of the full/outer scan that have been scanned, updated while
  //! scanning (for progress)
  std::atomic<idx_t> full_outer_chunk_progress;
  idx_t full_outer_chunks_per_thread = DConstants::INVALID_INDEX;

  std::vector<InterruptState> blocked_tasks;

 private:
  void ResetState(ClientContext& context) {
    global_stage = HashJoinSourceStage::INIT;
    build_chunk_idx = DConstants::INVALID_INDEX;
    build_chunk_count = 0;
    build_chunk_done = 0;
    build_chunks_per_thread = DConstants::INVALID_INDEX;
    probe_chunk_count = 0;
    probe_chunk_done = 0;
    external_progress.Reset();
    probe_count = op.children[0].get().estimated_cardinality;
    full_outer_chunk_idx = DConstants::INVALID_INDEX;
    full_outer_chunk_count = 0;
    full_outer_chunk_done = 0;
    full_outer_chunk_progress = 0;
    full_outer_chunks_per_thread = DConstants::INVALID_INDEX;
    blocked_tasks.clear();
    GlobalSourceState::Reset(context);
  }

 public:
  void Reset(ClientContext& context) override { ResetState(context); }
};

class HashJoinLocalSourceState : public LocalSourceState {
 public:
  HashJoinLocalSourceState(ExecutionContext& context, GlobalSourceState& gstate,
                           const PhysicalHashJoin& op,
                           const HashJoinGlobalSinkState& sink,
                           Allocator& allocator);

  //! Do the work this thread has been assigned
  void ExecuteTask(HashJoinGlobalSinkState& sink,
                   HashJoinGlobalSourceState& gstate, DataChunk& chunk);
  //! Whether this thread has finished the work it has been assigned
  bool TaskFinished() const;
  //! Build, probe and scan for external hash join
  void ExternalBuild(HashJoinGlobalSinkState& sink,
                     HashJoinGlobalSourceState& gstate);
  void ExternalProbe(HashJoinGlobalSinkState& sink,
                     HashJoinGlobalSourceState& gstate, DataChunk& chunk);
  void ExternalScanHT(HashJoinGlobalSinkState& sink,
                      HashJoinGlobalSourceState& gstate, DataChunk& chunk);

 public:
  const PhysicalHashJoin& op;
  //! The stage that this thread was assigned work for
  HashJoinSourceStage local_stage;
  bool empty_ht_probe_in_progress = false;
  //! Vector with pointers here so we don't have to re-initialize
  Vector addresses;

  //! Chunks assigned to this thread for building the pointer table
  idx_t build_chunk_idx_from = DConstants::INVALID_INDEX;
  idx_t build_chunk_idx_to = DConstants::INVALID_INDEX;

  //! Local scan state for probe spill
  ColumnDataConsumerScanState probe_local_scan;
  //! Chunks for holding the scanned probe collection
  DataChunk lhs_probe_chunk;
  DataChunk lhs_join_keys;
  DataChunk lhs_probe_data;
  DataChunk lhs_output_data;
  TupleDataChunkState join_key_state;
  ExpressionExecutor lhs_join_key_executor;

  //! Scan structure for the external probe
  JoinHashTable::ScanStructure scan_structure;
  JoinHashTable::ProbeState probe_state;

  //! Chunks assigned to this thread for a full/outer scan
  idx_t full_outer_chunk_idx_from = DConstants::INVALID_INDEX;
  idx_t full_outer_chunk_idx_to = DConstants::INVALID_INDEX;
  std::unique_ptr<JoinHTScanState> full_outer_scan_state;
  //! Chunks of the current full/outer scan that were added to the global
  //! progress
  idx_t full_outer_chunks_reported = 0;

 private:
  void ResetState() {
    local_stage = HashJoinSourceStage::INIT;
    build_chunk_idx_from = DConstants::INVALID_INDEX;
    build_chunk_idx_to = DConstants::INVALID_INDEX;
    probe_local_scan.allocator = nullptr;
    probe_local_scan.current_chunk_state.handles.clear();
    probe_local_scan.current_chunk_state.properties =
      ColumnDataScanProperties::ALLOW_ZERO_COPY;
    probe_local_scan.chunk_index = DConstants::INVALID_INDEX;
    lhs_probe_chunk.Reset();
    lhs_join_keys.Reset();
    lhs_probe_data.Reset();
    lhs_output_data.Reset();
    TupleDataCollection::InitializeChunkState(join_key_state,
                                              op.condition_types);
    scan_structure.Reset();
    empty_ht_probe_in_progress = false;
    full_outer_chunk_idx_from = DConstants::INVALID_INDEX;
    full_outer_chunk_idx_to = DConstants::INVALID_INDEX;
    full_outer_scan_state.reset();
    full_outer_chunks_reported = 0;
  }

 public:
  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSourceState& gstate_p) override {
    ResetState();
  }
};

std::unique_ptr<GlobalSourceState> PhysicalHashJoin::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<HashJoinGlobalSourceState>(*this, context);
}

std::unique_ptr<LocalSourceState> PhysicalHashJoin::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  return std::make_unique<HashJoinLocalSourceState>(
    context, gstate, *this, downCast<HashJoinGlobalSinkState>(*sink_state),
    BufferAllocator::Get(context.client));
}

HashJoinGlobalSourceState::HashJoinGlobalSourceState(const PhysicalHashJoin& op,
                                                     ClientContext& context)
  : op(op) {
  ResetState(context);
}

void HashJoinGlobalSourceState::Initialize(HashJoinGlobalSinkState& sink) {
  absl::MutexLock guard(lock);
  if (global_stage != HashJoinSourceStage::INIT) {
    // Another thread initialized
    return;
  }

  if (sink.external) {
    sink.InitializeProbeSpill();
    sink.probe_spill->Finalize();
  }

  global_stage = HashJoinSourceStage::PROBE;
  TryPrepareNextStage(sink);
}

bool HashJoinGlobalSourceState::TryPrepareNextStage(
  HashJoinGlobalSinkState& sink) {
  switch (global_stage.load()) {
    case HashJoinSourceStage::BUILD:
      if (build_chunk_done == build_chunk_count) {
        sink.hash_table->GetDataCollection().VerifyEverythingPinned();
        sink.hash_table->finalized = true;
        PrepareProbe(sink);
        return true;
      }
      break;
    case HashJoinSourceStage::PROBE:
      if (probe_chunk_done == probe_chunk_count) {
        if (PropagatesBuildSide(op.join_type)) {
          PrepareScanHT(sink);
        } else {
          PrepareBuild(sink);
        }
        return true;
      }
      break;
    case HashJoinSourceStage::SCAN_HT:
      if (full_outer_chunk_done == full_outer_chunk_count) {
        PrepareBuild(sink);
        return true;
      }
      break;
    default:
      break;
  }
  return false;
}

void HashJoinGlobalSourceState::PrepareBuild(HashJoinGlobalSinkState& sink) {
  D_ASSERT(global_stage != HashJoinSourceStage::BUILD);
  auto& ht = *sink.hash_table;

  // Update remaining size
  sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(
    sink.context, ht.GetRemainingSize() + sink.probe_side_requirement);

  // Try to put the next partitions in the block collection of the HT
  if (!sink.external ||
      !ht.PrepareExternalFinalize(sink.GetMaxExternalHTSize())) {
    global_stage = HashJoinSourceStage::DONE;
    ht.GetStringReferences().Clear();
    sink.temporary_memory_state->SetZero();
    return;
  }

  auto& data_collection = ht.GetDataCollection();
  if (data_collection.Count() == 0 && op.EmptyResultIfRHSIsEmpty()) {
    ht.Reset();
    PrepareBuild(sink);
    return;
  }

  build_chunk_idx = 0;
  build_chunk_count = data_collection.ChunkCount();
  build_chunk_done = 0;

  if (sink.context.config.verify_parallelism) {
    build_chunks_per_thread = 1;
  } else {
    if (KeysAreSkewed(sink)) {
      build_chunks_per_thread =
        build_chunk_count;  // This forces single-threaded building
    } else {
      build_chunks_per_thread =  // Same task size as in HashJoinFinalizeEvent
        std::max<idx_t>(
          std::min(build_chunk_count, HashJoinFinalizeEvent::CHUNKS_PER_TASK),
          1);
    }
  }

  ht.AllocatePointerTable();
  ht.InitializePointerTable(0, ht.capacity);

  global_stage = HashJoinSourceStage::BUILD;
}

void HashJoinGlobalSourceState::PrepareProbe(HashJoinGlobalSinkState& sink) {
  sink.probe_spill->PrepareNextProbe();
  const auto& consumer = *sink.probe_spill->consumer;

  probe_chunk_count = consumer.Count() == 0 ? 0 : consumer.ChunkCount();
  probe_chunk_done = 0;

  global_stage = HashJoinSourceStage::PROBE;
  if (probe_chunk_count == 0) {
    TryPrepareNextStage(sink);
    return;
  }
}

void HashJoinGlobalSourceState::PrepareScanHT(HashJoinGlobalSinkState& sink) {
  D_ASSERT(global_stage != HashJoinSourceStage::SCAN_HT);
  auto& ht = *sink.hash_table;

  auto& data_collection = ht.GetDataCollection();
  full_outer_chunk_idx = 0;
  full_outer_chunk_count = data_collection.ChunkCount();
  full_outer_chunk_done = 0;
  full_outer_chunk_progress = 0;

  full_outer_chunks_per_thread = std::max<idx_t>(
    (full_outer_chunk_count + sink.num_threads - 1) / sink.num_threads, 1);

  global_stage = HashJoinSourceStage::SCAN_HT;
}

bool HashJoinGlobalSourceState::AssignTask(HashJoinGlobalSinkState& sink,
                                           HashJoinLocalSourceState& lstate) {
  D_ASSERT(lstate.TaskFinished());

  std::unique_lock<absl::Mutex> guard(lock);
  switch (global_stage.load()) {
    case HashJoinSourceStage::BUILD:
      if (build_chunk_idx != build_chunk_count) {
        lstate.local_stage = global_stage;
        lstate.build_chunk_idx_from = build_chunk_idx;
        build_chunk_idx = std::min<idx_t>(
          build_chunk_count, build_chunk_idx + build_chunks_per_thread);
        lstate.build_chunk_idx_to = build_chunk_idx;
        return true;
      }
      break;
    case HashJoinSourceStage::PROBE:
      if (sink.probe_spill->consumer &&
          sink.probe_spill->consumer->AssignChunk(lstate.probe_local_scan)) {
        lstate.local_stage = global_stage;
        lstate.empty_ht_probe_in_progress = false;
        return true;
      }
      guard.unlock();
      // Only touch local handles after unlocking: another thread may replace
      // the consumer.
      lstate.probe_local_scan.current_chunk_state.handles.clear();
      return false;
    case HashJoinSourceStage::SCAN_HT:
      if (full_outer_chunk_idx != full_outer_chunk_count) {
        lstate.local_stage = global_stage;
        lstate.full_outer_chunk_idx_from = full_outer_chunk_idx;
        full_outer_chunk_idx =
          std::min<idx_t>(full_outer_chunk_count,
                          full_outer_chunk_idx + full_outer_chunks_per_thread);
        lstate.full_outer_chunk_idx_to = full_outer_chunk_idx;
        return true;
      }
      break;
    case HashJoinSourceStage::DONE:
      break;
    default:
      throw InternalException("Unexpected HashJoinSourceStage in AssignTask!");
  }
  return false;
}

HashJoinLocalSourceState::HashJoinLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate,
  const PhysicalHashJoin& op, const HashJoinGlobalSinkState& sink,
  Allocator& allocator)
  : op(op),
    addresses(LogicalType::POINTER),
    lhs_join_key_executor(sink.context),
    scan_structure(*sink.hash_table, join_key_state) {
  lhs_probe_chunk.Initialize(allocator, sink.probe_types);
  lhs_join_keys.Initialize(allocator, op.condition_types);

  // initialize with PROBE columns (not just output)
  lhs_probe_data.InitializeEmpty(op.lhs_probe_columns.col_types);
  lhs_output_data.InitializeEmpty(op.lhs_output_columns.col_types);

  TupleDataCollection::InitializeChunkState(join_key_state, op.condition_types);

  for (auto& cond : op.conditions) {
    lhs_join_key_executor.AddExpression(cond.GetLHS());
  }
  ResetState();
}

void HashJoinLocalSourceState::ExecuteTask(HashJoinGlobalSinkState& sink,
                                           HashJoinGlobalSourceState& gstate,
                                           DataChunk& chunk) {
  switch (local_stage) {
    case HashJoinSourceStage::BUILD:
      ExternalBuild(sink, gstate);
      break;
    case HashJoinSourceStage::PROBE:
      ExternalProbe(sink, gstate, chunk);
      break;
    case HashJoinSourceStage::SCAN_HT:
      ExternalScanHT(sink, gstate, chunk);
      break;
    default:
      throw InternalException("Unexpected HashJoinSourceStage in ExecuteTask!");
  }
}

bool HashJoinLocalSourceState::TaskFinished() const {
  switch (local_stage) {
    case HashJoinSourceStage::INIT:
    case HashJoinSourceStage::BUILD:
      return true;
    case HashJoinSourceStage::PROBE:
      return scan_structure.is_null && !empty_ht_probe_in_progress;
    case HashJoinSourceStage::SCAN_HT:
      return full_outer_scan_state == nullptr;
    default:
      throw InternalException(
        "Unexpected HashJoinSourceStage in TaskFinished!");
  }
}

void HashJoinLocalSourceState::ExternalBuild(
  HashJoinGlobalSinkState& sink, HashJoinGlobalSourceState& gstate) {
  D_ASSERT(local_stage == HashJoinSourceStage::BUILD);

  auto& ht = *sink.hash_table;
  ht.Finalize(build_chunk_idx_from, build_chunk_idx_to, true);

  absl::MutexLock guard(gstate.lock);
  gstate.build_chunk_done += build_chunk_idx_to - build_chunk_idx_from;
}

void HashJoinLocalSourceState::ExternalProbe(HashJoinGlobalSinkState& sink,
                                             HashJoinGlobalSourceState& gstate,
                                             DataChunk& chunk) {
  D_ASSERT(local_stage == HashJoinSourceStage::PROBE &&
           sink.hash_table->finalized);

  if (!scan_structure.is_null) {
    // still have elements remaining
    scan_structure.Next(lhs_join_keys, lhs_probe_data, chunk);
    if (chunk.size() != 0 || !scan_structure.PointersExhausted()) {
      return;
    }
  }

  if (!scan_structure.is_null || empty_ht_probe_in_progress) {
    scan_structure.is_null = true;
    empty_ht_probe_in_progress = false;
    sink.probe_spill->consumer->FinishChunk(probe_local_scan);
    absl::MutexLock guard(gstate.lock);
    gstate.probe_chunk_done++;
    return;
  }

  // Scan input chunk for next probe
  sink.probe_spill->consumer->ScanChunk(probe_local_scan, lhs_probe_chunk);

  // Get the probe chunk columns/hashes
  lhs_join_keys.Reset();
  lhs_join_key_executor.Execute(lhs_probe_chunk, lhs_join_keys);

  // reference ALL probe columns
  lhs_probe_data.ReferenceColumns(lhs_probe_chunk,
                                  gstate.op.lhs_probe_columns.col_idxs);

  if (sink.hash_table->Count() == 0 &&
      sink.hash_table->HasUncorrelatedMarkJoin()) {
    sink.hash_table->ConstructMarkJoinResult(lhs_join_keys, lhs_probe_data,
                                             chunk);
    empty_ht_probe_in_progress = true;
    return;
  }
  if (sink.hash_table->Count() == 0 && !gstate.op.EmptyResultIfRHSIsEmpty()) {
    // for empty result, only need output columns (no predicate evaluation)
    lhs_output_data.ReferenceColumns(lhs_probe_chunk,
                                     gstate.op.lhs_output_columns.col_idxs);
    gstate.op.ConstructEmptyJoinResult(sink.hash_table->join_type,
                                       sink.hash_table->has_null,
                                       lhs_output_data, chunk);
    empty_ht_probe_in_progress = true;
    return;
  }

  // Perform the probe
  auto precomputed_hashes = &lhs_probe_chunk.data.back();
  sink.hash_table->Probe(scan_structure, lhs_join_keys, join_key_state,
                         probe_state, precomputed_hashes);
  scan_structure.Next(lhs_join_keys, lhs_probe_data, chunk);
}

void HashJoinLocalSourceState::ExternalScanHT(HashJoinGlobalSinkState& sink,
                                              HashJoinGlobalSourceState& gstate,
                                              DataChunk& chunk) {
  D_ASSERT(local_stage == HashJoinSourceStage::SCAN_HT);

  if (!full_outer_scan_state) {
    full_outer_scan_state = std::make_unique<JoinHTScanState>(
      sink.hash_table->GetDataCollection(), full_outer_chunk_idx_from,
      full_outer_chunk_idx_to, sink.hash_table->output_columns.size());
    full_outer_chunks_reported = 0;
  }
  sink.hash_table->ScanFullOuter(*full_outer_scan_state, addresses, chunk);

  auto chunks_scanned = chunk.size() == 0
                          ? full_outer_chunk_idx_to - full_outer_chunk_idx_from
                          : full_outer_scan_state->chunks_done;
  if (chunks_scanned > full_outer_chunks_reported) {
    gstate.full_outer_chunk_progress.fetch_add(
      chunks_scanned - full_outer_chunks_reported, std::memory_order_relaxed);
    full_outer_chunks_reported = chunks_scanned;
  }
  if (chunk.size() == 0) {
    full_outer_scan_state = nullptr;
    absl::MutexLock guard(gstate.lock);
    gstate.full_outer_chunk_done +=
      full_outer_chunk_idx_to - full_outer_chunk_idx_from;
  }
}

SourceResultType PhysicalHashJoin::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& sink = downCast<HashJoinGlobalSinkState>(*sink_state);
  auto& gstate = downCast<HashJoinGlobalSourceState>(input.global_state);
  auto& lstate = downCast<HashJoinLocalSourceState>(input.local_state);
  sink.scanned_data = true;

  if (!sink.external && !PropagatesBuildSide(join_type)) {
    absl::MutexLock guard(gstate.lock);
    if (gstate.global_stage != HashJoinSourceStage::DONE) {
      gstate.global_stage = HashJoinSourceStage::DONE;
      if (sink.preserve_build_for_reuse) {
        sink.scanned_data = false;
      } else {
        sink.hash_table->Reset();
        sink.hash_table->GetStringReferences().Clear();
        sink.temporary_memory_state->SetZero();
      }
    }
    return SourceResultType::FINISHED;
  }

  if (gstate.global_stage == HashJoinSourceStage::INIT) {
    gstate.Initialize(sink);
  }

  // Any call to GetData must produce tuples, otherwise the pipeline executor
  // thinks that we're done Therefore, we loop until we've produced tuples, or
  // until the operator is actually done
  while (gstate.global_stage != HashJoinSourceStage::DONE &&
         chunk.size() == 0) {
    if (!lstate.TaskFinished() || gstate.AssignTask(sink, lstate)) {
      lstate.ExecuteTask(sink, gstate, chunk);
    } else {
      absl::MutexLock guard(gstate.lock);
      if (gstate.TryPrepareNextStage(sink) ||
          gstate.global_stage == HashJoinSourceStage::DONE) {
        gstate.UnblockTasks();
      } else if (!sink.external &&
                 gstate.global_stage == HashJoinSourceStage::SCAN_HT) {
        // Without spilling, scanning the hash table is the last stage and all
        // of its tasks have been assigned, so there is nothing left for this
        // task to do. Do not block until the other tasks finish: this task has
        // already handed probe rows to the sink, which may in turn be waiting
        // for this task (e.g., a partitioned COPY cannot flush until every
        // producer has combined).
        return SourceResultType::FINISHED;
      } else {
        return gstate.BlockSource(input.interrupt_state);
      }
    }
  }

  return chunk.size() == 0 ? SourceResultType::FINISHED
                           : SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData PhysicalHashJoin::GetProgress(ClientContext& context,
                                           GlobalSourceState& gstate_p) const {
  auto& sink = downCast<HashJoinGlobalSinkState>(*sink_state);
  auto& gstate = downCast<HashJoinGlobalSourceState>(gstate_p);

  ProgressData res;

  if (!sink.external) {
    if (PropagatesBuildSide(join_type)) {
      res.done = static_cast<double>(
        gstate.full_outer_chunk_progress.load(std::memory_order_relaxed));
      res.total = static_cast<double>(gstate.full_outer_chunk_count);
      return res;
    }
    res.done = gstate.global_stage == HashJoinSourceStage::DONE ? 1.0 : 0.0;
    res.total = 1.0;
    return res;
  }

  const auto& ht = *sink.hash_table;
  res.total = static_cast<double>(
    RadixPartitioning::NumberOfPartitions(ht.GetRadixBits()));

  // Progress holds the executor lock, which workers may acquire while holding
  // this lock.
  if (!gstate.lock.TryLock()) {
    return gstate.external_progress.Update(res);
  }

  res.done = static_cast<double>(ht.FinishedPartitionCount());

  const auto probe_chunk_done = static_cast<double>(gstate.probe_chunk_done);
  const auto probe_chunk_count = static_cast<double>(gstate.probe_chunk_count);
  if (probe_chunk_count != 0) {
    // Progress of the current round of probing
    auto probe_progress = probe_chunk_done / probe_chunk_count;
    // Weighed by the number of partitions
    probe_progress *= static_cast<double>(ht.CurrentPartitionCount());
    // Add it to the progress
    res.done += probe_progress;
  }
  gstate.lock.Unlock();

  return gstate.external_progress.Update(res);
}

InsertionOrderPreservingMap<std::string> PhysicalHashJoin::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["Join Type"] = magic_enum::enum_name(join_type);

  result["Conditions"] = absl::StrCat(
    absl::StrJoin(
      conditions, "\n",
      [](std::string* out, const JoinCondition& join_condition) {
        absl::StrAppend(
          out, join_condition.GetLHS().GetName().GetIdentifierName(), " ",
          ExpressionTypeToOperator(join_condition.GetComparisonType()), " ",
          join_condition.GetRHS().GetName().GetIdentifierName());
      }),
    predicate && !conditions.empty() ? "\n" : "",
    predicate ? predicate->ToString() : std::string());

  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
