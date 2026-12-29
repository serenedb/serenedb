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

#include "server/execution/join/recursive_cte_key_join.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <span>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/cte/recursive.hpp"
#include "server/execution/cte/recursive_keyed_state.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/operator/comparison_join.hpp"

namespace duckdb {

RecursiveCTEKeyJoinLayout::RecursiveCTEKeyJoinLayout(
  PhysicalRecursiveCTEStateScan& state_scan_p, const PhysicalOperator& probe,
  RecursiveCTEKeyJoinSpec spec)
  : state_scan(state_scan_p),
    join_type(spec.join_type),
    state_on_left(spec.state_on_left),
    left_projection_map(std::move(spec.left_projection_map)),
    right_projection_map(std::move(spec.right_projection_map)),
    condition(std::move(spec.condition)) {
  D_ASSERT(!spec.keys.empty());
  for (auto& key : spec.keys) {
    D_ASSERT(state_key_indices.empty() ||
             state_key_indices.back() < key.state_key_idx);
    D_ASSERT(key.value->GetReturnType() ==
             state_scan.hash_key_types[key.state_key_idx]);
    state_key_indices.push_back(key.state_key_idx);
    key_comparisons.push_back(key.comparison);
    probe_key_types.push_back(key.value->GetReturnType());
    probe_keys.push_back(std::move(key.value));
  }
  state_columns = state_on_left ? left_projection_map : right_projection_map;
  if (condition) {
    const auto probe_width = probe.GetTypes().size();
    ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
      condition,
      [&](BoundReferenceExpression& ref, std::unique_ptr<Expression>&) {
        auto column = absl::c_find(condition_columns, ref.Index());
        if (column == condition_columns.end()) {
          condition_columns.push_back(ref.Index());
          condition_types.push_back(ref.GetReturnType());
          column = condition_columns.end() - 1;
          if (ref.Index() >= probe_width) {
            state_columns.push_back(ref.Index() - probe_width);
          }
        }
        ref.IndexMutable() = column - condition_columns.begin();
      });
  }
  absl::c_sort(state_columns);
  state_columns.erase(std::unique(state_columns.begin(), state_columns.end()),
                      state_columns.end());
}

bool RecursiveCTEKeyJoinLayout::IsPartial() const {
  return state_key_indices.size() < state_scan.distinct_idx.size();
}

PhysicalRecursiveCTEKeyJoin::PhysicalRecursiveCTEKeyJoin(
  PhysicalPlan& physical_plan, LogicalComparisonJoin& op,
  PhysicalOperator& probe, PhysicalRecursiveCTEStateScan& state_scan,
  RecursiveCTEKeyJoinSpec spec)
  : CachingPhysicalOperator(physical_plan,
                            PhysicalOperatorType::RECURSIVE_KEY_JOIN, op.types,
                            op.estimated_cardinality),
    layout(state_scan, probe, std::move(spec)) {
  children.push_back(probe);
}

struct RecursiveCTEKeyJoinResult {
  idx_t match_count;
  OperatorResultType result_type;
};

struct RecursiveCTEKeyJoinHashTableState {
  RecursiveCTEKeyJoinHashTableState(GroupedAggregateHashTable& hash_table_p,
                                    std::shared_ptr<TupleDataLayout> layout_p,
                                    RecursiveCTEStateColumns state_columns_p)
    : hash_table(hash_table_p),
      layout(std::move(layout_p)),
      state_columns(std::move(state_columns_p)) {}

  optional_ptr<const GroupedAggregateHashTable> hash_table;
  std::shared_ptr<TupleDataLayout> layout;
  RecursiveCTEStateColumns state_columns;
  AggregateHTLookupState lookup_state;
  TupleDataChunkState match_chunk_state;
  RowMatcher partial_matcher;
  bool partial_matcher_initialized = false;
};

class RecursiveCTEKeyJoinState : public CachingOperatorState {
 public:
  RecursiveCTEKeyJoinState(ClientContext& context,
                           const PhysicalRecursiveCTEKeyJoin& op)
    : valid_probe_sel(STANDARD_VECTOR_SIZE),
      found_key_sel(STANDARD_VECTOR_SIZE),
      matched_input_sel(STANDARD_VECTOR_SIZE),
      candidate_input_sel(STANDARD_VECTOR_SIZE),
      candidate_match_sel(STANDARD_VECTOR_SIZE),
      accepted_match_sel(STANDARD_VECTOR_SIZE),
      accepted_input_sel(STANDARD_VECTOR_SIZE),
      probe_row_sel(STANDARD_VECTOR_SIZE),
      candidate_addresses(LogicalType::POINTER),
      matched_addresses(LogicalType::POINTER),
      probe_hashes(LogicalType::HASH),
      key_formats(op.Layout().ProbeKeyTypes().size()),
      probe_key_executor(context, op.Layout().ProbeKeys()),
      arena(Allocator::Get(context)),
      row_state(arena) {
    auto& layout = op.Layout();
    auto& allocator = Allocator::Get(context);
    auto& state_scan = layout.StateScan();
    probe_keys.Initialize(allocator, layout.ProbeKeyTypes());
    lookup_keys.Initialize(allocator, layout.ProbeKeyTypes());
    candidate_keys.Initialize(allocator, state_scan.hash_key_types);
    state_keys.Initialize(allocator, state_scan.hash_key_types);
    aggregate_rows.Initialize(allocator, state_scan.aggregate_types);
    state_rows.InitializeEmpty(state_scan.GetTypes());
    if (layout.Condition()) {
      condition_input.Initialize(allocator, layout.ConditionTypes());
      condition_executor =
        std::make_unique<ExpressionExecutor>(context, *layout.Condition());
    }
  }

  OperatorResultType Execute(DataChunk& input, DataChunk& output,
                             const RecursiveCTEKeyJoinLayout& layout,
                             RecursiveCTEKeyedState& recursive_state);

  bool SupportsReuse() const override { return true; }

  void Reset() override {
    ResetCachingState();
    partial_input_initialized = false;
    active_probe = false;
    emits_unmatched = false;
  }

 private:
  template<bool COLLECT_METRICS>
  OperatorResultType ExecuteInternal(DataChunk& input, DataChunk& output,
                                     const RecursiveCTEKeyJoinLayout& layout,
                                     RecursiveCTEKeyedState& recursive_state);
  void BindHashTable(const RecursiveCTEKeyJoinLayout& layout,
                     RecursiveCTEKeyedState& recursive_state);
  RecursiveCTEKeyJoinResult ProbeCompleteKey(
    DataChunk& input, const RecursiveCTEKeyJoinLayout& layout,
    RecursiveCTEKeyedState& recursive_state);
  RecursiveCTEKeyJoinResult ProbePartialKey(
    DataChunk& input, const RecursiveCTEKeyJoinLayout& layout,
    RecursiveCTEKeyedState& recursive_state);
  template<bool COLLECT_METRICS>
  RecursiveCTEKeyJoinResult FindMatches(
    DataChunk& input, const RecursiveCTEKeyJoinLayout& layout,
    RecursiveCTEKeyedState& recursive_state);
  void ExtractProbeKeys(DataChunk& input);
  void GatherStateKeys(GroupedAggregateHashTable& hash_table,
                       idx_t match_count);
  void GatherStateAggregates(RecursiveCTEKeyedState& recursive_state,
                             idx_t match_count);
  idx_t AcceptMatches(DataChunk& input, const RecursiveCTEKeyJoinLayout& layout,
                      idx_t match_count);
  void EmitMatches(DataChunk& input, DataChunk& output,
                   const RecursiveCTEKeyJoinLayout& layout, idx_t match_count);
  void EmitProbeRows(DataChunk& input, DataChunk& output,
                     const RecursiveCTEKeyJoinLayout& layout, bool matched);

 private:
  DataChunk probe_keys;
  DataChunk lookup_keys;
  DataChunk candidate_keys;
  DataChunk state_keys;
  DataChunk aggregate_rows;
  DataChunk state_rows;
  DataChunk condition_input;
  SelectionVector valid_probe_sel;
  optional_ptr<const SelectionVector> valid_probes;
  SelectionVector found_key_sel;
  SelectionVector matched_input_sel;
  SelectionVector candidate_input_sel;
  SelectionVector candidate_match_sel;
  SelectionVector accepted_match_sel;
  SelectionVector accepted_input_sel;
  SelectionVector probe_row_sel;
  Vector candidate_addresses;
  Vector matched_addresses;
  Vector probe_hashes;
  std::vector<UnifiedVectorFormat> key_formats;
  ExpressionExecutor probe_key_executor;
  std::unique_ptr<ExpressionExecutor> condition_executor;
  std::unique_ptr<RecursiveCTEKeyJoinHashTableState> hash_table_state;
  ArenaAllocator arena;
  RowOperationsState row_state;
  std::array<bool, STANDARD_VECTOR_SIZE> is_matched;
  idx_t valid_probe_position = 0;
  idx_t valid_probe_count = 0;
  idx_t current_probe_input = 0;
  idx_t current_entry = DConstants::INVALID_INDEX;
  bool partial_input_initialized = false;
  bool active_probe = false;
  bool drops_matches = false;
  bool emits_unmatched = false;
};

std::unique_ptr<OperatorState> PhysicalRecursiveCTEKeyJoin::GetOperatorState(
  ExecutionContext& context) const {
  return std::make_unique<RecursiveCTEKeyJoinState>(context.client, *this);
}

static idx_t SelectValidProbeKeys(DataChunk& keys,
                                  const RecursiveCTEKeyJoinLayout& layout,
                                  std::span<UnifiedVectorFormat> formats,
                                  SelectionVector& result) {
  const auto& comparisons = layout.KeyComparisons();
  D_ASSERT(keys.ColumnCount() == comparisons.size());
  idx_t nullable_count = 0;
  for (idx_t key_idx = 0; key_idx < keys.ColumnCount(); key_idx++) {
    if (comparisons[key_idx] == ExpressionType::COMPARE_EQUAL) {
      auto& format = formats[nullable_count];
      keys.data[key_idx].ToUnifiedFormat(format);
      nullable_count += format.validity.CanHaveNull();
    }
  }
  if (nullable_count == 0) {
    return keys.size();
  }
  const auto nullable = formats.first(nullable_count);
  idx_t result_count = 0;
  for (idx_t row_idx = 0; row_idx < keys.size(); row_idx++) {
    bool valid = true;
    for (const auto& format : nullable) {
      valid =
        valid && format.validity.RowIsValid(format.sel->get_index(row_idx));
    }
    result.AppendIf(result_count, row_idx, valid);
  }
  return result_count;
}

void RecursiveCTEKeyJoinState::BindHashTable(
  const RecursiveCTEKeyJoinLayout& layout,
  RecursiveCTEKeyedState& recursive_state) {
  auto& hash_table = recursive_state.GetHashTable();
  if (hash_table_state && hash_table_state->hash_table.get() == &hash_table &&
      hash_table_state->layout.get() == &hash_table.GetLayout()) {
    return;
  }
  if (partial_input_initialized) {
    throw InternalException(
      "USING KEY direct probe changed hash tables while producing output");
  }
  hash_table_state = std::make_unique<RecursiveCTEKeyJoinHashTableState>(
    hash_table, hash_table.GetLayoutPtr(),
    recursive_state.FindStateColumns(layout.StateColumns()));
}

RecursiveCTEKeyJoinResult RecursiveCTEKeyJoinState::ProbeCompleteKey(
  DataChunk& input, const RecursiveCTEKeyJoinLayout& layout,
  RecursiveCTEKeyedState& recursive_state) {
  ExtractProbeKeys(input);
  const auto current_probe_count =
    SelectValidProbeKeys(probe_keys, layout, key_formats, valid_probe_sel);
  if (current_probe_count == 0) {
    return {0, OperatorResultType::NEED_MORE_INPUT};
  }

  lookup_keys.Reset();
  if (current_probe_count == input.size()) {
    lookup_keys.Reference(probe_keys);
  } else {
    lookup_keys.Slice(probe_keys, valid_probe_sel, current_probe_count);
  }
  auto& lookup_state = hash_table_state->lookup_state;
  auto& hash_table = recursive_state.GetHashTable();
  const auto match_count =
    hash_table.LookupGroups(lookup_keys, lookup_state, found_key_sel);
  if (recursive_state.GetMetrics().Enabled()) {
    recursive_state.GetMetrics().RecordDirectProbeRows(current_probe_count);
    recursive_state.GetMetrics().RecordDirectProbeMatches(match_count);
  }
  if (match_count == 0) {
    return {0, OperatorResultType::NEED_MORE_INPUT};
  }

  matched_addresses.SetVectorType(VectorType::FLAT_VECTOR);
  auto matched_address_data =
    FlatVector::GetDataMutable<data_ptr_t>(matched_addresses);
  auto lookup_addresses =
    FlatVector::GetData<data_ptr_t>(lookup_state.addresses);
  for (idx_t match_idx = 0; match_idx < match_count; match_idx++) {
    const auto lookup_idx = found_key_sel.get_index_unsafe(match_idx);
    const auto input_idx = current_probe_count == input.size()
                             ? lookup_idx
                             : valid_probe_sel.get_index_unsafe(lookup_idx);
    matched_input_sel.set_index(match_idx, input_idx);
    matched_address_data[match_idx] = lookup_addresses[lookup_idx];
  }
  FlatVector::SetSize(matched_addresses, match_count);
  return {match_count, OperatorResultType::NEED_MORE_INPUT};
}

RecursiveCTEKeyJoinResult RecursiveCTEKeyJoinState::ProbePartialKey(
  DataChunk& input, const RecursiveCTEKeyJoinLayout& layout,
  RecursiveCTEKeyedState& recursive_state) {
  const auto& state_key_indices = layout.StateKeyIndices();
  auto& index = recursive_state.GetPartialKeyIndex(state_key_indices);
  auto& match_chunk_state = hash_table_state->match_chunk_state;
  auto& partial_matcher = hash_table_state->partial_matcher;
  const auto collect_metrics = recursive_state.GetMetrics().Enabled();
  if (!partial_input_initialized) {
    ExtractProbeKeys(input);
    valid_probe_count =
      SelectValidProbeKeys(probe_keys, layout, key_formats, valid_probe_sel);
    if (valid_probe_count == 0) {
      return {0, OperatorResultType::NEED_MORE_INPUT};
    }
    valid_probes = valid_probe_count == input.size()
                     ? FlatVector::IncrementalSelectionVector()
                     : &valid_probe_sel;
    probe_keys.Hash(probe_hashes);
    valid_probe_position = 0;
    active_probe = false;
    partial_input_initialized = true;
    if (collect_metrics) {
      recursive_state.GetMetrics().RecordDirectProbeRows(valid_probe_count);
    }
  }
  if (!hash_table_state->partial_matcher_initialized) {
    const auto& predicates = layout.KeyComparisons();
    std::vector<column_t> columns;
    for (auto key_idx : state_key_indices) {
      columns.push_back(key_idx);
    }
    TupleDataCollection::InitializeChunkState(
      match_chunk_state, layout.StateScan().hash_key_types, columns);
    partial_matcher.Initialize(false,
                               recursive_state.GetHashTable().GetLayout(),
                               predicates, std::move(columns));
    hash_table_state->partial_matcher_initialized = true;
  }

  idx_t chain_visits = 0;
  while (true) {
    idx_t candidate_count = 0;
    candidate_addresses.SetVectorType(VectorType::FLAT_VECTOR);
    auto candidate_address_data =
      FlatVector::GetDataMutable<data_ptr_t>(candidate_addresses);
    const auto hash_data = probe_hashes.Values<hash_t>();
    while (candidate_count < STANDARD_VECTOR_SIZE) {
      if (!active_probe) {
        if (valid_probe_position >= valid_probe_count) {
          break;
        }
        current_probe_input = valid_probes->get_index(valid_probe_position++);
        current_entry =
          index.GetHead(hash_data[current_probe_input].GetValue());
        active_probe = true;
      }
      if (current_entry == DConstants::INVALID_INDEX) {
        active_probe = false;
        continue;
      }
      const auto& entry = index.GetEntry(current_entry);
      current_entry = entry.next;
      if (collect_metrics) {
        chain_visits++;
      }
      if (entry.hash != hash_data[current_probe_input].GetValue()) {
        continue;
      }
      candidate_input_sel.set_index(candidate_count, current_probe_input);
      candidate_address_data[candidate_count++] = entry.address;
    }
    if (active_probe && current_entry == DConstants::INVALID_INDEX) {
      active_probe = false;
    }
    const bool has_more =
      active_probe || valid_probe_position < valid_probe_count;
    if (candidate_count == 0) {
      if (collect_metrics) {
        recursive_state.GetMetrics().RecordPartialProbeChainVisits(
          chain_visits);
      }
      partial_input_initialized = false;
      return {0, OperatorResultType::NEED_MORE_INPUT};
    }
    FlatVector::SetSize(candidate_addresses, candidate_count);
    candidate_keys.Reset();
    for (idx_t partial_idx = 0; partial_idx < state_key_indices.size();
         partial_idx++) {
      const auto state_key_idx = state_key_indices[partial_idx];
      candidate_keys.data[state_key_idx].Slice(
        probe_keys.data[partial_idx], candidate_input_sel, candidate_count);
    }
    candidate_keys.SetChildCardinality(candidate_count);
    TupleDataCollection::ToUnifiedFormat(match_chunk_state, candidate_keys);
    for (idx_t candidate_idx = 0; candidate_idx < candidate_count;
         candidate_idx++) {
      candidate_match_sel.set_index(candidate_idx, candidate_idx);
    }
    idx_t no_match_count = 0;
    const auto match_count = partial_matcher.Match(
      candidate_keys, match_chunk_state.vector_data, candidate_match_sel,
      candidate_count, candidate_addresses, nullptr, no_match_count);
    if (match_count == 0 && has_more) {
      continue;
    }
    if (match_count == 0) {
      if (collect_metrics) {
        recursive_state.GetMetrics().RecordPartialProbeChainVisits(
          chain_visits);
      }
      partial_input_initialized = false;
      return {0, OperatorResultType::NEED_MORE_INPUT};
    }

    matched_addresses.SetVectorType(VectorType::FLAT_VECTOR);
    auto matched_address_data =
      FlatVector::GetDataMutable<data_ptr_t>(matched_addresses);
    for (idx_t match_idx = 0; match_idx < match_count; match_idx++) {
      const auto candidate_idx =
        candidate_match_sel.get_index_unsafe(match_idx);
      matched_input_sel.set_index(
        match_idx, candidate_input_sel.get_index_unsafe(candidate_idx));
      matched_address_data[match_idx] = candidate_address_data[candidate_idx];
    }
    FlatVector::SetSize(matched_addresses, match_count);
    if (collect_metrics) {
      recursive_state.GetMetrics().RecordPartialProbeChainVisits(chain_visits);
      recursive_state.GetMetrics().RecordDirectProbeMatches(match_count);
    }
    if (!has_more) {
      partial_input_initialized = false;
    }
    return {match_count, has_more ? OperatorResultType::HAVE_MORE_OUTPUT
                                  : OperatorResultType::NEED_MORE_INPUT};
  }
}

void RecursiveCTEKeyJoinState::ExtractProbeKeys(DataChunk& input) {
  probe_keys.Reset();
  probe_key_executor.Execute(input, probe_keys);
}

void RecursiveCTEKeyJoinState::GatherStateKeys(
  GroupedAggregateHashTable& hash_table, idx_t match_count) {
  const auto& columns = hash_table_state->state_columns.keys;
  if (columns.empty()) {
    return;
  }
  state_keys.Reset();
  for (const auto& column : columns) {
    auto& keys = state_keys.data[column.source_idx];
    hash_table.GatherGroup(
      hash_table_state->lookup_state, matched_addresses, column.source_idx,
      *FlatVector::IncrementalSelectionVector(), match_count, keys);
    FlatVector::SetSize(keys, match_count);
    state_rows.data[column.output_idx].Reference(keys);
  }
}

void RecursiveCTEKeyJoinState::GatherStateAggregates(
  RecursiveCTEKeyedState& recursive_state, idx_t match_count) {
  const auto& columns = hash_table_state->state_columns.aggregates;
  recursive_state.GatherAggregates(row_state, matched_addresses, columns,
                                   match_count, aggregate_rows);
  for (const auto& column : columns) {
    state_rows.data[column.output_idx].Reference(
      aggregate_rows.data[column.source_idx]);
  }
}

idx_t RecursiveCTEKeyJoinState::AcceptMatches(
  DataChunk& input, const RecursiveCTEKeyJoinLayout& layout,
  idx_t match_count) {
  condition_input.Reset();
  const auto& columns = layout.ConditionColumns();
  const auto probe_width = input.ColumnCount();
  for (idx_t i = 0; i < columns.size(); i++) {
    if (columns[i] < probe_width) {
      condition_input.data[i].Slice(input.data[columns[i]], matched_input_sel,
                                    match_count);
    } else {
      condition_input.data[i].Reference(
        state_rows.data[columns[i] - probe_width]);
    }
  }
  condition_input.SetCardinalityUnsafe(match_count);
  const auto accepted_count =
    condition_executor->SelectExpression(condition_input, accepted_match_sel);
  drops_matches = accepted_count != match_count;
  if (drops_matches) {
    for (idx_t i = 0; i < accepted_count; i++) {
      accepted_input_sel.set_index(i,
                                   matched_input_sel.get_index_unsafe(
                                     accepted_match_sel.get_index_unsafe(i)));
    }
  }
  return accepted_count;
}

template<typename Probe, typename State>
static void EmitColumns(const RecursiveCTEKeyJoinLayout& layout,
                        DataChunk& output, idx_t count, Probe&& emit_probe,
                        State&& emit_state) {
  idx_t output_idx = 0;
  const auto emit = [&](const std::vector<idx_t>& columns, auto&& emit_column) {
    for (auto column : columns) {
      emit_column(output.data[output_idx++], column);
    }
  };
  if (layout.StateOnLeft()) {
    emit(layout.LeftProjectionMap(), emit_state);
    emit(layout.RightProjectionMap(), emit_probe);
  } else {
    emit(layout.LeftProjectionMap(), emit_probe);
    emit(layout.RightProjectionMap(), emit_state);
  }
  D_ASSERT(output_idx == output.ColumnCount());
  output.CheckCardinality(count);
}

void RecursiveCTEKeyJoinState::EmitMatches(
  DataChunk& input, DataChunk& output, const RecursiveCTEKeyJoinLayout& layout,
  idx_t match_count) {
  EmitColumns(
    layout, output, match_count,
    [&](Vector& result, idx_t column) {
      result.Slice(input.data[column],
                   drops_matches ? accepted_input_sel : matched_input_sel,
                   match_count);
    },
    [&](Vector& result, idx_t column) {
      if (drops_matches) {
        result.Slice(state_rows.data[column], accepted_match_sel, match_count);
      } else {
        result.Reference(state_rows.data[column]);
      }
    });
}

void RecursiveCTEKeyJoinState::EmitProbeRows(
  DataChunk& input, DataChunk& output, const RecursiveCTEKeyJoinLayout& layout,
  bool matched) {
  idx_t count = 0;
  for (idx_t row_idx = 0; row_idx < input.size(); row_idx++) {
    probe_row_sel.set_index(count, row_idx);
    count += is_matched[row_idx] == matched;
  }
  if (count == 0) {
    return;
  }
  EmitColumns(
    layout, output, count,
    [&](Vector& result, idx_t column) {
      if (count == input.size()) {
        result.Reference(input.data[column]);
      } else {
        result.Slice(input.data[column], probe_row_sel, count);
      }
    },
    [&](Vector& result, idx_t) {
      ConstantVector::SetNull(result, count_t(count));
    });
}

template<bool COLLECT_METRICS>
RecursiveCTEKeyJoinResult RecursiveCTEKeyJoinState::FindMatches(
  DataChunk& input, const RecursiveCTEKeyJoinLayout& layout,
  RecursiveCTEKeyedState& recursive_state) {
  const auto lookup_start = COLLECT_METRICS
                              ? std::chrono::steady_clock::now()
                              : std::chrono::steady_clock::time_point();
  auto result = layout.IsPartial()
                  ? ProbePartialKey(input, layout, recursive_state)
                  : ProbeCompleteKey(input, layout, recursive_state);
  if constexpr (COLLECT_METRICS) {
    const auto lookup_end = std::chrono::steady_clock::now();
    recursive_state.GetEpochMetrics().RecordDirectProbeLookup(
      NumericCast<idx_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                           lookup_end - lookup_start)
                           .count()));
  }
  if (result.match_count == 0) {
    return result;
  }
  if (!layout.StateColumns().empty()) {
    const auto gather_start = COLLECT_METRICS
                                ? std::chrono::steady_clock::now()
                                : std::chrono::steady_clock::time_point();
    GatherStateKeys(recursive_state.GetHashTable(), result.match_count);
    if constexpr (COLLECT_METRICS) {
      const auto gather_end = std::chrono::steady_clock::now();
      recursive_state.GetEpochMetrics().RecordDirectProbeKeyGather(
        NumericCast<idx_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                             gather_end - gather_start)
                             .count()));
    }
    const auto finalize_start = COLLECT_METRICS
                                  ? std::chrono::steady_clock::now()
                                  : std::chrono::steady_clock::time_point();
    GatherStateAggregates(recursive_state, result.match_count);
    if constexpr (COLLECT_METRICS) {
      if (!layout.StateScan().aggregate_types.empty()) {
        const auto finalize_end = std::chrono::steady_clock::now();
        recursive_state.GetEpochMetrics().RecordDirectProbePayloadFinalize(
          NumericCast<idx_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(finalize_end -
                                                                 finalize_start)
              .count()));
      }
    }
  }
  if (condition_executor) {
    result.match_count = AcceptMatches(input, layout, result.match_count);
  }
  return result;
}

template<bool COLLECT_METRICS>
OperatorResultType RecursiveCTEKeyJoinState::ExecuteInternal(
  DataChunk& input, DataChunk& output, const RecursiveCTEKeyJoinLayout& layout,
  RecursiveCTEKeyedState& recursive_state) {
  if (emits_unmatched) {
    emits_unmatched = false;
    EmitProbeRows(input, output, layout, false);
    return OperatorResultType::NEED_MORE_INPUT;
  }
  const auto join_type = layout.GetJoinType();
  const bool emits_matches =
    join_type == JoinType::INNER || join_type == JoinType::LEFT;
  BindHashTable(layout, recursive_state);
  if (join_type != JoinType::INNER && !partial_input_initialized) {
    std::fill_n(is_matched.begin(), input.size(), false);
  }
  while (true) {
    const auto result =
      FindMatches<COLLECT_METRICS>(input, layout, recursive_state);
    const bool has_more =
      result.result_type == OperatorResultType::HAVE_MORE_OUTPUT;
    if (join_type != JoinType::INNER) {
      const auto& matches =
        drops_matches ? accepted_input_sel : matched_input_sel;
      for (idx_t i = 0; i < result.match_count; i++) {
        is_matched[matches.get_index_unsafe(i)] = true;
      }
    }
    if (emits_matches && result.match_count != 0) {
      EmitMatches(input, output, layout, result.match_count);
      if (has_more || join_type == JoinType::INNER) {
        return result.result_type;
      }
      emits_unmatched =
        absl::c_linear_search(std::span{is_matched}.first(input.size()), false);
      return emits_unmatched ? OperatorResultType::HAVE_MORE_OUTPUT
                             : OperatorResultType::NEED_MORE_INPUT;
    }
    if (!has_more) {
      break;
    }
  }
  if (join_type != JoinType::INNER) {
    EmitProbeRows(input, output, layout, join_type == JoinType::SEMI);
  }
  return OperatorResultType::NEED_MORE_INPUT;
}

OperatorResultType RecursiveCTEKeyJoinState::Execute(
  DataChunk& input, DataChunk& output, const RecursiveCTEKeyJoinLayout& layout,
  RecursiveCTEKeyedState& recursive_state) {
  if (recursive_state.GetMetrics().Enabled()) {
    return ExecuteInternal<true>(input, output, layout, recursive_state);
  }
  return ExecuteInternal<false>(input, output, layout, recursive_state);
}

OperatorResultType PhysicalRecursiveCTEKeyJoin::ExecuteInternal(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate, OperatorState& state_p) const {
  auto& state_scan = layout.StateScan();
  if (!state_scan.recursive_cte || !state_scan.recursive_cte->sink_state) {
    throw InternalException("USING KEY direct probe has no recursive state");
  }
  auto& recursive_state =
    downCast<RecursiveCTEKeyedState>(*state_scan.recursive_cte->sink_state);
  return downCast<RecursiveCTEKeyJoinState>(state_p).Execute(
    input, chunk, layout, recursive_state);
}

std::string PhysicalRecursiveCTEKeyJoin::GetName() const {
  return layout.IsPartial() ? "RECURSIVE_PARTIAL_KEY_JOIN"
                            : "RECURSIVE_KEY_JOIN";
}

InsertionOrderPreservingMap<std::string>
PhysicalRecursiveCTEKeyJoin::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["Join Type"] = magic_enum::enum_name(layout.GetJoinType());
  result["Key Columns"] = absl::StrCat(layout.ProbeKeys().size());
  result["Key Mode"] = layout.IsPartial() ? "PARTIAL" : "COMPLETE";
  if (layout.Condition()) {
    result["Condition"] = layout.Condition()->GetName();
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
