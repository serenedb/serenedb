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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <span>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/buffer.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/cte/recursive_delta.hpp"
#include "server/execution/cte/recursive_keyed_state.hpp"
#include "server/execution/scan/column_data_scan.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

RecursiveCTEKeyedProperties RecursiveCTEKeyedProperties::Derive(
  const PhysicalRecursiveCTE& op) {
  D_ASSERT(op.UsingKey());
  RecursiveCTEKeyedProperties result;
  for (auto& comparison : op.payload_comparisons) {
    if (comparison) {
      result.has_payload_comparisons = true;
      break;
    }
  }
  if (op.UnionAll()) {
    return result;
  }
  result.can_preaggregate = true;
  for (idx_t payload_idx = 0; payload_idx < op.payload_types.size();
       payload_idx++) {
    auto& aggregate =
      downCast<BoundAggregateExpression>(*op.payload_aggregates[payload_idx]);
    if (!aggregate.Function().HasStateCombineCallback() ||
        aggregate.Function().GetOrderDependent() ==
          AggregateOrderDependent::ORDER_DEPENDENT) {
      result.can_preaggregate = false;
      break;
    }
  }
  result.can_reuse_new_group_candidates = op.internal_types == op.GetTypes();
  for (idx_t payload_idx = 0; result.can_reuse_new_group_candidates &&
                              payload_idx < op.payload_types.size();
       payload_idx++) {
    auto& aggregate =
      downCast<BoundAggregateExpression>(*op.payload_aggregates[payload_idx]);
    auto& children = aggregate.GetChildren();
    result.can_reuse_new_group_candidates =
      aggregate.Function().HasSingleValueIdentity() && !children.empty() &&
      children[0]->GetExpressionClass() == ExpressionClass::BOUND_REF &&
      downCast<BoundReferenceExpression>(*children[0]).Index() ==
        op.payload_idx[payload_idx];
  }
  result.can_reuse_changed_group_candidates =
    result.can_reuse_new_group_candidates && op.key_normalizers.empty() &&
    !result.has_payload_comparisons;
  for (auto& key_type : op.hash_key_types) {
    switch (key_type.InternalType()) {
      case PhysicalType::FLOAT:
      case PhysicalType::DOUBLE:
      case PhysicalType::LIST:
      case PhysicalType::STRUCT:
      case PhysicalType::ARRAY:
      case PhysicalType::UNKNOWN:
        result.can_reuse_changed_group_candidates = false;
        break;
      default:
        break;
    }
  }
  for (auto& payload_type : op.payload_types) {
    switch (payload_type.InternalType()) {
      case PhysicalType::LIST:
      case PhysicalType::STRUCT:
      case PhysicalType::ARRAY:
      case PhysicalType::UNKNOWN:
        result.can_reuse_changed_group_candidates = false;
        break;
      default:
        break;
    }
  }
  // Key-only recursion has no payload values to materialize and must not
  // reserve an empty region.
  result.materialize_finalized_values = !op.aggregate_types.empty();
  for (auto& aggregate_type : op.aggregate_types) {
    const auto physical_type = aggregate_type.InternalType();
    if (!TypeIsConstantSize(physical_type) &&
        (physical_type != PhysicalType::VARCHAR || !op.ref_recurring)) {
      result.materialize_finalized_values = false;
      break;
    }
  }
  result.state_projections.resize(op.payload_aggregates.size());
  if (result.materialize_finalized_values) {
    for (idx_t payload_idx = 0; payload_idx < op.payload_aggregates.size();
         payload_idx++) {
      auto& aggregate =
        downCast<BoundAggregateExpression>(*op.payload_aggregates[payload_idx]);
      auto& function = aggregate.Function();
      const auto physical_type = op.aggregate_types[payload_idx].InternalType();
      const auto read = function.GetStateValueRead();
      if (read && TypeIsConstantSize(physical_type) &&
          read->value_width == GetTypeIdSize(physical_type)) {
        result.state_projections[payload_idx] = *read;
      }
    }
  }
  return result;
}

//===--------------------------------------------------------------------===//
// Finalized Values
//===--------------------------------------------------------------------===//
static idx_t FinalizedValueSlotWidth(const LogicalType& type) {
  return GetTypeIdSize(type.InternalType());
}

RecursiveCTEFinalizedValues::RecursiveCTEFinalizedValues(
  ClientContext& context, const PhysicalRecursiveCTE& op)
  : allocator(BufferAllocator::Get(context)) {
  enabled = op.UsingKey() && op.keyed.materialize_finalized_values;
  if (!enabled) {
    return;
  }
  projections = op.keyed.state_projections;
  D_ASSERT(projections.size() == op.aggregate_types.size());
  // One validity byte per materialized aggregate, then the value slots in
  // aggregate order. Projected aggregates read value and validity from their
  // state and occupy no region bytes.
  idx_t materialized_count = 0;
  for (auto& projection : projections) {
    materialized_count += !projection.IsValid() ? 1 : 0;
  }
  idx_t offset = materialized_count;
  idx_t validity_index = 0;
  value_types.reserve(op.aggregate_types.size());
  value_offsets.reserve(op.aggregate_types.size());
  validity_indexes.reserve(op.aggregate_types.size());
  identity_source_columns.reserve(op.aggregate_types.size());
  for (idx_t agg_idx = 0; agg_idx < op.aggregate_types.size(); agg_idx++) {
    auto& aggregate_type = op.aggregate_types[agg_idx];
    identity_source_columns.push_back(value_types.size());
    value_types.push_back(aggregate_type.InternalType());
    if (projections[agg_idx].IsValid()) {
      value_offsets.push_back(DConstants::INVALID_INDEX);
      validity_indexes.push_back(DConstants::INVALID_INDEX);
      continue;
    }
    value_offsets.push_back(offset);
    validity_indexes.push_back(validity_index++);
    offset += FinalizedValueSlotWidth(aggregate_type);
    has_materialized_varchar =
      has_materialized_varchar ||
      aggregate_type.InternalType() == PhysicalType::VARCHAR;
  }
  region_width = materialized_count == 0 ? 0 : offset;
  if (has_materialized_varchar) {
    auto heap_holder = std::make_unique<StringHeapHolder>(allocator);
    string_heap = heap_holder->heap;
    string_arena = std::make_shared<AuxiliaryDataSet>();
    string_arena->data.push_back(std::move(heap_holder));
  }
  // The candidate-reuse paths skip the commit finalization and scatter each
  // aggregate's first input instead. Their eligibility requires a first input
  // of every payload aggregate, and key representatives have one.
  if (op.keyed.can_reuse_new_group_candidates) {
    idx_t child_offset = 0;
    for (auto& payload_aggregate : op.payload_aggregates) {
      auto& children =
        downCast<BoundAggregateExpression>(*payload_aggregate).GetChildren();
      D_ASSERT(!children.empty());
      candidate_source_columns.push_back(child_offset);
      child_offset += children.size();
    }
  }
}

void RecursiveCTEFinalizedValues::BindLayout(const TupleDataLayout& layout) {
  D_ASSERT(enabled && layout.GetTrailingRegionWidth() >= region_width);
  if (region_width > 0) {
    region_offset = layout.GetTrailingRegionOffset();
  }
  auto& aggregates = layout.GetAggregates();
  D_ASSERT(aggregates.size() == value_types.size());
  auto state_offset = layout.GetAggrOffset();
  state_offsets.clear();
  state_offsets.reserve(aggregates.size());
  for (idx_t agg_idx = 0; agg_idx < aggregates.size(); agg_idx++) {
    state_offsets.push_back(state_offset);
    // A projected value and its flags must lie inside the aggregate's state
    D_ASSERT(
      !projections[agg_idx].IsValid() ||
      (projections[agg_idx].value_offset + projections[agg_idx].value_width <=
         aggregates[agg_idx].payload_size &&
       std::max(projections[agg_idx].flag_offsets[0],
                projections[agg_idx].flag_offsets[1]) <
         aggregates[agg_idx].payload_size));
    state_offset += aggregates[agg_idx].payload_size;
  }
}

string_t RecursiveCTEFinalizedValues::CopyStringToArena(string_t value) {
  D_ASSERT(!value.IsInlined());
  string_live_bytes += value.GetSize();
  return string_heap->AddBlob(value.AsView());
}

template<idx_t WIDTH>
static void ScatterFixedSlots(const data_ptr_t* address_data,
                              const SelectionVector& sel, idx_t count,
                              const UnifiedVectorFormat& source_format,
                              idx_t region_offset, idx_t slot_offset,
                              idx_t validity_index) {
  const auto source_data = source_format.data;
  for (idx_t row_idx = 0; row_idx < count; row_idx++) {
    const auto value_idx = sel.get_index(row_idx);
    const auto region = address_data[value_idx] + region_offset;
    const auto source_idx = source_format.sel->get_index(value_idx);
    if (!source_format.validity.RowIsValid(source_idx)) {
      region[validity_index] = 0;
      continue;
    }
    memcpy(region + slot_offset, source_data + source_idx * WIDTH, WIDTH);
    region[validity_index] = 1;
  }
}

void RecursiveCTEFinalizedValues::ScatterColumns(
  const Vector& addresses, const SelectionVector& sel, idx_t count,
  DataChunk& values, const std::vector<idx_t>& source_columns) {
  if (count == 0) {
    return;
  }
  D_ASSERT(addresses.GetVectorType() == VectorType::FLAT_VECTOR);
  auto address_data = FlatVector::GetData<data_ptr_t>(addresses);
  for (idx_t agg_idx = 0; agg_idx < value_types.size(); agg_idx++) {
    if (projections[agg_idx].IsValid()) {
      // The state itself holds this column's finalized value
      continue;
    }
    auto& source = values.data[source_columns[agg_idx]];
    const auto slot_offset = value_offsets[agg_idx];
    const auto validity_index = validity_indexes[agg_idx];
    const auto slot_width = GetTypeIdSize(value_types[agg_idx]);
    UnifiedVectorFormat source_format;
    source.ToUnifiedFormat(source_format);
    if (value_types[agg_idx] == PhysicalType::VARCHAR) {
      const auto source_data = source_format.data;
      for (idx_t row_idx = 0; row_idx < count; row_idx++) {
        const auto value_idx = sel.get_index(row_idx);
        const auto region = address_data[value_idx] + region_offset;
        const auto source_idx = source_format.sel->get_index(value_idx);
        const auto slot_valid = region[validity_index] != 0;
        if (!source_format.validity.RowIsValid(source_idx)) {
          if (slot_valid) {
            // Account for the string bytes this slot stops referencing.
            const auto previous = Load<string_t>(region + slot_offset);
            if (!previous.IsInlined()) {
              const auto previous_size = previous.GetSize();
              string_garbage_bytes += previous_size;
              string_live_bytes -=
                std::min<idx_t>(string_live_bytes, previous_size);
            }
          }
          region[validity_index] = 0;
          continue;
        }
        auto value = reinterpret_cast<const string_t*>(source_data)[source_idx];
        if (slot_valid) {
          const auto previous = Load<string_t>(region + slot_offset);
          // A byte-equal refresh keeps the stored string, so unchanged values
          // near a fixpoint cause no arena growth and no garbage; compaction
          // still migrates these slots like any other.
          if (previous == value) {
            continue;
          }
          if (!previous.IsInlined()) {
            const auto previous_size = previous.GetSize();
            string_garbage_bytes += previous_size;
            string_live_bytes -=
              std::min<idx_t>(string_live_bytes, previous_size);
          }
        }
        if (!value.IsInlined()) {
          value = CopyStringToArena(value);
        }
        Store<string_t>(value, region + slot_offset);
        region[validity_index] = 1;
      }
      continue;
    }
    switch (slot_width) {
      case 1:
        ScatterFixedSlots<1>(address_data, sel, count, source_format,
                             region_offset, slot_offset, validity_index);
        break;
      case 2:
        ScatterFixedSlots<2>(address_data, sel, count, source_format,
                             region_offset, slot_offset, validity_index);
        break;
      case 4:
        ScatterFixedSlots<4>(address_data, sel, count, source_format,
                             region_offset, slot_offset, validity_index);
        break;
      case 8:
        ScatterFixedSlots<8>(address_data, sel, count, source_format,
                             region_offset, slot_offset, validity_index);
        break;
      case 16:
        ScatterFixedSlots<16>(address_data, sel, count, source_format,
                              region_offset, slot_offset, validity_index);
        break;
      default:
        throw InternalException("Unsupported finalized value slot width");
    }
  }
}

void RecursiveCTEFinalizedValues::Scatter(const Vector& addresses,
                                          const SelectionVector& sel,
                                          idx_t count, DataChunk& values) {
  D_ASSERT(enabled && values.ColumnCount() == value_types.size());
  ScatterColumns(addresses, sel, count, values, identity_source_columns);
}

void RecursiveCTEFinalizedValues::ScatterCandidates(const Vector& addresses,
                                                    const SelectionVector& sel,
                                                    idx_t count,
                                                    DataChunk& payload) {
  D_ASSERT(enabled && candidate_source_columns.size() == value_types.size());
  ScatterColumns(addresses, sel, count, payload, candidate_source_columns);
}

template<idx_t WIDTH>
static void GatherFixedSlots(const data_ptr_t* address_data,
                             const SelectionVector& sel, idx_t count,
                             data_ptr_t target_data,
                             ValidityMask& target_validity, idx_t region_offset,
                             idx_t slot_offset, idx_t validity_index) {
  for (idx_t row_idx = 0; row_idx < count; row_idx++) {
    const auto region = address_data[sel.get_index(row_idx)] + region_offset;
    if (region[validity_index] == 0) {
      target_validity.SetInvalid(row_idx);
      continue;
    }
    memcpy(target_data + row_idx * WIDTH, region + slot_offset, WIDTH);
  }
}

template<idx_t WIDTH, idx_t FLAG_COUNT>
static void ProjectStateSlots(const data_ptr_t* address_data,
                              const SelectionVector& sel, idx_t count,
                              data_ptr_t target_data,
                              ValidityMask& target_validity, idx_t state_offset,
                              const AggregateStateValueRead& read) {
  for (idx_t row_idx = 0; row_idx < count; row_idx++) {
    const auto state = address_data[sel.get_index(row_idx)] + state_offset;
    if (!read.Read<WIDTH, FLAG_COUNT>(state, target_data + row_idx * WIDTH)) {
      target_validity.SetInvalid(row_idx);
    }
  }
}

template<idx_t WIDTH>
static void ProjectStateSlotsWidth(const data_ptr_t* address_data,
                                   const SelectionVector& sel, idx_t count,
                                   data_ptr_t target_data,
                                   ValidityMask& target_validity,
                                   idx_t state_offset,
                                   const AggregateStateValueRead& read) {
  switch (read.flag_count) {
    case 0:
      ProjectStateSlots<WIDTH, 0>(address_data, sel, count, target_data,
                                  target_validity, state_offset, read);
      break;
    case 1:
      ProjectStateSlots<WIDTH, 1>(address_data, sel, count, target_data,
                                  target_validity, state_offset, read);
      break;
    case 2:
      ProjectStateSlots<WIDTH, 2>(address_data, sel, count, target_data,
                                  target_validity, state_offset, read);
      break;
    default:
      throw InternalException(
        "Unsupported flag count of a projected state value");
  }
}

void RecursiveCTEFinalizedValues::GatherColumn(const Vector& addresses,
                                               const SelectionVector& sel,
                                               idx_t count, idx_t agg_idx,
                                               Vector& target) {
  D_ASSERT(enabled && agg_idx < value_types.size());
  D_ASSERT(addresses.GetVectorType() == VectorType::FLAT_VECTOR);
  auto address_data = FlatVector::GetData<data_ptr_t>(addresses);
  target.SetVectorType(VectorType::FLAT_VECTOR);
  auto& target_validity = FlatVector::ValidityMutable(target);
  const auto slot_width = GetTypeIdSize(value_types[agg_idx]);
  const auto target_data = FlatVector::GetDataMutable(target);
  if (projections[agg_idx].IsValid()) {
    const auto state_offset = state_offsets[agg_idx];
    auto& projection = projections[agg_idx];
    switch (slot_width) {
      case 1:
        ProjectStateSlotsWidth<1>(address_data, sel, count, target_data,
                                  target_validity, state_offset, projection);
        break;
      case 2:
        ProjectStateSlotsWidth<2>(address_data, sel, count, target_data,
                                  target_validity, state_offset, projection);
        break;
      case 4:
        ProjectStateSlotsWidth<4>(address_data, sel, count, target_data,
                                  target_validity, state_offset, projection);
        break;
      case 8:
        ProjectStateSlotsWidth<8>(address_data, sel, count, target_data,
                                  target_validity, state_offset, projection);
        break;
      case 16:
        ProjectStateSlotsWidth<16>(address_data, sel, count, target_data,
                                   target_validity, state_offset, projection);
        break;
      default:
        throw InternalException("Unsupported projected value width");
    }
    FlatVector::SetSize(target, count);
    return;
  }
  const auto slot_offset = value_offsets[agg_idx];
  const auto validity_index = validity_indexes[agg_idx];
  if (value_types[agg_idx] == PhysicalType::VARCHAR) {
    bool references_arena = false;
    for (idx_t row_idx = 0; row_idx < count; row_idx++) {
      const auto region = address_data[sel.get_index(row_idx)] + region_offset;
      if (region[validity_index] == 0) {
        target_validity.SetInvalid(row_idx);
        continue;
      }
      const auto value = Load<string_t>(region + slot_offset);
      reinterpret_cast<string_t*>(target_data)[row_idx] = value;
      references_arena = references_arena || !value.IsInlined();
    }
    FlatVector::SetSize(target, count);
    // The emitted strings point into the shared heap, so the vector takes a
    // reference that outlives any compaction swap.
    if (references_arena) {
      StringVector::AddAuxiliaryData(
        target, std::make_unique<AuxiliaryDataSetHolder>(string_arena));
    }
    return;
  }
  switch (slot_width) {
    case 1:
      GatherFixedSlots<1>(address_data, sel, count, target_data,
                          target_validity, region_offset, slot_offset,
                          validity_index);
      break;
    case 2:
      GatherFixedSlots<2>(address_data, sel, count, target_data,
                          target_validity, region_offset, slot_offset,
                          validity_index);
      break;
    case 4:
      GatherFixedSlots<4>(address_data, sel, count, target_data,
                          target_validity, region_offset, slot_offset,
                          validity_index);
      break;
    case 8:
      GatherFixedSlots<8>(address_data, sel, count, target_data,
                          target_validity, region_offset, slot_offset,
                          validity_index);
      break;
    case 16:
      GatherFixedSlots<16>(address_data, sel, count, target_data,
                           target_validity, region_offset, slot_offset,
                           validity_index);
      break;
    default:
      throw InternalException("Unsupported finalized value slot width");
  }
  FlatVector::SetSize(target, count);
}

void RecursiveCTEFinalizedValues::Gather(const Vector& addresses,
                                         const SelectionVector& sel,
                                         idx_t count, DataChunk& values) {
  D_ASSERT(values.ColumnCount() == value_types.size());
  for (idx_t agg_idx = 0; agg_idx < value_types.size(); agg_idx++) {
    GatherColumn(addresses, sel, count, agg_idx, values.data[agg_idx]);
  }
  values.CheckCardinality(count);
}

void RecursiveCTEFinalizedValues::MaybeCompact(
  GroupedAggregateHashTable& target) {
  if (!enabled || !has_materialized_varchar ||
      string_garbage_bytes <= string_live_bytes ||
      string_garbage_bytes < 262144) {
    return;
  }
  auto fresh_holder = std::make_unique<StringHeapHolder>(allocator);
  auto& fresh_heap = fresh_holder->heap;
  idx_t live_bytes = 0;
  AggregateHTScanState scan_state;
  // The scan reads the group columns without the trailing hash column.
  auto key_types = target.GetLayout().GetTypes();
  key_types.pop_back();
  DataChunk keys;
  keys.Initialize(Allocator::DefaultAllocator(), key_types);
  target.InitializeScan(scan_state);
  while (target.ScanGroups(scan_state, keys)) {
    const auto row_count = keys.size();
    if (row_count == 0) {
      continue;
    }
    auto row_locations = FlatVector::GetData<data_ptr_t>(
      scan_state.scan_states.chunk_state.row_locations);
    for (idx_t agg_idx = 0; agg_idx < value_types.size(); agg_idx++) {
      if (value_types[agg_idx] != PhysicalType::VARCHAR ||
          projections[agg_idx].IsValid()) {
        continue;
      }
      const auto slot_offset = value_offsets[agg_idx];
      const auto validity_index = validity_indexes[agg_idx];
      for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
        const auto region = row_locations[row_idx] + region_offset;
        if (region[validity_index] == 0) {
          continue;
        }
        auto value = Load<string_t>(region + slot_offset);
        if (value.IsInlined()) {
          continue;
        }
        // Every live slot migrates, including the byte-equal refreshes that
        // kept their old pointer.
        Store<string_t>(fresh_heap.AddBlob(value.AsView()),
                        region + slot_offset);
        live_bytes += value.GetSize();
      }
    }
  }
  string_heap = fresh_holder->heap;
  string_arena = std::make_shared<AuxiliaryDataSet>();
  string_arena->data.push_back(std::move(fresh_holder));
  string_live_bytes = live_bytes;
  string_garbage_bytes = 0;
}

RecursiveCTEKeyedCandidateExtractor::RecursiveCTEKeyedCandidateExtractor(
  ClientContext& context, const PhysicalRecursiveCTE& op)
  : op(op), payload_executor(context) {
  for (auto& payload_aggregate : op.payload_aggregates) {
    D_ASSERT(payload_aggregate->GetExpressionClass() ==
             ExpressionClass::BOUND_AGGREGATE);
    auto& bound_aggregate =
      downCast<BoundAggregateExpression>(*payload_aggregate);
    for (auto& child : bound_aggregate.GetChildren()) {
      payload_executor.AddExpression(*child);
      payload_types.push_back(child->GetReturnType());
    }
  }
  if (!op.key_normalizers.empty()) {
    key_executor = std::make_unique<ExpressionExecutor>(context);
    for (auto& normalizer : op.key_normalizers) {
      key_executor->AddExpression(*normalizer);
    }
    raw_keys.Initialize(Allocator::Get(context), op.distinct_types);
  }
}

void RecursiveCTEKeyedCandidateExtractor::ExtractKeys(DataChunk& source,
                                                      DataChunk& keys) {
  keys.Reset();
  if (!key_executor) {
    for (idx_t key_idx = 0; key_idx < op.distinct_idx.size(); key_idx++) {
      keys.data[key_idx].Reference(source.data[op.distinct_idx[key_idx]]);
    }
    keys.CheckCardinality(source.size());
    return;
  }
  raw_keys.Reset();
  for (idx_t key_idx = 0; key_idx < op.distinct_idx.size(); key_idx++) {
    raw_keys.data[key_idx].Reference(source.data[op.distinct_idx[key_idx]]);
  }
  raw_keys.CheckCardinality(source.size());
  key_executor->Execute(raw_keys, keys);
}

void RecursiveCTEKeyedCandidateExtractor::EvaluatePayload(DataChunk& source,
                                                          DataChunk& payload) {
  if (payload_executor.expressions.empty()) {
    return;
  }
  payload.Reset();
  payload_executor.Execute(source, payload);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
RecursiveCTEKeyedState::RecursiveCTEKeyedState(ClientContext& context,
                                               const PhysicalRecursiveCTE& op)
  : RecursiveCTEState(context, op),
    finalized(context, op),
    extractor(context, op),
    new_group_addresses(LogicalType::POINTER),
    new_groups(STANDARD_VECTOR_SIZE),
    intermediate_table(context, op.internal_types),
    preaggregation_hashes(LogicalType::HASH, nullptr, 0) {
  for (idx_t i = 0; i < op.payload_aggregates.size(); i++) {
    D_ASSERT(op.payload_aggregates[i]->GetExpressionClass() ==
             ExpressionClass::BOUND_AGGREGATE);
    auto& bound_aggr_expr =
      downCast<BoundAggregateExpression>(*op.payload_aggregates[i]);
    payload_aggregate_objects.emplace_back(bound_aggr_expr);
  }

  payload_rows.Initialize(Allocator::Get(context), extractor.PayloadTypes());
  for (auto& comparison : op.payload_comparisons) {
    if (comparison) {
      payload_comparison_executors.push_back(
        std::make_unique<ExpressionExecutor>(context, *comparison));
    } else {
      payload_comparison_executors.push_back(nullptr);
    }
  }

  ht = CreateUsingKeyHashTable(finalized.RegionWidth());
  ht->EnableKeyDirectory();
  if (finalized.Enabled()) {
    finalized.BindLayout(ht->GetLayout());
  }
  if (!op.UnionAll()) {
    key_delta =
      std::make_unique<RecursiveCTEKeyDeltaState>(context, op, finalized);
  }
  for (auto& spec : op.partial_key_index_specs) {
    partial_key_indexes.push_back(std::make_unique<RecursiveCTEPartialKeyIndex>(
      Allocator::Get(context), op.hash_key_types, spec.Indices()));
  }
  if (op.keyed.can_preaggregate) {
    preaggregation_hashes.Initialize();
  }
  distinct_rows.Initialize(Allocator::DefaultAllocator(), op.hash_key_types);
  update_rows.Initialize(Allocator::DefaultAllocator(), op.internal_types);
  source_distinct_rows.Initialize(Allocator::DefaultAllocator(),
                                  op.hash_key_types);
  source_aggregate_rows.Initialize(Allocator::DefaultAllocator(),
                                   op.aggregate_types);
  InitializeIntermediateAppend();
  op.working_table->InitializeAppend(working_append_state);
}

RecursiveCTEKeyedState::~RecursiveCTEKeyedState() {
  LogMetrics(partial_key_indexes);
}

std::unique_ptr<GroupedAggregateHashTable>
RecursiveCTEKeyedState::CreateUsingKeyHashTable(idx_t region_width) const {
  return std::make_unique<GroupedAggregateHashTable>(
    context, BufferAllocator::Get(context), op.hash_key_types,
    op.aggregate_types, payload_aggregate_objects,
    GroupedAggregateHashTable::InitialCapacity(), 0,
    TupleDataValidityType::CAN_HAVE_NULL_VALUES, region_width);
}

const RecursiveCTEPartialKeyIndex& RecursiveCTEKeyedState::GetPartialKeyIndex(
  std::span<const idx_t> key_indices) const {
  for (auto& index : partial_key_indexes) {
    if (absl::c_equal(index->key_indices, key_indices)) {
      return *index;
    }
  }
  throw InternalException("USING KEY partial-key index is missing");
}

void RecursiveCTEKeyedState::AppendOutput(DataChunk& chunk) {
  const auto collect_metrics = metrics.Enabled();
  const auto before_lock = collect_metrics ? TimePoint::Tick() : TimePoint();
  absl::MutexLock guard(intermediate_table_lock);
  const auto after_lock = collect_metrics ? TimePoint::Tick() : TimePoint();
  // USING KEY collects updates without mutating the hash state read by
  // recurring.T in this iteration.
  intermediate_table.Append(intermediate_append_state, chunk);
  if (collect_metrics) {
    const auto after_work = TimePoint::Tick();
    RecordSinkMetrics(
      NumericCast<idx_t>(TimePoint::ElapsedNanos(before_lock, after_lock)),
      NumericCast<idx_t>(TimePoint::ElapsedNanos(after_lock, after_work)),
      chunk.size());
  }
}

void RecursiveCTEKeyedState::CombineOutput(ColumnDataCollection& output) {
  const auto collect_metrics = metrics.Enabled();
  const auto before_lock = collect_metrics ? TimePoint::Tick() : TimePoint();
  absl::MutexLock guard(intermediate_table_lock);
  const auto after_lock = collect_metrics ? TimePoint::Tick() : TimePoint();
  const auto row_count = output.Count();
  intermediate_table.Combine(output);
  // Keyed workers can resume shared appends after publishing local output.
  InitializeIntermediateAppend();
  if (collect_metrics) {
    const auto after_work = TimePoint::Tick();
    RecordSinkMetrics(
      NumericCast<idx_t>(TimePoint::ElapsedNanos(before_lock, after_lock)),
      NumericCast<idx_t>(TimePoint::ElapsedNanos(after_lock, after_work)),
      row_count);
  }
}

void RecursiveCTEKeyedState::RegisterLocalPreaggregation(
  std::unique_ptr<GroupedAggregateHashTable> local_ht, idx_t candidate_rows,
  idx_t classification_work_ns, idx_t preaggregation_work_ns) {
  D_ASSERT(local_ht && candidate_rows > 0 &&
           local_ht->Count() <= candidate_rows);
  const auto group_count = local_ht->Count();
  {
    absl::MutexLock guard(intermediate_table_lock);
    local_preaggregate_candidate_count += candidate_rows;
    local_preaggregates.push_back(std::move(local_ht));
  }
  if (metrics.Enabled()) {
    metrics.RecordHashRows(candidate_rows);
    GetEpochMetrics().RecordLocalKeyPreaggregationClassification(
      classification_work_ns);
    GetEpochMetrics().RecordLocalKeyPreaggregation(candidate_rows, group_count,
                                                   preaggregation_work_ns);
  }
}

void RecursiveCTEKeyedState::AssembleStateRows(DataChunk& keys,
                                               DataChunk& aggregates,
                                               DataChunk& result) const {
  result.Reset();
  for (idx_t key_idx = 0; key_idx < op.distinct_idx.size(); key_idx++) {
    const auto representative_idx = op.key_representative_indices[key_idx];
    auto& source = representative_idx == DConstants::INVALID_INDEX
                     ? keys.data[key_idx]
                     : aggregates.data[representative_idx];
    result.data[op.distinct_idx[key_idx]].Reference(source);
  }
  for (idx_t payload_idx = 0; payload_idx < op.payload_idx.size();
       payload_idx++) {
    result.data[op.payload_idx[payload_idx]].Reference(
      aggregates.data[payload_idx]);
  }
  result.CheckCardinality(keys.size());
}

void RecursiveCTEKeyedState::FinalizeStateRows(RowOperationsState& row_state,
                                               Vector& addresses,
                                               DataChunk& keys,
                                               DataChunk& aggregates,
                                               DataChunk& result) {
  if (finalized.Enabled()) {
    ReadStateRows(addresses, keys, aggregates, result);
    return;
  }
  FinalizeStateRowsFromStates(row_state, addresses, keys, aggregates, result);
}

void RecursiveCTEKeyedState::FinalizeStateRowsFromStates(
  RowOperationsState& row_state, Vector& addresses, DataChunk& keys,
  DataChunk& aggregates, DataChunk& result) {
  FinalizeAggregateRows(row_state, addresses, aggregates, keys.size());
  AssembleStateRows(keys, aggregates, result);
}

void RecursiveCTEKeyedState::ReadStateRows(const Vector& addresses,
                                           DataChunk& keys,
                                           DataChunk& aggregates,
                                           DataChunk& result) {
  aggregates.Reset();
  finalized.Gather(addresses, *FlatVector::IncrementalSelectionVector(),
                   keys.size(), aggregates);
  AssembleStateRows(keys, aggregates, result);
}

RecursiveCTEStateColumns RecursiveCTEKeyedState::FindStateColumns(
  std::span<const idx_t> columns) const {
  RecursiveCTEStateColumns result;
  for (const auto column : columns) {
    const auto payload = absl::c_find(op.payload_idx, column);
    if (payload != op.payload_idx.end()) {
      const auto agg_idx = static_cast<idx_t>(payload - op.payload_idx.begin());
      result.aggregates.push_back({column, agg_idx});
      continue;
    }
    const auto key = absl::c_find(op.distinct_idx, column);
    D_ASSERT(key != op.distinct_idx.end());
    const auto key_idx = static_cast<idx_t>(key - op.distinct_idx.begin());
    const auto representative_idx = op.key_representative_indices[key_idx];
    if (representative_idx == DConstants::INVALID_INDEX) {
      result.keys.push_back({column, key_idx});
    } else {
      result.aggregates.push_back({column, representative_idx});
    }
  }
  return result;
}

void RecursiveCTEKeyedState::GatherAggregates(
  RowOperationsState& row_state, Vector& addresses,
  std::span<const RecursiveCTEStateColumn> columns, idx_t count,
  DataChunk& aggregates) {
  if (columns.empty()) {
    return;
  }
  if (!finalized.Enabled()) {
    FinalizeAggregateRows(row_state, addresses, aggregates, count);
    return;
  }
  aggregates.Reset();
  for (const auto& column : columns) {
    finalized.GatherColumn(addresses, *FlatVector::IncrementalSelectionVector(),
                           count, column.source_idx,
                           aggregates.data[column.source_idx]);
  }
}

void RecursiveCTEKeyedState::FinalizeAggregateRows(
  RowOperationsState& row_state, Vector& addresses, DataChunk& aggregates,
  idx_t count) {
  aggregates.Reset();
  aggregates.SetChildCardinality(count);
  {
    absl::MutexLock guard(ht_finalize_lock);
    RowOperations::FinalizeStates(row_state, *GetHashTable().GetLayoutPtr(),
                                  addresses, aggregates, 0);
  }
}

void RecursiveCTEKeyedState::InitializeIntermediateAppend() {
  intermediate_table.InitializeAppend(intermediate_append_state);
}

enum class RecursiveCTELocalPreaggregationDecision : uint8_t {
  DEFER,
  PREAGGREGATE,
  DIRECT,
};

class RecursiveCTELocalPreaggregationState {
 public:
  RecursiveCTELocalPreaggregationState(ClientContext& context_p,
                                       const PhysicalRecursiveCTE& op_p)
    : context(context_p),
      op(op_p),
      extractor(context, op),
      hashes(LogicalType::HASH) {
    for (auto& payload_aggregate : op.payload_aggregates) {
      auto& bound_aggregate =
        downCast<BoundAggregateExpression>(*payload_aggregate);
      aggregates.emplace_back(bound_aggregate);
    }
    keys.Initialize(Allocator::Get(context), op.hash_key_types);
    payload.Initialize(Allocator::Get(context), extractor.PayloadTypes());
    input.Initialize(Allocator::Get(context), op.internal_types);
  }

  RecursiveCTELocalPreaggregationDecision Classify(
    ColumnDataCollection& candidates) {
    const auto candidate_count = candidates.Count();
    D_ASSERT(candidate_count >= STANDARD_VECTOR_SIZE);
    sampled_candidate_count += candidate_count;
    ColumnDataScanState scan_state;
    candidates.InitializeScan(scan_state);
    while (candidates.Scan(scan_state, input)) {
      extractor.ExtractKeys(input, keys);
      keys.Hash(hashes);
      cardinality.Update(hashes);
    }
    const auto distinct_upper_bound =
      LossyNumericCast<idx_t>((1 + HyperLogLog::GetErrorRate()) *
                              static_cast<double>(cardinality.Count()));
    if (distinct_upper_bound < sampled_candidate_count / 4) {
      return RecursiveCTELocalPreaggregationDecision::PREAGGREGATE;
    }
    // Keep sampling across vector boundaries, but bound the extra hashing for
    // unique streams.
    static constexpr idx_t MAX_SAMPLE_VECTORS = 8;
    const auto sample_size = std::max<idx_t>(STANDARD_VECTOR_SIZE, 16);
    if (sampled_candidate_count >= sample_size * MAX_SAMPLE_VECTORS) {
      return RecursiveCTELocalPreaggregationDecision::DIRECT;
    }
    return RecursiveCTELocalPreaggregationDecision::DEFER;
  }

  void ResetClassification() {
    cardinality = HyperLogLog();
    sampled_candidate_count = 0;
  }

  std::unique_ptr<GroupedAggregateHashTable> Preaggregate(
    ColumnDataCollection& candidates) {
    auto result = std::make_unique<GroupedAggregateHashTable>(
      context, BufferAllocator::Get(context), op.hash_key_types,
      op.aggregate_types, aggregates);
    ColumnDataScanState scan_state;
    candidates.InitializeScan(scan_state);
    while (candidates.Scan(scan_state, input)) {
      extractor.ExtractKeys(input, keys);
      extractor.EvaluatePayload(input, payload);
      result->AddChunk(keys, payload, AggregateType::NON_DISTINCT);
    }
    return result;
  }

 private:
  ClientContext& context;
  const PhysicalRecursiveCTE& op;
  RecursiveCTEKeyedCandidateExtractor extractor;
  std::vector<AggregateObject> aggregates;
  DataChunk keys;
  DataChunk payload;
  DataChunk input;
  Vector hashes;
  HyperLogLog cardinality;
  idx_t sampled_candidate_count = 0;
};

class RecursiveCTEKeyedLocalState : public LocalSinkState {
 public:
  RecursiveCTEKeyedLocalState(ClientContext& context,
                              const PhysicalRecursiveCTE& op)
    : context(context), op(op) {}

  ClientContext& context;
  const PhysicalRecursiveCTE& op;
  std::unique_ptr<ColumnDataCollection> output;
  ColumnDataAppendState append_state;
  idx_t using_key_candidate_count = 0;
  idx_t using_key_classification_work_ns = 0;
  bool buffer_using_key_output = false;
  bool direct_using_key_output = false;
  std::unique_ptr<RecursiveCTELocalPreaggregationState>
    using_key_preaggregation;

  void SinkUsingKeyOutput(DataChunk& chunk, RecursiveCTEKeyedState& gstate) {
    D_ASSERT(!op.UnionAll());
    using_key_candidate_count += chunk.size();
    if (buffer_using_key_output) {
      BufferUsingKeyOutput(chunk);
      return;
    }
    const auto sample_size = std::max<idx_t>(STANDARD_VECTOR_SIZE, 16);
    const auto coalesce_small_chunks =
      chunk.size() < sample_size && (using_key_candidate_count >= sample_size ||
                                     gstate.CurrentInputCount() >= sample_size);
    if (direct_using_key_output || !gstate.CanPreaggregateUsingKey()) {
      if (coalesce_small_chunks) {
        BufferUsingKeyOutput(chunk);
      } else {
        gstate.AppendOutput(chunk);
      }
      return;
    }
    if (using_key_candidate_count <= gstate.CurrentInputCount() &&
        !coalesce_small_chunks) {
      gstate.AppendOutput(chunk);
      return;
    }
    BufferUsingKeyOutput(chunk);
    if (output->Count() < sample_size) {
      return;
    }
    ClassifyBufferedUsingKeyOutput();
    if (!buffer_using_key_output) {
      gstate.CombineOutput(*output);
      output->ResetForReuse();
      output->InitializeAppend(append_state);
    }
  }

  void ClassifyBufferedUsingKeyOutput() {
    D_ASSERT(output && output->Count() >= STANDARD_VECTOR_SIZE &&
             !buffer_using_key_output && !direct_using_key_output);
    if (!using_key_preaggregation) {
      using_key_preaggregation =
        std::make_unique<RecursiveCTELocalPreaggregationState>(context, op);
    }
    const auto classification_start = TimePoint::Tick();
    const auto decision = using_key_preaggregation->Classify(*output);
    const auto classification_end = TimePoint::Tick();
    using_key_classification_work_ns += NumericCast<idx_t>(
      TimePoint::ElapsedNanos(classification_start, classification_end));
    buffer_using_key_output =
      decision == RecursiveCTELocalPreaggregationDecision::PREAGGREGATE;
    direct_using_key_output =
      decision == RecursiveCTELocalPreaggregationDecision::DIRECT;
  }

  void BufferUsingKeyOutput(DataChunk& chunk) {
    D_ASSERT(!op.UnionAll());
    if (!output) {
      output =
        std::make_unique<ColumnDataCollection>(context, op.internal_types);
      output->InitializeAppend(append_state);
    }
    output->Append(append_state, chunk);
  }

  std::unique_ptr<GroupedAggregateHashTable> Preaggregate(
    idx_t& preaggregation_work_ns) {
    D_ASSERT(output && !op.UnionAll());
    D_ASSERT(buffer_using_key_output && using_key_preaggregation);
    const auto preaggregation_start = TimePoint::Tick();
    auto result = using_key_preaggregation->Preaggregate(*output);
    const auto preaggregation_end = TimePoint::Tick();
    preaggregation_work_ns = NumericCast<idx_t>(
      TimePoint::ElapsedNanos(preaggregation_start, preaggregation_end));
    return result;
  }

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate) override {
    using_key_candidate_count = 0;
    using_key_classification_work_ns = 0;
    buffer_using_key_output = false;
    direct_using_key_output = false;
    if (using_key_preaggregation) {
      using_key_preaggregation->ResetClassification();
    }
    if (!output) {
      return;
    }
    output->ResetForReuse();
    output->InitializeAppend(append_state);
  }
};

std::unique_ptr<LocalSinkState> RecursiveCTEKeyedState::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<RecursiveCTEKeyedLocalState>(context.client, op);
}

bool RecursiveCTEKeyedState::ShouldPreaggregateUsingKeyUpdates(
  idx_t candidate_count) {
  D_ASSERT(op.keyed.can_preaggregate &&
           candidate_count >= STANDARD_VECTOR_SIZE);
  if (op.working_table->Count() >= candidate_count) {
    return false;
  }
  HyperLogLog key_cardinality;
  const auto group_limit = candidate_count / 4;
  ColumnDataScanState sample_scan_state;
  intermediate_table.InitializeScan(sample_scan_state);
  while (intermediate_table.Scan(sample_scan_state, update_rows)) {
    extractor.ExtractKeys(update_rows, distinct_rows);
    distinct_rows.Hash(preaggregation_hashes);
    key_cardinality.Update(preaggregation_hashes);
    const auto distinct_upper_bound =
      LossyNumericCast<idx_t>((1 + HyperLogLog::GetErrorRate()) *
                              static_cast<double>(key_cardinality.Count()));
    if (distinct_upper_bound >= group_limit) {
      return false;
    }
  }
  // A second keyed hash table only pays off when the estimated fan-in is
  // substantial.
  return true;
}

template<bool COLLECT_METRICS>
void RecursiveCTEKeyedState::CommitUsingKeyUpdatesInternal() {
  if (!local_preaggregates.empty()) {
    D_ASSERT(!op.UnionAll() && local_preaggregate_candidate_count > 0);
    const auto combine_start =
      COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
    auto epoch_ht = std::move(local_preaggregates[0]);
    for (idx_t local_idx = 1; local_idx < local_preaggregates.size();
         local_idx++) {
      epoch_ht->Combine(*local_preaggregates[local_idx]);
    }
    local_preaggregates.clear();
    auto preaggregated_candidate_count = local_preaggregate_candidate_count;
    local_preaggregate_candidate_count = 0;
    if constexpr (COLLECT_METRICS) {
      const auto combine_end = TimePoint::Tick();
      GetEpochMetrics().RecordKeyPreaggregationCombine(NumericCast<idx_t>(
        TimePoint::ElapsedNanos(combine_start, combine_end)));
    }

    const auto raw_candidate_count = intermediate_table.Count();
    if constexpr (COLLECT_METRICS) {
      GetEpochMetrics().RecordLocalKeyPreaggregationResidual(
        raw_candidate_count);
    }
    bool preaggregate_raw_candidates = false;
    if (raw_candidate_count >= STANDARD_VECTOR_SIZE) {
      const auto classification_start =
        COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
      preaggregate_raw_candidates =
        ShouldPreaggregateUsingKeyUpdates(raw_candidate_count);
      if constexpr (COLLECT_METRICS) {
        const auto classification_end = TimePoint::Tick();
        GetEpochMetrics().RecordKeyPreaggregationClassification(
          NumericCast<idx_t>(
            TimePoint::ElapsedNanos(classification_start, classification_end)));
      }
    }
    if (preaggregate_raw_candidates) {
      auto raw_ht = CreateUsingKeyHashTable();
      const auto preaggregation_work_ns =
        PreaggregateUsingKeyUpdates<COLLECT_METRICS>(*raw_ht);
      if constexpr (COLLECT_METRICS) {
        GetEpochMetrics().RecordKeyPreaggregation(
          raw_candidate_count, raw_ht->Count(), preaggregation_work_ns);
      }
      const auto raw_combine_start =
        COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
      epoch_ht->Combine(*raw_ht);
      if constexpr (COLLECT_METRICS) {
        const auto raw_combine_end = TimePoint::Tick();
        GetEpochMetrics().RecordKeyPreaggregationCombine(NumericCast<idx_t>(
          TimePoint::ElapsedNanos(raw_combine_start, raw_combine_end)));
      }
      preaggregated_candidate_count += raw_candidate_count;
      intermediate_table.ResetForReuse();
      InitializeIntermediateAppend();
    }
    CommitMixedUsingKeyUpdatesInternal<COLLECT_METRICS>(
      std::move(epoch_ht), preaggregated_candidate_count);
    return;
  }
  const auto candidate_count = intermediate_table.Count();
  bool use_preaggregation = false;
  if (op.keyed.can_preaggregate && candidate_count >= STANDARD_VECTOR_SIZE) {
    const auto classification_start =
      COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
    use_preaggregation = ShouldPreaggregateUsingKeyUpdates(candidate_count);
    if constexpr (COLLECT_METRICS) {
      const auto classification_end = TimePoint::Tick();
      GetEpochMetrics().RecordKeyPreaggregationClassification(
        NumericCast<idx_t>(
          TimePoint::ElapsedNanos(classification_start, classification_end)));
    }
  }
  if (use_preaggregation) {
    CommitPreaggregatedUsingKeyUpdatesInternal<COLLECT_METRICS>();
    return;
  }
  const auto delta_candidate_count = op.UnionAll() ? idx_t(0) : candidate_count;
  idx_t delta_work_ns = 0;
  if (!op.UnionAll()) {
    D_ASSERT(key_delta);
    const auto delta_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
    key_delta->Reset();
    if constexpr (COLLECT_METRICS) {
      const auto delta_end = TimePoint::Tick();
      delta_work_ns +=
        NumericCast<idx_t>(TimePoint::ElapsedNanos(delta_start, delta_end));
    }
  }
  ColumnDataScanState update_scan_state;
  intermediate_table.InitializeScan(update_scan_state);
  while (intermediate_table.Scan(update_scan_state, update_rows)) {
    if constexpr (COLLECT_METRICS) {
      metrics.RecordHashRows(update_rows.size());
    }
    const auto hash_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
    idx_t snapshot_work_ns = 0;
    extractor.ExtractKeys(update_rows, distinct_rows);
    extractor.EvaluatePayload(update_rows, payload_rows);
    if (!op.UnionAll()) {
      const auto new_group_count = ht->AddChunk(
        distinct_rows, payload_rows, AggregateType::NON_DISTINCT,
        [&](const Vector& group_addresses, const SelectionVector& new_groups,
            idx_t new_group_count) {
          const auto delta_start =
            COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
          SnapshotUsingKeyDelta(group_addresses, new_groups, new_group_count,
                                update_rows.size());
          if constexpr (COLLECT_METRICS) {
            const auto delta_end = TimePoint::Tick();
            snapshot_work_ns = NumericCast<idx_t>(
              TimePoint::ElapsedNanos(delta_start, delta_end));
            delta_work_ns += snapshot_work_ns;
          }
        });
      if (key_delta->deferred_previous_rows) {
        const auto delta_start =
          COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
        ValidateDeferredUsingKeyCandidateReuse(update_rows);
        if constexpr (COLLECT_METRICS) {
          const auto delta_end = TimePoint::Tick();
          const auto elapsed_ns =
            NumericCast<idx_t>(TimePoint::ElapsedNanos(delta_start, delta_end));
          snapshot_work_ns += elapsed_ns;
          delta_work_ns += elapsed_ns;
        }
      }
      if constexpr (COLLECT_METRICS) {
        const auto hash_end = TimePoint::Tick();
        const auto hash_work_ns =
          NumericCast<idx_t>(TimePoint::ElapsedNanos(hash_start, hash_end));
        D_ASSERT(snapshot_work_ns <= hash_work_ns);
        GetEpochMetrics().RecordKeyedHashCommit(hash_work_ns -
                                                snapshot_work_ns);
      }
      const auto index_start =
        COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
      for (auto& index : partial_key_indexes) {
        index->AddGroups(distinct_rows, new_groups, new_group_addresses,
                         *FlatVector::IncrementalSelectionVector(),
                         new_group_count);
      }
      if constexpr (COLLECT_METRICS) {
        const auto index_end = TimePoint::Tick();
        const auto elapsed_ns =
          NumericCast<idx_t>(TimePoint::ElapsedNanos(index_start, index_end));
        GetEpochMetrics().RecordPartialIndexMaintenance(elapsed_ns);
        metrics.RecordPartialIndexBuild(NumericCast<idx_t>(elapsed_ns / 1000));
      }
      continue;
    }
    if (partial_key_indexes.empty()) {
      ht->AddChunk(distinct_rows, payload_rows, AggregateType::NON_DISTINCT);
      if constexpr (COLLECT_METRICS) {
        const auto hash_end = TimePoint::Tick();
        const auto hash_work_ns =
          NumericCast<idx_t>(TimePoint::ElapsedNanos(hash_start, hash_end));
        D_ASSERT(snapshot_work_ns <= hash_work_ns);
        GetEpochMetrics().RecordKeyedHashCommit(hash_work_ns -
                                                snapshot_work_ns);
      }
      continue;
    }
    const auto new_group_count = ht->AddChunkAndGetNewGroups(
      distinct_rows, payload_rows, AggregateType::NON_DISTINCT,
      new_group_addresses, new_groups);
    if constexpr (COLLECT_METRICS) {
      const auto hash_end = TimePoint::Tick();
      const auto hash_work_ns =
        NumericCast<idx_t>(TimePoint::ElapsedNanos(hash_start, hash_end));
      D_ASSERT(snapshot_work_ns <= hash_work_ns);
      GetEpochMetrics().RecordKeyedHashCommit(hash_work_ns - snapshot_work_ns);
    }
    const auto index_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
    for (auto& index : partial_key_indexes) {
      index->AddGroups(distinct_rows, new_groups, new_group_addresses,
                       *FlatVector::IncrementalSelectionVector(),
                       new_group_count);
    }
    if constexpr (COLLECT_METRICS) {
      const auto index_end = TimePoint::Tick();
      const auto elapsed_ns =
        NumericCast<idx_t>(TimePoint::ElapsedNanos(index_start, index_end));
      GetEpochMetrics().RecordPartialIndexMaintenance(elapsed_ns);
      metrics.RecordPartialIndexBuild(
        NumericCast<idx_t>(TimePoint::ElapsedMicros(index_start, index_end)));
    }
  }
  if (!op.UnionAll()) {
    const auto delta_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
    if (op.keyed.can_reuse_new_group_candidates &&
        key_delta->new_count == delta_candidate_count) {
      op.working_table->Reset();
      op.working_table->Combine(intermediate_table);
      InitializeIntermediateAppend();
    } else if (TryReuseChangedGroupCandidates(delta_candidate_count)) {
      op.working_table->Reset();
      op.working_table->Combine(intermediate_table);
      InitializeIntermediateAppend();
    } else {
      op.working_table->ResetForReuse();
      op.working_table->InitializeAppend(working_append_state);
      FinalizeUsingKeyDelta(false, COLLECT_METRICS);
      intermediate_table.ResetForReuse();
      InitializeIntermediateAppend();
    }
    if constexpr (COLLECT_METRICS) {
      const auto delta_end = TimePoint::Tick();
      delta_work_ns +=
        NumericCast<idx_t>(TimePoint::ElapsedNanos(delta_start, delta_end));
      GetEpochMetrics().RecordKeyDelta(
        delta_candidate_count, key_delta->touched_count, key_delta->new_count,
        key_delta->changed_count, delta_work_ns);
    }
  }
}

template<bool COLLECT_METRICS>
void RecursiveCTEKeyedState::ApplyPreaggregatedUsingKeyUpdates(
  GroupedAggregateHashTable& epoch_ht, idx_t& delta_work_ns) {
  AggregateHTScanState epoch_scan_state;
  epoch_ht.FinishAppend();
  epoch_ht.InitializeScan(epoch_scan_state);
  while (epoch_ht.ScanGroups(epoch_scan_state, distinct_rows)) {
    if (distinct_rows.size() == 0) {
      continue;
    }
    const auto snapshot_start =
      COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
    SnapshotPreaggregatedUsingKeyDeltaGroups(distinct_rows);
    if constexpr (COLLECT_METRICS) {
      const auto snapshot_end = TimePoint::Tick();
      delta_work_ns += NumericCast<idx_t>(
        TimePoint::ElapsedNanos(snapshot_start, snapshot_end));
    }
  }

  const auto combine_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
  ht->Combine(epoch_ht);
  if constexpr (COLLECT_METRICS) {
    const auto combine_end = TimePoint::Tick();
    GetEpochMetrics().RecordKeyPreaggregationCombine(
      NumericCast<idx_t>(TimePoint::ElapsedNanos(combine_start, combine_end)));
  }
}

template<bool COLLECT_METRICS>
void RecursiveCTEKeyedState::CommitMixedUsingKeyUpdatesInternal(
  std::unique_ptr<GroupedAggregateHashTable> epoch_ht,
  idx_t preaggregated_candidate_count) {
  D_ASSERT(!op.UnionAll() && key_delta && epoch_ht &&
           preaggregated_candidate_count > 0);
  auto& delta = *key_delta;
  const auto raw_candidate_count = intermediate_table.Count();
  const auto delta_candidate_count =
    raw_candidate_count + preaggregated_candidate_count;
  idx_t delta_work_ns = 0;
  const auto reset_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
  delta.Reset();
  if constexpr (COLLECT_METRICS) {
    const auto reset_end = TimePoint::Tick();
    delta_work_ns +=
      NumericCast<idx_t>(TimePoint::ElapsedNanos(reset_start, reset_end));
  }

  ColumnDataScanState update_scan_state;
  intermediate_table.InitializeScan(update_scan_state);
  while (intermediate_table.Scan(update_scan_state, update_rows)) {
    if constexpr (COLLECT_METRICS) {
      metrics.RecordHashRows(update_rows.size());
    }
    const auto hash_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
    idx_t snapshot_work_ns = 0;
    extractor.ExtractKeys(update_rows, distinct_rows);
    extractor.EvaluatePayload(update_rows, payload_rows);
    ht->AddChunk(distinct_rows, payload_rows, AggregateType::NON_DISTINCT,
                 [&](const Vector& group_addresses,
                     const SelectionVector& new_groups, idx_t new_group_count) {
                   const auto snapshot_start =
                     COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
                   SnapshotUsingKeyDelta(group_addresses, new_groups,
                                         new_group_count, update_rows.size(),
                                         false);
                   if constexpr (COLLECT_METRICS) {
                     const auto snapshot_end = TimePoint::Tick();
                     snapshot_work_ns = NumericCast<idx_t>(
                       TimePoint::ElapsedNanos(snapshot_start, snapshot_end));
                     delta_work_ns += snapshot_work_ns;
                   }
                 });
    if constexpr (COLLECT_METRICS) {
      const auto hash_end = TimePoint::Tick();
      const auto hash_work_ns =
        NumericCast<idx_t>(TimePoint::ElapsedNanos(hash_start, hash_end));
      D_ASSERT(snapshot_work_ns <= hash_work_ns);
      GetEpochMetrics().RecordKeyedHashCommit(hash_work_ns - snapshot_work_ns);
    }
  }

  ApplyPreaggregatedUsingKeyUpdates<COLLECT_METRICS>(*epoch_ht, delta_work_ns);

  const auto finalize_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
  op.working_table->ResetForReuse();
  op.working_table->InitializeAppend(working_append_state);
  const auto index_work_ns =
    FinalizeUsingKeyDelta(!partial_key_indexes.empty(), COLLECT_METRICS);
  intermediate_table.ResetForReuse();
  InitializeIntermediateAppend();
  if constexpr (COLLECT_METRICS) {
    const auto finalize_end = TimePoint::Tick();
    const auto finalize_work_ns =
      NumericCast<idx_t>(TimePoint::ElapsedNanos(finalize_start, finalize_end));
    D_ASSERT(index_work_ns <= finalize_work_ns);
    delta_work_ns += finalize_work_ns - index_work_ns;
    GetEpochMetrics().RecordKeyDelta(delta_candidate_count, delta.touched_count,
                                     delta.new_count, delta.changed_count,
                                     delta_work_ns);
  }
}

template<bool COLLECT_METRICS>
idx_t RecursiveCTEKeyedState::PreaggregateUsingKeyUpdates(
  GroupedAggregateHashTable& epoch_ht) {
  idx_t preaggregation_work_ns = 0;
  ColumnDataScanState update_scan_state;
  intermediate_table.InitializeScan(update_scan_state);
  while (intermediate_table.Scan(update_scan_state, update_rows)) {
    if constexpr (COLLECT_METRICS) {
      metrics.RecordHashRows(update_rows.size());
    }
    const auto hash_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
    extractor.ExtractKeys(update_rows, distinct_rows);
    extractor.EvaluatePayload(update_rows, payload_rows);
    epoch_ht.AddChunk(distinct_rows, payload_rows, AggregateType::NON_DISTINCT);
    if constexpr (COLLECT_METRICS) {
      const auto hash_end = TimePoint::Tick();
      preaggregation_work_ns +=
        NumericCast<idx_t>(TimePoint::ElapsedNanos(hash_start, hash_end));
    }
  }
  return preaggregation_work_ns;
}

template<bool COLLECT_METRICS>
void RecursiveCTEKeyedState::CommitPreaggregatedUsingKeyUpdatesInternal() {
  D_ASSERT(!op.UnionAll() && key_delta);
  auto& delta = *key_delta;
  const auto delta_candidate_count = intermediate_table.Count();
  idx_t delta_work_ns = 0;
  const auto delta_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
  delta.Reset();
  if constexpr (COLLECT_METRICS) {
    const auto delta_end = TimePoint::Tick();
    delta_work_ns +=
      NumericCast<idx_t>(TimePoint::ElapsedNanos(delta_start, delta_end));
  }

  auto epoch_ht = CreateUsingKeyHashTable();
  const auto preaggregation_work_ns =
    PreaggregateUsingKeyUpdates<COLLECT_METRICS>(*epoch_ht);
  if constexpr (COLLECT_METRICS) {
    GetEpochMetrics().RecordKeyPreaggregation(
      delta_candidate_count, epoch_ht->Count(), preaggregation_work_ns);
  }
  ApplyPreaggregatedUsingKeyUpdates<COLLECT_METRICS>(*epoch_ht, delta_work_ns);

  const auto finalize_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
  op.working_table->ResetForReuse();
  op.working_table->InitializeAppend(working_append_state);
  const auto index_work_ns =
    FinalizeUsingKeyDelta(!partial_key_indexes.empty(), COLLECT_METRICS);
  intermediate_table.ResetForReuse();
  InitializeIntermediateAppend();
  if constexpr (COLLECT_METRICS) {
    const auto finalize_end = TimePoint::Tick();
    const auto finalize_work_ns =
      NumericCast<idx_t>(TimePoint::ElapsedNanos(finalize_start, finalize_end));
    D_ASSERT(index_work_ns <= finalize_work_ns);
    delta_work_ns += finalize_work_ns - index_work_ns;
    GetEpochMetrics().RecordKeyDelta(delta_candidate_count, delta.touched_count,
                                     delta.new_count, delta.changed_count,
                                     delta_work_ns);
  }
}

void RecursiveCTEKeyedState::CommitUsingKeyUpdates() {
  if (metrics.Enabled()) {
    CommitUsingKeyUpdatesInternal<true>();
  } else {
    CommitUsingKeyUpdatesInternal<false>();
  }
  ht->FinishAppend();
  // No readers exist between the commit and the next iteration, so replaced
  // strings can be reclaimed here.
  finalized.MaybeCompact(*ht);
}

SinkResultType RecursiveCTEKeyedState::Sink(ExecutionContext& context,
                                            DataChunk& chunk,
                                            OperatorSinkInput& input) {
  if (op.UnionAll()) {
    AppendOutput(chunk);
    return SinkResultType::NEED_MORE_INPUT;
  }
  auto& lstate = downCast<RecursiveCTEKeyedLocalState>(input.local_state);
  lstate.SinkUsingKeyOutput(chunk, *this);
  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType RecursiveCTEKeyedState::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) {
  if (op.UnionAll()) {
    return SinkCombineResultType::FINISHED;
  }
  auto& lstate = downCast<RecursiveCTEKeyedLocalState>(input.local_state);
  if (!lstate.buffer_using_key_output && !lstate.direct_using_key_output &&
      lstate.output && lstate.output->Count() >= STANDARD_VECTOR_SIZE &&
      lstate.using_key_candidate_count > CurrentInputCount() &&
      CanPreaggregateUsingKey()) {
    lstate.ClassifyBufferedUsingKeyOutput();
  }
  if (!lstate.buffer_using_key_output) {
    if (GetMetrics().Enabled() && lstate.using_key_classification_work_ns > 0) {
      GetEpochMetrics().RecordLocalKeyPreaggregationClassification(
        lstate.using_key_classification_work_ns);
    }
    if (lstate.output && lstate.output->Count() > 0) {
      CombineOutput(*lstate.output);
    }
    return SinkCombineResultType::FINISHED;
  }
  D_ASSERT(lstate.output);
  const auto candidate_count = lstate.output->Count();
  D_ASSERT(candidate_count > 0 && lstate.buffer_using_key_output &&
           CanPreaggregateUsingKey());
  idx_t preaggregation_work_ns = 0;
  auto local_ht = lstate.Preaggregate(preaggregation_work_ns);
  RegisterLocalPreaggregation(std::move(local_ht), candidate_count,
                              lstate.using_key_classification_work_ns,
                              preaggregation_work_ns);
  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
const ColumnDataCollection& RecursiveCTEKeyedState::CurrentInputTable() const {
  D_ASSERT(op.working_table);
  return *op.working_table;
}

idx_t RecursiveCTEKeyedState::RecurringStateRows() const {
  return GetHashTable().Count();
}

idx_t RecursiveCTEKeyedState::RecurringStateChunks() const {
  return (GetHashTable().Count() + STANDARD_VECTOR_SIZE - 1) /
         STANDARD_VECTOR_SIZE;
}

SourceResultType RecursiveCTEKeyedState::GetData(ExecutionContext& context,
                                                 DataChunk& chunk,
                                                 OperatorSourceInput& input) {
  auto& source = downCast<RecursiveCTEGlobalSourceState>(input.global_state);
  return metrics.Enabled() ? GetUsingKeyDataInternal<true>(
                               context, chunk, source, input.interrupt_state)
                           : GetUsingKeyDataInternal<false>(
                               context, chunk, source, input.interrupt_state);
}

template<bool COLLECT_METRICS>
SourceResultType RecursiveCTEKeyedState::GetUsingKeyDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  RecursiveCTEGlobalSourceState& source,
  const InterruptState& interrupt_state) {
  while (true) {
    switch (source_phase) {
      case RecursiveCTEKeyedSourcePhase::PREPARING_ITERATION: {
        idx_t expected_new;
        if (op.UnionAll()) {
          expected_new = intermediate_table.Count();
          op.working_table->Reset();
          op.working_table->Combine(intermediate_table);
          InitializeIntermediateAppend();
        } else {
          expected_new = op.working_table->Count();
          if (expected_new == 0) {
            ht->InitializeScan(ht_scan_state);
            source.StartFinalDrain(ht->Count());
            source_phase = RecursiveCTEKeyedSourcePhase::DRAINING_FINAL_STATE;
            break;
          }
        }

        if (expected_new > 0) {
          const auto desired_capacity =
            GroupedAggregateHashTable::GetCapacityForCount(ht->Count() +
                                                           expected_new);
          if (desired_capacity > ht->Capacity()) {
            ht->Resize(desired_capacity);
          }
        }

        source_phase = RecursiveCTEKeyedSourcePhase::ITERATING;
        break;
      }
      case RecursiveCTEKeyedSourcePhase::ITERATING: {
        if (op.ExecuteRecursivePipelines(context, interrupt_state) ==
            RecursiveEpochResult::BLOCKED) {
          return SourceResultType::BLOCKED;
        }
        const auto next_count = op.UnionAll() ? intermediate_table.Count()
                                              : op.working_table->Count();
        if (next_count == 0) {
          ht->InitializeScan(ht_scan_state);
          source.StartFinalDrain(ht->Count());
          source_phase = RecursiveCTEKeyedSourcePhase::DRAINING_FINAL_STATE;
        } else {
          source_phase = RecursiveCTEKeyedSourcePhase::PREPARING_ITERATION;
        }
        break;
      }
      case RecursiveCTEKeyedSourcePhase::DRAINING_FINAL_STATE: {
        const auto drain_start =
          COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
        while (finalized.Enabled()
                 ? ht->ScanGroups(ht_scan_state, source_distinct_rows)
                 : ht->Scan(ht_scan_state, source_distinct_rows,
                            source_aggregate_rows)) {
          if (source_distinct_rows.size() == 0) {
            continue;
          }
          if (finalized.Enabled()) {
            // The last commit left the finalized values current, so the drain
            // is a plain read.
            ReadStateRows(ht_scan_state.scan_states.chunk_state.row_locations,
                          source_distinct_rows, source_aggregate_rows, chunk);
          } else {
            AssembleStateRows(source_distinct_rows, source_aggregate_rows,
                              chunk);
          }
          source.AddEmittedRows(chunk.size());
          if constexpr (COLLECT_METRICS) {
            metrics.RecordFinalStateRows(chunk.size());
            const auto drain_end = TimePoint::Tick();
            GetEpochMetrics().RecordFinalStateDrain(NumericCast<idx_t>(
              TimePoint::ElapsedNanos(drain_start, drain_end)));
          }
          return SourceResultType::HAVE_MORE_OUTPUT;
        }
        if constexpr (COLLECT_METRICS) {
          const auto drain_end = TimePoint::Tick();
          GetEpochMetrics().RecordFinalStateDrain(NumericCast<idx_t>(
            TimePoint::ElapsedNanos(drain_start, drain_end)));
        }
        source_phase = RecursiveCTEKeyedSourcePhase::FINISHED;
        source.Finish();
        break;
      }
      case RecursiveCTEKeyedSourcePhase::FINISHED:
        return SourceResultType::FINISHED;
      default:
        throw InternalException("Unsupported recursive CTE key source phase");
    }
  }
}

//===--------------------------------------------------------------------===//
// State Scan
//===--------------------------------------------------------------------===//
class RecursiveCTEStateScanGlobalState : public GlobalSourceState {
 public:
  bool initialized = false;
  absl::Mutex lock;
  AggregateHTScanState scan_state;
  //! The number of groups in the hash table and the number of groups scanned
  //! (for progress)
  std::atomic<idx_t> total_groups{0};
  std::atomic<idx_t> scanned_groups{0};
};

class RecursiveCTEStateScanLocalState : public LocalSourceState {
 public:
  RecursiveCTEStateScanLocalState(ClientContext& context,
                                  const PhysicalRecursiveCTE& op)
    : scan_addresses(LogicalType::POINTER),
      found_groups(STANDARD_VECTOR_SIZE),
      arena(Allocator::Get(context)),
      row_state(arena) {
    distinct_rows.Initialize(Allocator::Get(context), op.hash_key_types);
    aggregate_rows.Initialize(Allocator::Get(context), op.aggregate_types);
  }

  DataChunk distinct_rows;
  DataChunk aggregate_rows;
  //! Row addresses of the scanned groups, copied out of the shared scan state
  //! under its lock
  Vector scan_addresses;
  AggregateHTLookupState lookup_state;
  SelectionVector found_groups;
  ArenaAllocator arena;
  RowOperationsState row_state;
};

PhysicalRecursiveCTEStateScan::PhysicalRecursiveCTEStateScan(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  idx_t estimated_cardinality, TableIndex cte_index)
  : PhysicalColumnDataScan(physical_plan, std::move(types),
                           PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN,
                           estimated_cardinality, cte_index) {}

std::unique_ptr<GlobalSourceState>
PhysicalRecursiveCTEStateScan::GetGlobalSourceState(
  ClientContext& context) const {
  return GetGlobalSourceState(context,
                              OperatorPartitionInfo::NoPartitionInfo());
}

std::unique_ptr<GlobalSourceState>
PhysicalRecursiveCTEStateScan::GetGlobalSourceState(
  ClientContext& context, const OperatorPartitionInfo& partition_info) const {
  (void)partition_info;
  return std::make_unique<RecursiveCTEStateScanGlobalState>();
}

std::unique_ptr<LocalSourceState>
PhysicalRecursiveCTEStateScan::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  if (!recursive_cte) {
    throw InternalException(
      "USING KEY state scan is not linked to its recursive CTE");
  }
  return std::make_unique<RecursiveCTEStateScanLocalState>(context.client,
                                                           *recursive_cte);
}

SourceResultType PhysicalRecursiveCTEStateScan::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  if (!recursive_cte || !recursive_cte->sink_state) {
    throw InternalException("USING KEY state scan has no recursive state");
  }
  auto& recursive_state =
    downCast<RecursiveCTEKeyedState>(*recursive_cte->sink_state);
  if (!recursive_state.GetMetrics().Enabled()) {
    return GetDataFromState(chunk, input, recursive_state);
  }
  const auto scan_start = TimePoint::Tick();
  const auto result = GetDataFromState(chunk, input, recursive_state);
  const auto scan_end = TimePoint::Tick();
  recursive_state.GetEpochMetrics().RecordRecurringScan(
    NumericCast<idx_t>(TimePoint::ElapsedNanos(scan_start, scan_end)));
  return result;
}

SourceResultType PhysicalRecursiveCTEStateScan::GetDataFromState(
  DataChunk& chunk, OperatorSourceInput& input,
  RecursiveCTEKeyedState& recursive_state) const {
  auto& gstate = downCast<RecursiveCTEStateScanGlobalState>(input.global_state);
  auto& lstate = downCast<RecursiveCTEStateScanLocalState>(input.local_state);
  const auto read_finalized = recursive_state.UsesFinalizedValues();
  while (true) {
    {
      absl::MutexLock guard(gstate.lock);
      if (!gstate.initialized) {
        recursive_state.GetHashTable().InitializeScan(gstate.scan_state);
        gstate.total_groups = recursive_state.GetHashTable().Count();
        gstate.initialized = true;
      }
      if (!recursive_state.GetHashTable().ScanGroups(gstate.scan_state,
                                                     lstate.distinct_rows)) {
        return SourceResultType::FINISHED;
      }
      gstate.scanned_groups.fetch_add(lstate.distinct_rows.size(),
                                      std::memory_order_relaxed);
      if (read_finalized && lstate.distinct_rows.size() > 0) {
        // The shared scan state owns the row addresses, so copy them out while
        // still under the lock.
        auto& row_locations =
          gstate.scan_state.scan_states.chunk_state.row_locations;
        lstate.scan_addresses.SetVectorType(VectorType::FLAT_VECTOR);
        memcpy(
          data_ptr_cast(
            FlatVector::GetDataMutable<data_ptr_t>(lstate.scan_addresses)),
          const_data_ptr_cast(FlatVector::GetData<data_ptr_t>(row_locations)),
          lstate.distinct_rows.size() * sizeof(data_ptr_t));
      }
    }
    if (lstate.distinct_rows.size() == 0) {
      continue;
    }
    if (read_finalized) {
      recursive_state.ReadStateRows(lstate.scan_addresses, lstate.distinct_rows,
                                    lstate.aggregate_rows, chunk);
      if (recursive_state.GetMetrics().Enabled()) {
        recursive_state.GetMetrics().RecordRecurringScanRows(chunk.size());
      }
      return SourceResultType::HAVE_MORE_OUTPUT;
    }
    const auto group_count = lstate.distinct_rows.size();
    const auto found_count = recursive_state.GetHashTable().LookupGroups(
      lstate.distinct_rows, lstate.lookup_state, lstate.found_groups);
    if (found_count != group_count) {
      throw InternalException(
        "USING KEY state scan could not find %d of %d frozen groups",
        group_count - found_count, group_count);
    }
    recursive_state.FinalizeStateRows(
      lstate.row_state, lstate.lookup_state.addresses, lstate.distinct_rows,
      lstate.aggregate_rows, chunk);
    if (recursive_state.GetMetrics().Enabled()) {
      recursive_state.GetMetrics().RecordRecurringScanRows(chunk.size());
    }
    return SourceResultType::HAVE_MORE_OUTPUT;
  }
}

ProgressData PhysicalRecursiveCTEStateScan::GetProgress(
  ClientContext& context, GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<RecursiveCTEStateScanGlobalState>(gstate_p);
  idx_t total_groups = gstate.total_groups;
  ProgressData progress;
  progress.total = static_cast<double>(std::max<idx_t>(total_groups, 1));
  progress.done =
    static_cast<double>(std::min<idx_t>(gstate.scanned_groups, total_groups));
  return progress;
}

InsertionOrderPreservingMap<std::string>
PhysicalRecursiveCTEStateScan::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["CTE Index"] = absl::StrCat(cte_index.index);
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
