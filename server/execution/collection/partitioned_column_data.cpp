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

#include "server/execution/collection/partitioned_column_data.hpp"

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/formats/multi_file/hive_partitioning.hpp"

namespace duckdb {

PartitionedColumnData::PartitionedColumnData(PartitionedColumnDataType type_p,
                                             ClientContext& context_p,
                                             std::vector<LogicalType> types_p)
  : type(type_p),
    context(context_p),
    types(std::move(types_p)),
    allocators(std::make_shared<PartitionColumnDataAllocators>()) {}

PartitionedColumnData::PartitionedColumnData(const PartitionedColumnData& other)
  : type(other.type),
    context(other.context),
    types(other.types),
    allocators(other.allocators) {}

std::unique_ptr<PartitionedColumnData> PartitionedColumnData::CreateShared() {
  switch (type) {
    case PartitionedColumnDataType::RADIX:
      return std::make_unique<RadixPartitionedColumnData>(
        downCast<RadixPartitionedColumnData>(*this));
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("CreateShared for this type of PartitionedColumnData"));
  }
}

PartitionedColumnData::~PartitionedColumnData() = default;

void PartitionedColumnData::InitializeAppendState(
  PartitionedColumnDataAppendState& state) const {
  state.partition_sel.Initialize();
  state.slice_chunk.Initialize(BufferAllocator::Get(context), types);
  InitializeAppendStateInternal(state);
}

bool PartitionedColumnData::UseFixedSizeMap() const {
  return MaxPartitionIndex() < PartitionedColumnDataAppendState::MAP_THRESHOLD;
}

std::unique_ptr<DataChunk> PartitionedColumnData::CreatePartitionBuffer()
  const {
  auto result = std::make_unique<DataChunk>();
  result->Initialize(BufferAllocator::Get(context), types, BufferSize());
  return result;
}

void PartitionedColumnData::Append(PartitionedColumnDataAppendState& state,
                                   DataChunk& input) {
  // Compute partition indices and store them in state.partition_indices
  ComputePartitionIndices(state, input);

  // Build the selection vector for the partitions
  BuildPartitionSel(state, input.size());

  // Early out: check if everything belongs to a single partition
  const auto partition_index =
    state.GetPartitionIndexIfSinglePartition(UseFixedSizeMap());
  if (partition_index.IsValid()) {
    auto& partition = *partitions[partition_index.GetIndex()];
    auto& partition_append_state =
      *state.partition_append_states[partition_index.GetIndex()];
    partition.Append(partition_append_state, input);
    return;
  }

  if (UseFixedSizeMap()) {
    AppendInternal<true>(state, input);
  } else {
    AppendInternal<false>(state, input);
  }
}

void PartitionedColumnData::BuildPartitionSel(
  PartitionedColumnDataAppendState& state, const idx_t append_count) const {
  if (UseFixedSizeMap()) {
    BuildPartitionSel<true>(state, append_count);
  } else {
    BuildPartitionSel<false>(state, append_count);
  }
}

template<bool fixed>
void PartitionedColumnData::BuildPartitionSel(
  PartitionedColumnDataAppendState& state, const idx_t append_count) {
  using GETTER = TemplatedMapGetter<list_entry_t, fixed>;
  auto& partition_entries = state.GetMap<fixed>();
  partition_entries.clear();
  switch (state.partition_indices.GetVectorType()) {
    case VectorType::FLAT_VECTOR: {
      const auto partition_indices =
        FlatVector::GetData<idx_t>(state.partition_indices);
      for (idx_t i = 0; i < append_count; i++) {
        const auto& partition_index = partition_indices[i];
        auto partition_entry = partition_entries.find(partition_index);
        if (partition_entry == partition_entries.end()) {
          partition_entries[partition_index] = list_entry_t(0, 1);
        } else {
          GETTER::GetValue(partition_entry).length++;
        }
      }
      break;
    }
    case VectorType::CONSTANT_VECTOR:
      partition_entries[*ConstantVector::GetData<idx_t>(
        state.partition_indices)] = list_entry_t(0, append_count);
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unexpected VectorType in PartitionedTupleData::Append"));
  }

  // Early out: check if everything belongs to a single partition
  if (partition_entries.size() == 1) {
    return;
  }

  // Compute offsets from the counts
  idx_t offset = 0;
  for (auto it = partition_entries.begin(); it != partition_entries.end();
       ++it) {
    auto& partition_entry = GETTER::GetValue(it);
    partition_entry.offset = offset;
    offset += partition_entry.length;
  }

  // Now initialize a single selection vector that acts as a selection vector
  // for every partition
  D_ASSERT(state.partition_indices.GetVectorType() == VectorType::FLAT_VECTOR);
  const auto partition_indices =
    FlatVector::GetData<idx_t>(state.partition_indices);
  auto& partition_sel = state.partition_sel;
  for (idx_t i = 0; i < append_count; i++) {
    const auto& partition_index = partition_indices[i];
    auto& partition_offset = partition_entries[partition_index].offset;
    partition_sel[partition_offset++] = UnsafeNumericCast<sel_t>(i);
  }
}

template<bool fixed>
void PartitionedColumnData::AppendInternal(
  PartitionedColumnDataAppendState& state, DataChunk& input) {
  using GETTER = TemplatedMapGetter<list_entry_t, fixed>;
  const auto& partition_entries = state.GetMap<fixed>();

  // Loop through the partitions to append the new data to the partition
  // buffers, and flush the buffers if necessary
  SelectionVector partition_sel;
  for (auto it = partition_entries.begin(); it != partition_entries.end();
       ++it) {
    const auto& partition_index = GETTER::GetKey(it);

    // Partition, buffer, and append state for this partition index
    auto& partition = *partitions[partition_index];
    auto& partition_buffer = *state.partition_buffers[partition_index];
    auto& partition_append_state =
      *state.partition_append_states[partition_index];

    // Length and offset into the selection vector for this chunk, for this
    // partition
    const auto& partition_entry = GETTER::GetValue(it);
    const auto& partition_length = partition_entry.length;
    const auto partition_offset = partition_entry.offset - partition_length;

    // Create a selection vector for this partition using the offset into the
    // single selection vector
    partition_sel.Initialize(state.partition_sel.data() + partition_offset,
                             state.partition_sel.Capacity() - partition_offset);

    if (partition_length >= HalfBufferSize()) {
      // Slice the input chunk using the selection vector
      state.slice_chunk.Reset();
      state.slice_chunk.Slice(input, partition_sel, partition_length);

      // Append it to the partition directly
      partition.Append(partition_append_state, state.slice_chunk);
    } else {
      // Append the input chunk to the partition buffer using the selection
      // vector
      partition_buffer.Append(input, partition_sel, partition_length);

      if (partition_buffer.size() >= HalfBufferSize()) {
        // Next batch won't fit in the buffer, flush it to the partition
        partition.Append(partition_append_state, partition_buffer);
        partition_buffer.Reset();
      }
    }
  }
}

void PartitionedColumnData::FlushAppendState(
  PartitionedColumnDataAppendState& state) {
  for (idx_t i = 0; i < state.partition_buffers.size(); i++) {
    if (!state.partition_buffers[i]) {
      continue;
    }
    auto& partition_buffer = *state.partition_buffers[i];
    if (partition_buffer.size() > 0) {
      partitions[i]->Append(partition_buffer);
      partition_buffer.Reset();
    }
  }
}

void PartitionedColumnData::Combine(PartitionedColumnData& other) {
  // Now combine the state's partitions into this
  absl::MutexLock guard(lock);

  if (partitions.empty()) {
    // This is the first merge, we just copy them over
    partitions = std::move(other.partitions);
  } else {
    D_ASSERT(partitions.size() == other.partitions.size());
    // Combine the append state's partitions into this PartitionedColumnData
    for (idx_t i = 0; i < other.partitions.size(); i++) {
      if (!other.partitions[i]) {
        continue;
      }
      if (!partitions[i]) {
        partitions[i] = std::move(other.partitions[i]);
      } else {
        partitions[i]->Combine(*other.partitions[i]);
      }
    }
  }
}

std::vector<std::unique_ptr<ColumnDataCollection>>&
PartitionedColumnData::GetPartitions() {
  return partitions;
}

void PartitionedColumnData::CreateAllocator() {
  allocators->allocators.emplace_back(std::make_shared<ColumnDataAllocator>(
    BufferManager::GetBufferManager(context)));
  allocators->allocators.back()->MakeShared();
}

}  // namespace duckdb
