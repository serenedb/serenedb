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

#include "server/execution/collection/radix_partitioning.hpp"

#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/collection/partitioned_column_data.hpp"

namespace duckdb {

idx_t RadixPartitioning::Select(const Vector& hashes,
                                const SelectionVector* sel, const idx_t count,
                                const idx_t radix_bits,
                                const ValidityMask& partition_mask,
                                SelectionVector* true_sel,
                                SelectionVector* false_sel) {
  return UnaryExecutor::Select<hash_t>(
    hashes, sel, count,
    [&](const hash_t hash) {
      return partition_mask.RowIsValidUnsafe(ApplyMask(hash, radix_bits));
    },
    true_sel, false_sel);
}

//===--------------------------------------------------------------------===//
// Column Data Partitioning
//===--------------------------------------------------------------------===//
RadixPartitionedColumnData::RadixPartitionedColumnData(
  ClientContext& context_p, std::vector<LogicalType> types_p,
  idx_t radix_bits_p, idx_t hash_col_idx_p)
  : PartitionedColumnData(PartitionedColumnDataType::RADIX, context_p,
                          std::move(types_p)),
    radix_bits(radix_bits_p),
    hash_col_idx(hash_col_idx_p) {
  D_ASSERT(radix_bits <= RadixPartitioning::MAX_RADIX_BITS);
  D_ASSERT(hash_col_idx < types.size());
  const auto num_partitions = RadixPartitioning::NumberOfPartitions(radix_bits);
  allocators->allocators.reserve(num_partitions);
  for (idx_t i = 0; i < num_partitions; i++) {
    CreateAllocator();
    allocators->allocators.back()->SetPartitionIndex(i);
  }
  D_ASSERT(allocators->allocators.size() == num_partitions);
}

RadixPartitionedColumnData::RadixPartitionedColumnData(
  const RadixPartitionedColumnData& other)
  : PartitionedColumnData(other),
    radix_bits(other.radix_bits),
    hash_col_idx(other.hash_col_idx) {
  for (idx_t i = 0; i < RadixPartitioning::NumberOfPartitions(radix_bits);
       i++) {
    partitions.emplace_back(CreatePartitionCollection(i));
  }
}

RadixPartitionedColumnData::~RadixPartitionedColumnData() = default;

void RadixPartitionedColumnData::InitializeAppendStateInternal(
  PartitionedColumnDataAppendState& state) const {
  const auto num_partitions = RadixPartitioning::NumberOfPartitions(radix_bits);
  state.partition_append_states.reserve(num_partitions);
  state.partition_buffers.reserve(num_partitions);
  for (idx_t i = 0; i < num_partitions; i++) {
    state.partition_append_states.emplace_back(
      std::make_unique<ColumnDataAppendState>());
    partitions[i]->InitializeAppend(*state.partition_append_states[i]);
    state.partition_buffers.emplace_back(CreatePartitionBuffer());
  }
  state.chunk_rows.resize(num_partitions);
  state.chunk_partitions.resize(num_partitions + 1);
}

void RadixPartitionedColumnData::ComputePartitionIndices(
  PartitionedColumnDataAppendState& state, DataChunk& input) {
  D_ASSERT(partitions.size() ==
           RadixPartitioning::NumberOfPartitions(radix_bits));
  D_ASSERT(state.partition_buffers.size() ==
           RadixPartitioning::NumberOfPartitions(radix_bits));
  UnaryExecutor::Execute<hash_t, hash_t>(
    input.data[hash_col_idx], state.partition_indices, input.size(),
    [radix_bits = radix_bits](hash_t hash) {
      return RadixPartitioning::ApplyMask(hash, radix_bits);
    });
}

}  // namespace duckdb
