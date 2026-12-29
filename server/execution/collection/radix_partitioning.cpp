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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/collection/partitioned_column_data.hpp"

namespace duckdb {

//! Templated radix partitioning constants, can be templated to the number of
//! radix bits
template<idx_t radix_bits>
struct RadixPartitioningConstants {
  static hash_t ApplyMask(const hash_t hash) {
    return RadixPartitioning::ApplyMask(hash, radix_bits);
  }
};

template<typename OP, typename RETURN_TYPE, typename... ARGS>
RETURN_TYPE RadixBitsSwitch(const idx_t radix_bits, ARGS&&... args) {
  D_ASSERT(radix_bits <= RadixPartitioning::MAX_RADIX_BITS);
  switch (radix_bits) {
    case 0:
      return OP::template Operation<0>(std::forward<ARGS>(args)...);
    case 1:
      return OP::template Operation<1>(std::forward<ARGS>(args)...);
    case 2:
      return OP::template Operation<2>(std::forward<ARGS>(args)...);
    case 3:
      return OP::template Operation<3>(std::forward<ARGS>(args)...);
    case 4:
      return OP::template Operation<4>(std::forward<ARGS>(args)...);
    case 5:  // LCOV_EXCL_START
      return OP::template Operation<5>(std::forward<ARGS>(args)...);
    case 6:
      return OP::template Operation<6>(std::forward<ARGS>(args)...);
    case 7:
      return OP::template Operation<7>(std::forward<ARGS>(args)...);
    case 8:
      return OP::template Operation<8>(std::forward<ARGS>(args)...);
    case 9:
      return OP::template Operation<9>(std::forward<ARGS>(args)...);
    case 10:
      return OP::template Operation<10>(std::forward<ARGS>(args)...);
    case 11:
      return OP::template Operation<11>(std::forward<ARGS>(args)...);
    case 12:
      return OP::template Operation<12>(std::forward<ARGS>(args)...);
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("radix_bits higher than RadixPartitioning::MAX_RADIX_BITS "
                "encountered in RadixBitsSwitch"));
  }  // LCOV_EXCL_STOP
}

struct SelectFunctor {
  template<idx_t radix_bits>
  static idx_t Operation(const Vector& hashes, const SelectionVector* sel,
                         const idx_t count, const ValidityMask& partition_mask,
                         SelectionVector* true_sel,
                         SelectionVector* false_sel) {
    using CONSTANTS = RadixPartitioningConstants<radix_bits>;
    return UnaryExecutor::Select<hash_t>(
      hashes, sel, count,
      [&](const hash_t hash) {
        const auto partition_idx = CONSTANTS::ApplyMask(hash);
        return partition_mask.RowIsValidUnsafe(partition_idx);
      },
      true_sel, false_sel);
  }
};

idx_t RadixPartitioning::Select(const Vector& hashes,
                                const SelectionVector* sel, const idx_t count,
                                const idx_t radix_bits,
                                const ValidityMask& partition_mask,
                                SelectionVector* true_sel,
                                SelectionVector* false_sel) {
  return RadixBitsSwitch<SelectFunctor, idx_t>(
    radix_bits, hashes, sel, count, partition_mask, true_sel, false_sel);
}

struct ComputePartitionIndicesFunctor {
  template<idx_t radix_bits>
  static void Operation(const Vector& hashes, Vector& partition_indices,
                        const idx_t original_count,
                        const SelectionVector& append_sel,
                        const idx_t append_count) {
    using CONSTANTS = RadixPartitioningConstants<radix_bits>;
    if (!append_sel.IsSet() ||
        hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      UnaryExecutor::Execute<hash_t, hash_t>(
        hashes, partition_indices, append_count,
        [&](hash_t hash) { return CONSTANTS::ApplyMask(hash); });
    } else {
      partition_indices.SetVectorType(VectorType::FLAT_VECTOR);
      // We could just slice the "hashes" vector and use the UnaryExecutor
      // But slicing a dictionary vector causes SelectionData to be allocated
      // Instead, we just directly compute the partition indices using the
      // selection vectors
      const auto source_data = hashes.Values<hash_t>();
      partition_indices.SetVectorType(VectorType::FLAT_VECTOR);
      auto target = FlatVector::Writer<hash_t>(partition_indices, append_count);
      for (idx_t i = 0; i < append_count; i++) {
        const auto source_idx = append_sel[i];
        target.WriteValue(
          CONSTANTS::ApplyMask(source_data[source_idx].GetValue()));
      }
    }
  }
};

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

  // Initialize fixed-size map
  state.fixed_partition_entries.resize(
    RadixPartitioning::NumberOfPartitions(radix_bits));
}

void RadixPartitionedColumnData::ComputePartitionIndices(
  PartitionedColumnDataAppendState& state, DataChunk& input) {
  D_ASSERT(partitions.size() ==
           RadixPartitioning::NumberOfPartitions(radix_bits));
  D_ASSERT(state.partition_buffers.size() ==
           RadixPartitioning::NumberOfPartitions(radix_bits));
  RadixBitsSwitch<ComputePartitionIndicesFunctor, void>(
    radix_bits, input.data[hash_col_idx], state.partition_indices, input.size(),
    *FlatVector::IncrementalSelectionVector(), input.size());
}

}  // namespace duckdb
