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

#include <span>

#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/partitioned_tuple_data.hpp"

namespace duckdb {

class PartitionKeyTracker {
 public:
  PartitionKeyTracker(Allocator& allocator,
                      std::span<const LogicalType> key_types);

  void Reset(idx_t radix_bits);
  bool CanBypass(idx_t hash_bin) const;
  void Update(DataChunk& keys, Vector& hashes, idx_t count);
  void Combine(const PartitionKeyTracker& other);

 private:
  enum class PartitionKeyTrackerState : uint8_t {
    EMPTY,
    SINGLE_KEY,
    MULTIPLE_KEYS,
  };

  void StoreRepresentative(const DataChunk& keys, idx_t row_idx, hash_t hash,
                           idx_t bin_idx);
  void MarkMixed(idx_t bin_idx) {
    states[bin_idx] = PartitionKeyTrackerState::MULTIPLE_KEYS;
  }

  idx_t BuildCandidates(DataChunk& keys, Vector& input_hashes, idx_t count);
  idx_t CompactCandidates(idx_t candidate_count);
  void CompareCandidates(const DataChunk& keys, idx_t candidate_count);
  void CombineBin(const PartitionKeyTracker& source, idx_t bin_idx,
                  idx_t& candidate_count);

 private:
  idx_t key_count;
  idx_t radix_bits = 0;
  std::vector<PartitionKeyTrackerState> states;
  std::vector<hash_t> hashes;
  DataChunk representatives;
  SelectionVector single_value_sel;
  SelectionVector candidate_input_sel;
  SelectionVector candidate_rep_sel;
  SelectionVector mismatch_sel;
};

class RepartitionKeyTracker : public PartitionedTupleDataRepartitionKeyTracker {
 public:
  RepartitionKeyTracker(Allocator& allocator, PartitionKeyTracker& tracker,
                        std::span<const LogicalType> key_types,
                        const std::vector<column_t>& partition_key_ids);

  void RepartitionChunk(TupleDataCollection& source_partition,
                        TupleDataChunkState& source_chunk,
                        PartitionedTupleDataAppendState& target_append,
                        idx_t count) override;

 private:
  PartitionKeyTracker& tracker;
  const std::vector<column_t>& partition_key_ids;
  DataChunk keys;
  TupleDataChunkState key_gather_state;
};

}  // namespace duckdb
