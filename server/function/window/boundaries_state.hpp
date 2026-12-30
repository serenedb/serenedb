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
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/aggregate/executor.hpp"
#include "server/function/window/collection.hpp"
#include "server/function/window_function.hpp"
#include "server/parser/expression/window.hpp"

namespace duckdb {

class BoundWindowExpression;
class WindowExecutorGlobalState;

struct WindowInputExpression {
  WindowInputExpression(DataChunk& chunk, column_t col_idx)
    : ptype(PhysicalType::INVALID),
      scalar(true),
      chunk(chunk),
      col_idx(col_idx) {
    if (col_idx < chunk.data.size()) {
      auto& col = chunk.data[col_idx];
      ptype = col.GetType().InternalType();
      scalar = (col.GetVectorType() == VectorType::CONSTANT_VECTOR);
      if (!scalar && col.GetVectorType() != VectorType::FLAT_VECTOR) {
        col.Flatten();
      }
    }
  }

  inline PhysicalType InternalType() const { return ptype; }

  template<typename T>
  inline T GetCell(idx_t i) const {
    D_ASSERT(!chunk.data.empty());
    if (scalar) {
      return *ConstantVector::GetData<T>(chunk.data[col_idx]);
    }
    return FlatVector::GetData<T>(chunk.data[col_idx])[i];
  }

  inline bool CellIsNull(idx_t i) const {
    D_ASSERT(!chunk.data.empty());
    auto& col = chunk.data[col_idx];

    if (scalar) {
      return ConstantVector::IsNull(col);
    }
    return FlatVector::IsNull(col, i);
  }

  inline void CopyCell(Vector& target, idx_t target_offset,
                       idx_t width = 1) const {
    D_ASSERT(!chunk.data.empty());
    auto& source = chunk.data[col_idx];
    auto source_offset = scalar ? 0 : target_offset;
    VectorOperations::Copy(source, target, source_offset + width, source_offset,
                           target_offset);
  }

 private:
  PhysicalType ptype;
  bool scalar;
  DataChunk& chunk;
  const column_t col_idx;
};

class WindowBoundariesState {
 public:
  using CollectionPtr = optional_ptr<WindowCollection>;

  static bool HasPrecedingRange(const BoundWindowExpression& wexpr);
  static bool HasFollowingRange(const BoundWindowExpression& wexpr);
  static void AddImpliedBounds(WindowBoundsSet& bounds,
                               const BoundWindowExpression& wexpr);
  static WindowBoundsSet RequiredBounds(const BoundWindowExpression& wexpr);
  static bool RequiresPeers(const BoundWindowExpression& wexpr);
  static idx_t FindNextStart(const ValidityMask& mask, idx_t l, const idx_t r,
                             idx_t& n);
  static bool HasStart(const ValidityMask& mask, const idx_t begin,
                       const idx_t end) {
    idx_t missing = 1;
    FindNextStart(mask, begin, end, missing);
    return missing == 0;
  }
  static idx_t FindPrevStart(const ValidityMask& mask, const idx_t l, idx_t r,
                             idx_t& n);
  template<typename OP>
  static void VisitPartitions(const ValidityMask& mask, idx_t begin,
                              const idx_t end, OP&& operation) {
    static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
    if (begin >= end) {
      return;
    }
    for (auto entry = begin / BITS; entry * BITS < end; ++entry) {
      irs::ForEachSetBit(mask.GetValidityEntry(entry), [&](const uint32_t bit) {
        const auto start = entry * BITS + bit;
        if (start > begin && start < end) {
          operation(begin, start);
          begin = start;
        }
      });
    }
    operation(begin, end);
  }
  static void ClampFrame(const idx_t count, idx_t* values, const idx_t* begin,
                         const idx_t* end) {
    for (idx_t i = 0; i < count; ++i) {
      values[i] = std::min(std::max(values[i], begin[i]), end[i]);
    }
  }

  WindowBoundariesState(ExecutionContext& context,
                        const WindowExecutorGlobalState& gstate);

  void Finalize(CollectionPtr collection);
  void UpdateBounds(idx_t row_idx, DataChunk& eval_chunk, idx_t count);

  //! The requested bounds.
  DataChunk bounds;
  //! The state used for reading the range collection
  std::unique_ptr<WindowCursor> range;

 private:
  struct GroupBound {
    idx_t partition = DConstants::INVALID_INDEX;
    idx_t peer = DConstants::INVALID_INDEX;
    int64_t distance = 0;
    idx_t bound = 0;
    idx_t missing = 0;
  };

  int64_t GroupOffset(WindowInputExpression& boundary, idx_t chunk_idx,
                      bool preceding) const;
  idx_t FindGroup(idx_t partition_begin, idx_t partition_end, idx_t peer_begin,
                  int64_t distance, GroupBound& prev) const;

  // Generate the partition start indices
  void PartitionBegin(idx_t row_idx, const idx_t count, bool is_jump);
  void PartitionEnd(idx_t row_idx, const idx_t count, bool is_jump);
  void PeerBegin(idx_t row_idx, const idx_t count, bool is_jump);
  void PeerEnd(idx_t row_idx, const idx_t count);
  void ValidBegin(idx_t row_idx, const idx_t count, bool is_jump);
  void ValidEnd(idx_t row_idx, const idx_t count, bool is_jump);
  void FrameBegin(idx_t row_idx, const idx_t count,
                  WindowInputExpression& boundary_begin);
  void FrameEnd(idx_t row_idx, const idx_t count,
                WindowInputExpression& boundary_end);

  // Frame management
  const ValidityMask& partition_mask;
  const ValidityMask& order_mask;

  // Cached lookups
  WindowBoundsSet required;
  const ExpressionType type;
  const WindowBoundary start_boundary;
  const WindowBoundary end_boundary;
  const idx_t input_size;
  const idx_t boundary_start_idx;
  const idx_t boundary_end_idx;
  const size_t partition_count;
  const size_t order_count;
  const OrderType range_sense;
  const bool has_preceding_range;
  const bool has_following_range;
  const idx_t range_idx;

  // Carried between chunks
  idx_t next_pos = 0;
  idx_t partition_start = 0;
  idx_t partition_end = 0;
  idx_t peer_start = 0;
  idx_t valid_start = 0;
  idx_t valid_end = 0;

  FrameBounds prev;

  // Extra range cursor
  optional_ptr<WindowCursor> range_lo;
  std::unique_ptr<WindowCursor> range_hi;
};

}  // namespace duckdb
