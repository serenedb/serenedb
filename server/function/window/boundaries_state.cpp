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

#include "server/function/window/boundaries_state.hpp"

#include <array>
#include <bit>

#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/context.hpp"
#include "server/function/window/executor.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// WindowBoundariesState
//===--------------------------------------------------------------------===//
idx_t WindowBoundariesState::FindNextStart(const ValidityMask& mask, idx_t l,
                                           const idx_t r, idx_t& n) {
  if (mask.CannotHaveNull()) {
    auto start = std::min(l + n - 1, r);
    n -= std::min(n, r - l);
    return start;
  }

  D_ASSERT(n);
  while (l < r) {
    idx_t entry_idx;
    idx_t shift;
    mask.GetEntryIndex(l, entry_idx, shift);

    const auto width = std::min(ValidityMask::BITS_PER_VALUE - shift, r - l);
    auto starts = (mask.GetValidityEntryUnsafe(entry_idx) >> shift) &
                  ValidityMask::EntryWithValidBits(width);
    const auto count = idx_t(std::popcount(starts));
    if (count < n) {
      n -= count;
      l += width;
      continue;
    }
    for (; n > 1; --n) {
      starts &= starts - 1;
    }
    n = 0;
    return l + idx_t(std::countr_zero(starts));
  }

  // Didn't find a start so return the end of the range
  return r;
}

idx_t WindowBoundariesState::FindPrevStart(const ValidityMask& mask,
                                           const idx_t l, idx_t r, idx_t& n) {
  if (mask.CannotHaveNull()) {
    auto start = (r <= l + n) ? l : r - n;
    n -= r - start;
    return start;
  }

  D_ASSERT(n);
  while (l < r) {
    idx_t entry_idx;
    idx_t shift;
    mask.GetEntryIndex(r - 1, entry_idx, shift);

    const auto width = std::min(shift + 1, r - l);
    auto starts =
      (mask.GetValidityEntryUnsafe(entry_idx)
       << (ValidityMask::BITS_PER_VALUE - 1 - shift)) &
      ~ValidityMask::EntryWithValidBits(ValidityMask::BITS_PER_VALUE - width);
    const auto count = idx_t(std::popcount(starts));
    if (count < n) {
      n -= count;
      r -= width;
      continue;
    }
    for (; n > 1; --n) {
      starts ^= std::bit_floor(starts);
    }
    n = 0;
    return r - 1 - idx_t(std::countl_zero(starts));
  }

  // Didn't find a start so return the start of the range
  return l;
}

[[noreturn]] static IRS_NO_INLINE void ThrowInvalidGroupsOffset(
  const bool preceding) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE),
                  ERR_MSG(preceding ? "Invalid GROUPS PRECEDING value"
                                    : "Invalid GROUPS FOLLOWING value"));
}

int64_t WindowBoundariesState::GroupOffset(WindowInputExpression& boundary,
                                           const idx_t chunk_idx,
                                           const bool preceding) const {
  if (boundary.CellIsNull(chunk_idx)) {
    return 0;
  }
  const auto offset = boundary.GetCell<int64_t>(chunk_idx);
  if (offset < 0) {
    ThrowInvalidGroupsOffset(preceding);
  }
  const auto groups = std::min(offset, UnsafeNumericCast<int64_t>(input_size));
  return preceding ? -groups : groups;
}

idx_t WindowBoundariesState::FindGroup(const idx_t partition_begin,
                                       const idx_t partition_end,
                                       const idx_t peer_begin,
                                       const int64_t distance,
                                       GroupBound& prev) const {
  if (prev.partition != partition_begin || prev.distance != distance) {
    prev.missing = 0;
    if (distance < 0) {
      prev.missing = idx_t(-distance);
      prev.bound =
        FindPrevStart(order_mask, partition_begin, peer_begin, prev.missing);
    } else if (distance > 0) {
      auto n = idx_t(distance);
      prev.bound = FindNextStart(order_mask, peer_begin + 1, partition_end, n);
    } else {
      prev.bound = peer_begin;
    }
    prev.partition = partition_begin;
    prev.distance = distance;
  } else if (prev.peer != peer_begin) {
    if (prev.missing) {
      --prev.missing;
    } else {
      idx_t n = 1;
      prev.bound = FindNextStart(order_mask, prev.bound + 1, partition_end, n);
    }
  }
  prev.peer = peer_begin;
  return prev.bound;
}

template<typename T, typename OP, bool FROM>
static idx_t FindTypedRangeBound(WindowCursor& range_lo, WindowCursor& range_hi,
                                 const idx_t order_begin, const idx_t order_end,
                                 const WindowBoundary range,
                                 WindowInputExpression& boundary,
                                 const idx_t chunk_idx,
                                 const FrameBounds& prev) {
  D_ASSERT(!boundary.CellIsNull(chunk_idx));
  const auto val = boundary.GetCell<T>(chunk_idx);

  // Check that the value we are searching for is in range.
  const auto preceding = range == WindowBoundary::EXPR_PRECEDING_RANGE;
  if (preceding) {
    // Preceding but value past the current value
    const auto cur_val = range_hi.GetCell<T>(0, order_end - 1);
    if (OP::template Operation<T>(cur_val, val)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE),
                      ERR_MSG("Invalid RANGE PRECEDING value"));
    }
  } else {
    // Following but value before the current value
    D_ASSERT(range == WindowBoundary::EXPR_FOLLOWING_RANGE);
    const auto cur_val = range_lo.GetCell<T>(0, order_begin);
    if (OP::template Operation<T>(val, cur_val)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE),
                      ERR_MSG("Invalid RANGE FOLLOWING value"));
    }
  }

  auto& cursor = preceding ? range_lo : range_hi;
  const auto is_before = [&](const idx_t row) {
    const auto cell = cursor.GetCell<T>(0, row);
    return FROM ? OP::template Operation<T>(cell, val)
                : !OP::template Operation<T>(val, cell);
  };
  const auto hint =
    std::min(std::max(FROM ? prev.start : prev.end, order_begin), order_end);
  if (hint < order_end && is_before(hint)) {
    return irs::GallopIndex(hint + 1, order_end, is_before);
  }
  const auto is_after = [&](const idx_t distance) {
    return !is_before(hint - 1 - distance);
  };
  return hint - irs::GallopIndex(0, hint - order_begin, is_after);
}

template<typename OP, bool FROM>
static idx_t FindRangeBound(WindowCursor& range_lo, WindowCursor& range_hi,
                            const idx_t order_begin, const idx_t order_end,
                            const WindowBoundary range,
                            WindowInputExpression& boundary,
                            const idx_t chunk_idx, const FrameBounds& prev) {
  switch (boundary.InternalType()) {
    case PhysicalType::INT8:
      return FindTypedRangeBound<int8_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::INT16:
      return FindTypedRangeBound<int16_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::INT32:
      return FindTypedRangeBound<int32_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::INT64:
      return FindTypedRangeBound<int64_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::UINT8:
      return FindTypedRangeBound<uint8_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::UINT16:
      return FindTypedRangeBound<uint16_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::UINT32:
      return FindTypedRangeBound<uint32_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::UINT64:
      return FindTypedRangeBound<uint64_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::INT128:
      return FindTypedRangeBound<hugeint_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::UINT128:
      return FindTypedRangeBound<uhugeint_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::FLOAT:
      return FindTypedRangeBound<float, OP, FROM>(range_lo, range_hi,
                                                  order_begin, order_end, range,
                                                  boundary, chunk_idx, prev);
    case PhysicalType::DOUBLE:
      return FindTypedRangeBound<double, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    case PhysicalType::INTERVAL:
      return FindTypedRangeBound<interval_t, OP, FROM>(
        range_lo, range_hi, order_begin, order_end, range, boundary, chunk_idx,
        prev);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported column type for RANGE"));
  }
}

template<bool FROM>
static idx_t FindOrderedRangeBound(
  WindowCursor& range_lo, WindowCursor& range_hi, const OrderType range_sense,
  const idx_t order_begin, const idx_t order_end, const WindowBoundary range,
  WindowInputExpression& boundary, const idx_t chunk_idx,
  const FrameBounds& prev) {
  switch (range_sense) {
    case OrderType::ASCENDING:
      return FindRangeBound<LessThan, FROM>(range_lo, range_hi, order_begin,
                                            order_end, range, boundary,
                                            chunk_idx, prev);
    case OrderType::DESCENDING:
      return FindRangeBound<GreaterThan, FROM>(range_lo, range_hi, order_begin,
                                               order_end, range, boundary,
                                               chunk_idx, prev);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported ORDER BY sense for RANGE"));
  }
}

bool WindowBoundariesState::HasPrecedingRange(
  const BoundWindowExpression& wexpr) {
  return (wexpr.WindowStart() == WindowBoundary::EXPR_PRECEDING_RANGE ||
          wexpr.WindowEnd() == WindowBoundary::EXPR_PRECEDING_RANGE);
}

bool WindowBoundariesState::HasFollowingRange(
  const BoundWindowExpression& wexpr) {
  return (wexpr.WindowStart() == WindowBoundary::EXPR_FOLLOWING_RANGE ||
          wexpr.WindowEnd() == WindowBoundary::EXPR_FOLLOWING_RANGE);
}

void WindowBoundariesState::AddImpliedBounds(
  WindowBoundsSet& result, const BoundWindowExpression& wexpr) {
  // Internal dependencies
  if (result.count(FRAME_BEGIN) || result.count(FRAME_END)) {
    result.insert(PARTITION_BEGIN);
    result.insert(PARTITION_END);

    // if we have EXCLUDE GROUP / TIES, we also need peer boundaries
    if (wexpr.WindowExclude() != WindowExcludeMode::NO_OTHER) {
      result.insert(PEER_BEGIN);
      result.insert(PEER_END);
    }

    // If the frames are RANGE or GROUPS, then we need peer boundaries
    // If they are preceding or following, RANGE also needs to know
    // where the valid values begin or end.
    switch (wexpr.WindowStart()) {
      case WindowBoundary::CURRENT_ROW_RANGE:
      case WindowBoundary::CURRENT_ROW_GROUPS:
        result.insert(PEER_BEGIN);
        break;
      case WindowBoundary::EXPR_PRECEDING_RANGE:
        result.insert(PEER_BEGIN);
        result.insert(VALID_BEGIN);
        result.insert(VALID_END);
        break;
      case WindowBoundary::EXPR_FOLLOWING_RANGE:
        result.insert(PEER_BEGIN);
        result.insert(VALID_BEGIN);
        result.insert(VALID_END);
        break;
      case WindowBoundary::EXPR_PRECEDING_GROUPS:
        result.insert(PEER_BEGIN);
        break;
      case WindowBoundary::EXPR_FOLLOWING_GROUPS:
        result.insert(PEER_BEGIN);
        break;
      case WindowBoundary::UNBOUNDED_PRECEDING:
      case WindowBoundary::UNBOUNDED_FOLLOWING:
      case WindowBoundary::CURRENT_ROW_ROWS:
      case WindowBoundary::EXPR_PRECEDING_ROWS:
      case WindowBoundary::EXPR_FOLLOWING_ROWS:
      case WindowBoundary::INVALID:
        break;
    }

    switch (wexpr.WindowEnd()) {
      case WindowBoundary::CURRENT_ROW_RANGE:
      case WindowBoundary::CURRENT_ROW_GROUPS:
        result.insert(PEER_END);
        break;
      case WindowBoundary::EXPR_PRECEDING_RANGE:
        result.insert(PEER_END);
        result.insert(VALID_BEGIN);
        result.insert(VALID_END);
        break;
      case WindowBoundary::EXPR_FOLLOWING_RANGE:
        result.insert(PEER_END);
        result.insert(VALID_BEGIN);
        result.insert(VALID_END);
        break;
      case WindowBoundary::EXPR_PRECEDING_GROUPS:
      case WindowBoundary::EXPR_FOLLOWING_GROUPS:
        result.insert(PEER_BEGIN);
        break;
      case WindowBoundary::UNBOUNDED_PRECEDING:
      case WindowBoundary::UNBOUNDED_FOLLOWING:
      case WindowBoundary::CURRENT_ROW_ROWS:
      case WindowBoundary::EXPR_PRECEDING_ROWS:
      case WindowBoundary::EXPR_FOLLOWING_ROWS:
      case WindowBoundary::INVALID:
        break;
    }
  }

  const auto partition_count = wexpr.Partitions().size();
  const auto order_count = wexpr.OrderBy().size();

  if (result.count(VALID_END)) {
    result.insert(PARTITION_END);
    if (HasFollowingRange(wexpr)) {
      result.insert(VALID_BEGIN);
    }
  }
  if (result.count(VALID_BEGIN)) {
    result.insert(PARTITION_BEGIN);
    result.insert(PARTITION_END);
  }
  if (result.count(PEER_END)) {
    result.insert(PARTITION_END);
    if (order_count) {
      result.insert(PEER_BEGIN);
    }
  }
  if (result.count(PARTITION_END) && (partition_count + order_count)) {
    result.insert(PARTITION_BEGIN);
  }
}

WindowBoundsSet WindowBoundariesState::RequiredBounds(
  const BoundWindowExpression& wexpr) {
  WindowBoundsSet result;
  if (wexpr.WindowFunction()) {
    const auto& wfunc = *wexpr.WindowFunction();
    if (wfunc.HasBoundsCallback()) {
      wfunc.GetBounds(result, wexpr);
    }
  } else {
    result.insert(FRAME_BEGIN);
    result.insert(FRAME_END);
  }
  AddImpliedBounds(result, wexpr);
  return result;
}

bool WindowBoundariesState::RequiresPeers(const BoundWindowExpression& wexpr) {
  const auto required = RequiredBounds(wexpr);
  return required.count(PEER_BEGIN) || required.count(PEER_END) ||
         required.count(VALID_BEGIN) || required.count(VALID_END);
}

WindowBoundariesState::WindowBoundariesState(
  ExecutionContext& context, const WindowExecutorGlobalState& gstate)
  : partition_mask(gstate.partition_mask),
    order_mask(gstate.order_mask),
    required(RequiredBounds(gstate.executor.wexpr)),
    type(gstate.executor.wexpr.GetExpressionType()),
    start_boundary(gstate.executor.wexpr.WindowStart()),
    end_boundary(gstate.executor.wexpr.WindowEnd()),
    input_size(gstate.payload_count),
    boundary_start_idx(gstate.executor.boundary_start_idx),
    boundary_end_idx(gstate.executor.boundary_end_idx),
    partition_count(gstate.executor.wexpr.Partitions().size()),
    order_count(gstate.executor.wexpr.OrderBy().size()),
    range_sense(gstate.executor.wexpr.OrderBy().empty()
                  ? OrderType::INVALID
                  : gstate.executor.wexpr.OrderBy()[0].type),
    has_preceding_range(HasPrecedingRange(gstate.executor.wexpr)),
    has_following_range(HasFollowingRange(gstate.executor.wexpr)),
    range_idx(gstate.executor.range_idx) {
  std::array<LogicalType, 8> bounds_types;
  bounds_types.fill(LogicalType::UBIGINT);
  bounds.Initialize(Allocator::Get(context.client), bounds_types);
}

void WindowBoundariesState::Finalize(CollectionPtr collection) {
  if (range_idx != DConstants::INVALID_INDEX) {
    range = std::make_unique<WindowCursor>(*collection, range_idx);
  }
}

void WindowBoundariesState::UpdateBounds(idx_t row_idx, DataChunk& eval_chunk,
                                         idx_t count) {
  // Evaluate the row-level arguments
  WindowInputExpression boundary_start(eval_chunk, boundary_start_idx);
  WindowInputExpression boundary_end(eval_chunk, boundary_end_idx);

  bounds.Reset();
  D_ASSERT(bounds.ColumnCount() == 8);

  // Have we jumped from the previous position?
  const auto is_jump = (next_pos != row_idx);
  if (is_jump) {
    next_pos = row_idx;
  }

  if (required.count(PARTITION_BEGIN)) {
    PartitionBegin(row_idx, count, is_jump);
  }
  if (required.count(PARTITION_END)) {
    PartitionEnd(row_idx, count, is_jump);
  }
  if (required.count(PEER_BEGIN)) {
    PeerBegin(row_idx, count, is_jump);
  }
  if (required.count(PEER_END)) {
    PeerEnd(row_idx, count);
  }
  if (required.count(VALID_BEGIN)) {
    ValidBegin(row_idx, count, is_jump);
  }
  if (required.count(VALID_END)) {
    ValidEnd(row_idx, count, is_jump);
  }
  if (required.count(FRAME_BEGIN)) {
    FrameBegin(row_idx, count, boundary_start);
  }
  if (required.count(FRAME_END)) {
    FrameEnd(row_idx, count, boundary_end);
  }
  next_pos += count;

  bounds.SetChildCardinality(count);
}

void WindowBoundariesState::PartitionBegin(idx_t row_idx, const idx_t count,
                                           bool is_jump) {
  auto partition_begin_data =
    FlatVector::Writer<idx_t>(bounds.data[PARTITION_BEGIN], count);

  // OVER()
  if (partition_count + order_count == 0) {
    for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
      partition_begin_data.WriteValue(0);
    }
    return;
  }

  for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
    // determine partition and peer group boundaries to ultimately figure out
    // window size
    const auto is_same_partition = !partition_mask.RowIsValidUnsafe(row_idx);

    // when the partition changes, recompute the boundaries
    if (!is_same_partition || is_jump) {
      if (is_jump) {
        idx_t n = 1;
        partition_start = FindPrevStart(partition_mask, 0, row_idx + 1, n);
        is_jump = false;
      } else {
        partition_start = row_idx;
      }
    }

    partition_begin_data.WriteValue(partition_start);
  }
}

void WindowBoundariesState::PartitionEnd(idx_t row_idx, const idx_t count,
                                         bool is_jump) {
  auto partition_end_data =
    FlatVector::Writer<idx_t>(bounds.data[PARTITION_END], count);

  // OVER()
  if (partition_count + order_count == 0) {
    for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
      partition_end_data.WriteValue(input_size);
    }
    return;
  }

  auto partition_begin_data =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_BEGIN]);
  for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
    // determine partition and peer group boundaries to ultimately figure out
    // window size
    const auto is_same_partition = !partition_mask.RowIsValidUnsafe(row_idx);

    // when the partition changes, recompute the boundaries
    if (!is_same_partition || is_jump) {
      // find end of partition
      partition_end = input_size;
      if (partition_count) {
        const auto partition_begin = partition_begin_data[chunk_idx];
        idx_t n = 1;
        partition_end =
          FindNextStart(partition_mask, partition_begin + 1, input_size, n);
      }
      is_jump = false;
    }

    partition_end_data.WriteValue(partition_end);
  }
}

void WindowBoundariesState::PeerBegin(idx_t row_idx, const idx_t count,
                                      bool is_jump) {
  auto peer_begin_data =
    FlatVector::Writer<idx_t>(bounds.data[PEER_BEGIN], count);

  // OVER()
  if (partition_count + order_count == 0) {
    for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
      peer_begin_data.WriteValue(0);
    }
    return;
  }

  for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
    // determine partition and peer group boundaries to ultimately figure out
    // window size
    const auto is_same_partition = !partition_mask.RowIsValidUnsafe(row_idx);
    const auto is_peer = !order_mask.RowIsValidUnsafe(row_idx);

    // when the partition changes, recompute the boundaries
    if (!is_same_partition || is_jump) {
      // find end of partition
      if (is_jump) {
        idx_t n = 1;
        peer_start = FindPrevStart(order_mask, 0, row_idx + 1, n);
      } else {
        peer_start = row_idx;
      }
      is_jump = false;
    } else if (!is_peer) {
      peer_start = row_idx;
    }

    peer_begin_data.WriteValue(peer_start);
  }
}

void WindowBoundariesState::PeerEnd(idx_t row_idx, const idx_t count) {
  // OVER()
  if (!order_count) {
    bounds.data[PEER_END].Reference(bounds.data[PARTITION_END]);
    return;
  }

  auto partition_end_data =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_END]);
  auto peer_begin_data =
    FlatVector::GetData<const idx_t>(bounds.data[PEER_BEGIN]);
  auto peer_end_data = FlatVector::Writer<idx_t>(bounds.data[PEER_END], count);
  auto prev_end = peer_begin_data[0];
  for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
    const auto peer_start = peer_begin_data[chunk_idx];
    if (peer_start >= prev_end) {
      idx_t n = 1;
      const auto partition_end = partition_end_data[chunk_idx];
      prev_end = FindNextStart(order_mask, peer_start + 1, partition_end, n);
    }
    peer_end_data.WriteValue(prev_end);
  }
}

void WindowBoundariesState::ValidBegin(idx_t row_idx, const idx_t count,
                                       bool is_jump) {
  auto partition_begin_data =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_BEGIN]);
  auto partition_end_data =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_END]);
  auto valid_begin_data =
    FlatVector::Writer<idx_t>(bounds.data[VALID_BEGIN], count);

  // OVER()
  D_ASSERT(partition_count + order_count != 0);
  D_ASSERT(range);

  for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
    const auto is_same_partition = !partition_mask.RowIsValidUnsafe(row_idx);

    if (!is_same_partition || is_jump) {
      // Find valid ordering values for the new partition
      // so we can exclude NULLs from RANGE expression computations
      valid_start = partition_begin_data[chunk_idx];
      const auto valid_end = partition_end_data[chunk_idx];

      if (valid_start < valid_end) {
        // Exclude any leading NULLs
        if (range->CellIsNull(0, valid_start)) {
          idx_t n = 1;
          valid_start =
            FindNextStart(order_mask, valid_start + 1, valid_end, n);
        }
      }
    }

    valid_begin_data.WriteValue(valid_start);
  }
}

void WindowBoundariesState::ValidEnd(idx_t row_idx, const idx_t count,
                                     bool is_jump) {
  auto partition_end_data =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_END]);
  auto valid_begin_data =
    FlatVector::GetData<const idx_t>(bounds.data[VALID_BEGIN]);
  auto valid_end_data =
    FlatVector::Writer<idx_t>(bounds.data[VALID_END], count);

  // OVER()
  D_ASSERT(partition_count + order_count != 0);
  D_ASSERT(range);

  for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
    const auto is_same_partition = !partition_mask.RowIsValidUnsafe(row_idx);

    if (!is_same_partition || is_jump) {
      // Find valid ordering values for the new partition
      // so we can exclude NULLs from RANGE expression computations
      const auto valid_start = valid_begin_data[chunk_idx];
      valid_end = partition_end_data[chunk_idx];

      if (valid_start < valid_end) {
        // Exclude any trailing NULLs
        if (range->CellIsNull(0, valid_end - 1)) {
          idx_t n = 1;
          valid_end = FindPrevStart(order_mask, valid_start, valid_end, n);
        }
      }
    }

    valid_end_data.WriteValue(valid_end);
  }
}

void WindowBoundariesState::FrameBegin(idx_t row_idx, const idx_t count,
                                       WindowInputExpression& boundary_begin) {
  auto partition_begin_data =
    FlatVector::GetData<idx_t>(bounds.data[PARTITION_BEGIN]);
  auto partition_end_data =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_END]);
  auto peer_begin_data =
    FlatVector::GetDataMutable<idx_t>(bounds.data[PEER_BEGIN]);
  auto valid_begin_data =
    FlatVector::GetData<const idx_t>(bounds.data[VALID_BEGIN]);
  auto valid_end_data =
    FlatVector::GetData<const idx_t>(bounds.data[VALID_END]);
  auto frame_begin_data =
    FlatVector::GetDataMutable<idx_t>(bounds.data[FRAME_BEGIN]);

  idx_t window_start = std::numeric_limits<idx_t>::max();

  // Reset previous range hints
  idx_t prev_partition = partition_begin_data[0];
  prev.start = valid_begin_data[0];
  prev.end = valid_end_data[0];

  if (has_preceding_range || has_following_range) {
    if (range_lo.get() != range.get()) {
      range_lo = range.get();
      range_hi = range_lo->Copy();
    }
  }

  switch (start_boundary) {
    case WindowBoundary::UNBOUNDED_PRECEDING:
      bounds.data[FRAME_BEGIN].Reference(bounds.data[PARTITION_BEGIN]);
      // No need to clamp
      return;
    case WindowBoundary::CURRENT_ROW_ROWS:
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
        frame_begin_data[chunk_idx] = row_idx;
      }
      break;
    case WindowBoundary::CURRENT_ROW_RANGE:
    case WindowBoundary::CURRENT_ROW_GROUPS:
      // in RANGE or GROUPS mode it means that the frame starts or ends with the
      // current row's first or last peer in the ORDER BY ordering
      bounds.data[FRAME_BEGIN].Reference(bounds.data[PEER_BEGIN]);
      frame_begin_data = peer_begin_data;
      break;
    case WindowBoundary::EXPR_PRECEDING_ROWS:
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
        int64_t computed_start;
        if (boundary_begin.CellIsNull(chunk_idx)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
            ERR_MSG("Window ROWS PRECEDING expression cannot be NULL"));
        }
        const auto offset = boundary_begin.GetCell<int64_t>(chunk_idx);
        if (offset < 0) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE),
            ERR_MSG("Window ROWS PRECEDING expression cannot be negative"));
        }
        if (!TrySubtractOperator::Operation(static_cast<int64_t>(row_idx),
                                            offset, computed_start)) {
          window_start = partition_begin_data[chunk_idx];
        } else {
          window_start =
            UnsafeNumericCast<idx_t>(std::max<int64_t>(computed_start, 0));
        }
        frame_begin_data[chunk_idx] = window_start;
      }
      break;
    case WindowBoundary::EXPR_FOLLOWING_ROWS:
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
        int64_t computed_start;
        if (boundary_begin.CellIsNull(chunk_idx)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
            ERR_MSG("Window ROWS FOLLOWING expression cannot be NULL"));
        }
        const auto offset = boundary_begin.GetCell<int64_t>(chunk_idx);
        if (offset < 0) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE),
            ERR_MSG("Window ROWS FOLLOWING expression cannot be negative"));
        }
        if (!TryAddOperator::Operation(static_cast<int64_t>(row_idx), offset,
                                       computed_start)) {
          window_start = partition_end_data[chunk_idx];
        } else {
          window_start = UnsafeNumericCast<idx_t>(computed_start);
        }
        frame_begin_data[chunk_idx] = window_start;
      }
      break;
    case WindowBoundary::EXPR_PRECEDING_RANGE:
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
        if (boundary_begin.CellIsNull(chunk_idx)) {
          window_start = peer_begin_data[chunk_idx];
        } else {
          const auto valid_start = valid_begin_data[chunk_idx];
          prev.end = valid_end_data[chunk_idx];
          const auto cur_partition = partition_begin_data[chunk_idx];
          if (cur_partition != prev_partition) {
            prev.start = valid_start;
            prev_partition = cur_partition;
          }
          window_start = FindOrderedRangeBound<true>(
            *range_lo, *range_hi, range_sense, valid_start, row_idx + 1,
            start_boundary, boundary_begin, chunk_idx, prev);
          prev.start = window_start;
        }
        frame_begin_data[chunk_idx] = window_start;
      }
      break;
    case WindowBoundary::EXPR_FOLLOWING_RANGE:
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
        const auto peer_begin = peer_begin_data[chunk_idx];
        if (boundary_begin.CellIsNull(chunk_idx)) {
          window_start = peer_begin;
        } else {
          const auto valid_end = valid_end_data[chunk_idx];
          prev.end = valid_end;
          const auto cur_partition = partition_begin_data[chunk_idx];
          if (cur_partition != prev_partition) {
            prev.start = valid_begin_data[chunk_idx];
            prev_partition = cur_partition;
          }
          window_start = FindOrderedRangeBound<true>(
            *range_lo, *range_hi, range_sense, peer_begin, valid_end,
            start_boundary, boundary_begin, chunk_idx, prev);
          prev.start = window_start;
        }
        frame_begin_data[chunk_idx] = window_start;
      }
      break;
    case WindowBoundary::EXPR_PRECEDING_GROUPS:
    case WindowBoundary::EXPR_FOLLOWING_GROUPS: {
      // In GROUPS mode, the offset is an integer indicating that the frame
      // starts or ends that many peer groups before or after the current row's
      // peer group, where a peer group is a group of rows that are equivalent
      // according to the window's ORDER BY clause.
      GroupBound bound;
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx) {
        const auto offset =
          GroupOffset(boundary_begin, chunk_idx,
                      start_boundary == WindowBoundary::EXPR_PRECEDING_GROUPS);
        frame_begin_data[chunk_idx] = FindGroup(
          partition_begin_data[chunk_idx], partition_end_data[chunk_idx],
          peer_begin_data[chunk_idx], offset, bound);
      }
      break;
    }
    case WindowBoundary::UNBOUNDED_FOLLOWING:
    case WindowBoundary::INVALID:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported window start boundary"));
  }

  ClampFrame(count, frame_begin_data, partition_begin_data, partition_end_data);
}

void WindowBoundariesState::FrameEnd(idx_t row_idx, const idx_t count,
                                     WindowInputExpression& boundary_end) {
  auto partition_begin_data =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_BEGIN]);
  auto partition_end_data =
    FlatVector::GetData<idx_t>(bounds.data[PARTITION_END]);
  auto peer_end_data = FlatVector::GetDataMutable<idx_t>(bounds.data[PEER_END]);
  auto valid_begin_data =
    FlatVector::GetData<const idx_t>(bounds.data[VALID_BEGIN]);
  auto valid_end_data =
    FlatVector::GetData<const idx_t>(bounds.data[VALID_END]);
  auto frame_end_data =
    FlatVector::GetDataMutable<idx_t>(bounds.data[FRAME_END]);

  idx_t window_end = std::numeric_limits<idx_t>::max();

  // Reset previous range hints
  idx_t prev_partition = partition_begin_data[0];
  prev.start = valid_begin_data[0];
  prev.end = valid_end_data[0];

  if (has_preceding_range || has_following_range) {
    if (range_lo.get() != range.get()) {
      range_lo = range.get();
      range_hi = range_lo->Copy();
    }
  }

  switch (end_boundary) {
    case WindowBoundary::CURRENT_ROW_ROWS:
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
        frame_end_data[chunk_idx] = row_idx + 1;
      }
      break;
    case WindowBoundary::CURRENT_ROW_RANGE:
    case WindowBoundary::CURRENT_ROW_GROUPS:
      // in RANGE or GROUPS mode it means that the frame starts or ends with the
      // current row's first or last peer in the ORDER BY ordering
      bounds.data[FRAME_END].Reference(bounds.data[PEER_END]);
      frame_end_data = peer_end_data;
      break;
    case WindowBoundary::UNBOUNDED_FOLLOWING:
      bounds.data[FRAME_END].Reference(bounds.data[PARTITION_END]);
      // No need to clamp
      return;
    case WindowBoundary::EXPR_PRECEDING_ROWS: {
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
        int64_t computed_start;
        if (boundary_end.CellIsNull(chunk_idx)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
            ERR_MSG("Window ROWS PRECEDING expression cannot be NULL"));
        }
        const auto offset = boundary_end.GetCell<int64_t>(chunk_idx);
        if (offset < 0) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE),
            ERR_MSG("Window ROWS PRECEDING expression cannot be negative"));
        }
        if (!TrySubtractOperator::Operation(int64_t(row_idx + 1), offset,
                                            computed_start)) {
          window_end = partition_begin_data[chunk_idx];
        } else {
          window_end =
            UnsafeNumericCast<idx_t>(std::max<int64_t>(computed_start, 0));
        }
        frame_end_data[chunk_idx] = window_end;
      }
      break;
    }
    case WindowBoundary::EXPR_FOLLOWING_ROWS:
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
        int64_t computed_start;
        if (boundary_end.CellIsNull(chunk_idx)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
            ERR_MSG("Window ROWS FOLLOWING expression cannot be NULL"));
        }
        const auto offset = boundary_end.GetCell<int64_t>(chunk_idx);
        if (offset < 0) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE),
            ERR_MSG("Window ROWS FOLLOWING expression cannot be negative"));
        }
        if (!TryAddOperator::Operation(int64_t(row_idx + 1), offset,
                                       computed_start)) {
          window_end = partition_end_data[chunk_idx];
        } else {
          window_end = UnsafeNumericCast<idx_t>(computed_start);
        }
        frame_end_data[chunk_idx] = window_end;
      }
      break;
    case WindowBoundary::EXPR_PRECEDING_RANGE:
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
        const auto peer_end = peer_end_data[chunk_idx];
        if (boundary_end.CellIsNull(chunk_idx)) {
          window_end = peer_end;
        } else {
          const auto valid_start = valid_begin_data[chunk_idx];
          prev.start = valid_start;
          const auto cur_partition = partition_begin_data[chunk_idx];
          if (cur_partition != prev_partition) {
            prev.end = valid_end;
            prev_partition = cur_partition;
          }
          window_end = FindOrderedRangeBound<false>(
            *range_lo, *range_hi, range_sense, valid_start, peer_end,
            end_boundary, boundary_end, chunk_idx, prev);
          prev.end = window_end;
        }
        frame_end_data[chunk_idx] = window_end;
      }
      break;
    case WindowBoundary::EXPR_FOLLOWING_RANGE:
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
        if (boundary_end.CellIsNull(chunk_idx)) {
          window_end = peer_end_data[chunk_idx];
        } else {
          const auto valid_end = valid_end_data[chunk_idx];
          prev.start = valid_begin_data[chunk_idx];
          const auto cur_partition = partition_begin_data[chunk_idx];
          if (cur_partition != prev_partition) {
            prev.end = valid_end;
            prev_partition = cur_partition;
          }
          window_end = FindOrderedRangeBound<false>(
            *range_lo, *range_hi, range_sense, row_idx, valid_end, end_boundary,
            boundary_end, chunk_idx, prev);
          prev.end = window_end;
        }
        frame_end_data[chunk_idx] = window_end;
      }
      break;
    case WindowBoundary::EXPR_PRECEDING_GROUPS:
    case WindowBoundary::EXPR_FOLLOWING_GROUPS: {
      // In GROUPS mode, the offset is an integer indicating that the frame
      // starts or ends that many peer groups before or after the current row's
      // peer group, where a peer group is a group of rows that are equivalent
      // according to the window's ORDER BY clause.
      const auto peer_begin_data =
        FlatVector::GetData<const idx_t>(bounds.data[PEER_BEGIN]);
      GroupBound bound;
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx) {
        const auto offset =
          GroupOffset(boundary_end, chunk_idx,
                      end_boundary == WindowBoundary::EXPR_PRECEDING_GROUPS) +
          1;
        frame_end_data[chunk_idx] = FindGroup(
          partition_begin_data[chunk_idx], partition_end_data[chunk_idx],
          peer_begin_data[chunk_idx], offset, bound);
      }
      break;
    }
    case WindowBoundary::UNBOUNDED_PRECEDING:
    case WindowBoundary::INVALID:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported window end boundary"));
  }

  ClampFrame(count, frame_end_data, partition_begin_data, partition_end_data);
}

}  // namespace duckdb
