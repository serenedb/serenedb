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

#include <absl/strings/str_cat.h>

#include <array>
#include <bit>

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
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

[[noreturn]] static IRS_NO_INLINE void ThrowInvalidRowsOffset(
  const bool preceding, const int errcode, const std::string_view problem) {
  THROW_SQL_ERROR(ERR_CODE(errcode),
                  ERR_MSG("Window ROWS ", preceding ? "PRECEDING" : "FOLLOWING",
                          " expression cannot be ", problem));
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
                                 const idx_t chunk_idx, const idx_t prev) {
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
  const auto hint = std::min(std::max(prev, order_begin), order_end);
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
                            const idx_t chunk_idx, const idx_t prev) {
  return irs::Resolve<NumericTypes::With<interval_t>>(
    boundary.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      return FindTypedRangeBound<T, OP, FROM>(range_lo, range_hi, order_begin,
                                              order_end, range, boundary,
                                              chunk_idx, prev);
    });
}

template<bool FROM>
static idx_t FindOrderedRangeBound(
  WindowCursor& range_lo, WindowCursor& range_hi, const OrderType range_sense,
  const idx_t order_begin, const idx_t order_end, const WindowBoundary range,
  WindowInputExpression& boundary, const idx_t chunk_idx, const idx_t prev) {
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
    const auto add = [&](const WindowBoundary boundary,
                         const WindowBounds peers) {
      switch (boundary) {
        case WindowBoundary::CURRENT_ROW_RANGE:
        case WindowBoundary::CURRENT_ROW_GROUPS:
          result.insert(peers);
          break;
        case WindowBoundary::EXPR_PRECEDING_RANGE:
        case WindowBoundary::EXPR_FOLLOWING_RANGE:
          result.insert(peers);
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
    };
    add(wexpr.WindowStart(), PEER_BEGIN);
    add(wexpr.WindowEnd(), PEER_END);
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

template<bool BEGIN>
void WindowBoundariesState::ValidBound(idx_t row_idx, const idx_t count,
                                       bool is_jump) {
  const auto begin_data = FlatVector::GetData<const idx_t>(
    bounds.data[BEGIN ? PARTITION_BEGIN : VALID_BEGIN]);
  const auto end_data =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_END]);
  auto valid_data = FlatVector::Writer<idx_t>(
    bounds.data[BEGIN ? VALID_BEGIN : VALID_END], count);
  auto& bound = BEGIN ? valid_start : valid_end;

  // OVER()
  D_ASSERT(partition_count + order_count != 0);
  D_ASSERT(range);

  for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx, ++row_idx) {
    const auto is_same_partition = !partition_mask.RowIsValidUnsafe(row_idx);

    if (!is_same_partition || is_jump) {
      is_jump = false;
      // Find valid ordering values for the new partition
      // so we can exclude NULLs from RANGE expression computations
      const auto begin = begin_data[chunk_idx];
      const auto end = end_data[chunk_idx];
      bound = BEGIN ? begin : end;
      if (begin < end && range->CellIsNull(0, BEGIN ? begin : end - 1)) {
        idx_t n = 1;
        bound = BEGIN ? FindNextStart(order_mask, begin + 1, end, n)
                      : FindPrevStart(order_mask, begin, end, n);
      }
    }

    valid_data.WriteValue(bound);
  }
}

template<bool BEGIN>
void WindowBoundariesState::FrameBound(idx_t row_idx, const idx_t count,
                                       WindowInputExpression& boundary) {
  constexpr auto kFrame = BEGIN ? FRAME_BEGIN : FRAME_END;
  constexpr auto kPeers = BEGIN ? PEER_BEGIN : PEER_END;
  constexpr idx_t kAfterRow = BEGIN ? 0 : 1;
  const auto kind = BEGIN ? start_boundary : end_boundary;
  const auto partition_begin =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_BEGIN]);
  const auto partition_end =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_END]);
  const auto frame = FlatVector::GetDataMutable<idx_t>(bounds.data[kFrame]);

  switch (kind) {
    case WindowBoundary::UNBOUNDED_PRECEDING:
    case WindowBoundary::UNBOUNDED_FOLLOWING:
      if (BEGIN != (kind == WindowBoundary::UNBOUNDED_PRECEDING)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unsupported window boundary"));
      }
      bounds.data[kFrame].Reference(
        bounds.data[BEGIN ? PARTITION_BEGIN : PARTITION_END]);
      // No need to clamp
      return;
    case WindowBoundary::CURRENT_ROW_RANGE:
    case WindowBoundary::CURRENT_ROW_GROUPS:
      // in RANGE or GROUPS mode it means that the frame starts or ends with the
      // current row's first or last peer in the ORDER BY ordering
      bounds.data[kFrame].Reference(bounds.data[kPeers]);
      // Peers are inside the partition, no need to clamp
      return;
    case WindowBoundary::CURRENT_ROW_ROWS:
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx) {
        frame[chunk_idx] = row_idx + chunk_idx + kAfterRow;
      }
      break;
    case WindowBoundary::EXPR_PRECEDING_ROWS:
    case WindowBoundary::EXPR_FOLLOWING_ROWS:
      irs::ResolveFlags(
        {kind == WindowBoundary::EXPR_PRECEDING_ROWS},
        [&]<bool PRECEDING> IRS_FORCE_INLINE {
          const auto most = UnsafeNumericCast<int64_t>(input_size);
          for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx) {
            if (boundary.CellIsNull(chunk_idx)) {
              ThrowInvalidRowsOffset(PRECEDING, ERRCODE_NULL_VALUE_NOT_ALLOWED,
                                     "NULL");
            }
            const auto offset = boundary.GetCell<int64_t>(chunk_idx);
            if (offset < 0) {
              ThrowInvalidRowsOffset(
                PRECEDING, ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
                "negative");
            }
            const auto row =
              static_cast<int64_t>(row_idx + chunk_idx + kAfterRow);
            frame[chunk_idx] = UnsafeNumericCast<idx_t>(
              PRECEDING ? std::max<int64_t>(row - offset, 0)
                        : row + std::min(offset, most));
          }
        });
      break;
    case WindowBoundary::EXPR_PRECEDING_RANGE:
    case WindowBoundary::EXPR_FOLLOWING_RANGE: {
      if (range_lo.get() != range.get()) {
        range_lo = range.get();
        range_hi = range_lo->Copy();
      }
      const auto peers = FlatVector::GetData<const idx_t>(bounds.data[kPeers]);
      const auto valid_begin =
        FlatVector::GetData<const idx_t>(bounds.data[VALID_BEGIN]);
      const auto valid_end =
        FlatVector::GetData<const idx_t>(bounds.data[VALID_END]);
      irs::ResolveFlags(
        {kind == WindowBoundary::EXPR_PRECEDING_RANGE},
        [&]<bool PRECEDING> IRS_FORCE_INLINE {
          idx_t partition = DConstants::INVALID_INDEX;
          idx_t bound = 0;
          for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx) {
            if (boundary.CellIsNull(chunk_idx)) {
              frame[chunk_idx] = peers[chunk_idx];
              continue;
            }
            if (partition != partition_begin[chunk_idx]) {
              partition = partition_begin[chunk_idx];
              bound = (BEGIN ? valid_begin : valid_end)[chunk_idx];
            }
            const auto row = row_idx + chunk_idx;
            const auto order_begin = PRECEDING ? valid_begin[chunk_idx]
                                     : BEGIN   ? peers[chunk_idx]
                                               : row;
            const auto order_end = !PRECEDING ? valid_end[chunk_idx]
                                   : BEGIN    ? row + 1
                                              : peers[chunk_idx];
            bound = FindOrderedRangeBound<BEGIN>(
              *range_lo, *range_hi, range_sense, order_begin, order_end, kind,
              boundary, chunk_idx, bound);
            frame[chunk_idx] = bound;
          }
        });
      break;
    }
    case WindowBoundary::EXPR_PRECEDING_GROUPS:
    case WindowBoundary::EXPR_FOLLOWING_GROUPS: {
      // In GROUPS mode, the offset is an integer indicating that the frame
      // starts or ends that many peer groups before or after the current row's
      // peer group, where a peer group is a group of rows that are equivalent
      // according to the window's ORDER BY clause.
      const auto peer_begin =
        FlatVector::GetData<const idx_t>(bounds.data[PEER_BEGIN]);
      GroupBound bound;
      for (idx_t chunk_idx = 0; chunk_idx < count; ++chunk_idx) {
        const auto offset = GroupOffset(
          boundary, chunk_idx, kind == WindowBoundary::EXPR_PRECEDING_GROUPS);
        frame[chunk_idx] =
          FindGroup(partition_begin[chunk_idx], partition_end[chunk_idx],
                    peer_begin[chunk_idx], offset + int64_t{kAfterRow}, bound);
      }
      break;
    }
    case WindowBoundary::INVALID:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported window boundary"));
  }

  ClampFrame(count, frame, partition_begin, partition_end);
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
    ValidBound<true>(row_idx, count, is_jump);
  }
  if (required.count(VALID_END)) {
    ValidBound<false>(row_idx, count, is_jump);
  }
  if (required.count(FRAME_BEGIN)) {
    FrameBound<true>(row_idx, count, boundary_start);
  }
  if (required.count(FRAME_END)) {
    FrameBound<false>(row_idx, count, boundary_end);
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

}  // namespace duckdb
