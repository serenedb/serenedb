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

#include "server/function/window/order_index.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <limits>
#include <numeric>
#include <span>

#include "iresearch/utils/containers/free_memory.hpp"
#include "server/function/window/collection.hpp"
#include "server/function/window/counted_rows.hpp"

namespace duckdb {

WindowOrderIndex::Local::Local(ExecutionContext& context,
                               WindowOrderIndex& index)
  : WindowIndexSort::Local(context, index), index(index) {
  if (index.wavelet.included.Size()) {
    counted.Initialize();
  }
}

void WindowOrderIndex::Local::SinkValues(ExecutionContext& context,
                                         DataChunk& chunk, const Vector& values,
                                         const idx_t row_idx,
                                         InterruptState& interrupt) {
  auto& included = index.wavelet.included;
  if (!included.Size()) {
    Sink(context, chunk, row_idx, nullptr, 0, interrupt);
    return;
  }
  WindowCountedRows rows(chunk.size());
  rows.KeepValid(values);
  rows.AddTo(included, row_idx);
  if (index.KeepsPlaces()) {
    Sink(context, chunk, row_idx, nullptr, 0, interrupt);
    return;
  }
  const auto count = rows.Select(counted);
  Sink(context, chunk, row_idx, counted, count, interrupt);
}

WindowOrderIndex::WindowOrderIndex(ClientContext& client,
                                   const std::vector<BoundOrderByNode>& orders,
                                   std::vector<column_t> order_idx,
                                   const idx_t count, const Use use,
                                   const bool skips_nulls)
  : WindowIndexSort(client, orders, std::move(order_idx), count,
                    use != Use::COMPARE_PEERS && use != Use::RANK_PEERS),
    use(use),
    wavelet(count) {
  if (skips_nulls) {
    wavelet.included = irs::RankBitVector(count, allocator);
  }
}

void WindowOrderIndex::Build(ExecutionContext& context,
                             InterruptState& interrupt) {
  Finalize(context, interrupt);
  if (!NeedsWavelet()) {
    return;
  }
  ResolveIndex([&]<typename E> {
    auto& data = std::get<Places<E>>(places);
    wavelet.Build(context.client, data, [&] {
      irs::containers::FreeMemory(data.even);
      irs::containers::FreeMemory(data.odd);
    });
  });
}

void WindowOrderIndex::Allocate(const idx_t count) {
  row_count = count;
  wavelet.FinishIncluded();
  const auto payload_count = wavelet.included.Size();
  counted_count = payload_count ? wavelet.included.Rank1(payload_count) : count;
  ResolveIndex([&]<typename E> {
    auto& data = std::get<Places<E>>(places);
    if (KeepsRows()) {
      data.rows = irs::ScratchVector<E>(row_count, allocator);
    }
    if (KeepsPlaces()) {
      data.by_row = irs::ScratchVector<E>(row_count, allocator);
    }
    if (!KeepsPlaces() || payload_count) {
      data.counted = irs::ScratchVector<E>(counted_count, allocator);
    }
  });
  if (HasPeers()) {
    deltas = irs::ScratchVector<uint8_t>(count, allocator);
    task_deltas.resize(Tasks());
  }
}

void WindowOrderIndex::BuildBlocks(const Blocks& blocks) {
  if (!HasPeers()) {
    ResolveIndex([&]<typename E> {
      ScanColumn<E>(IndexColumn(), blocks,
                    [&](const idx_t place, std::span<const E> rows) {
                      PlaceRows(place, rows);
                    });
    });
    return;
  }

  if (!blocks.begin) {
    // First block, so set up initial delta
    deltas[0] = 0;
  }

  WindowDeltaScanner(
    *sorted, blocks.begin, blocks.end, key_columns, key_columns.size(),
    [&](const idx_t row_idx, DataChunk& prev, DataChunk& curr,
        const idx_t ndistinct, SelectionVector& distinct,
        const SelectionVector& matching) {
      // Same as previous - token delta is 0
      const auto count = std::min<idx_t>(prev.size(), curr.size());
      const auto nmatch = count - ndistinct;
      for (idx_t j = 0; j < nmatch; ++j) {
        auto scan_idx = matching.get_index(j);
        deltas[scan_idx + row_idx] = 0;
      }

      // Different value - token delta is 1
      for (idx_t j = 0; j < ndistinct; ++j) {
        auto scan_idx = distinct.get_index(j);
        deltas[scan_idx + row_idx] = 1;
      }
      task_deltas[blocks.task] += ndistinct;
    });
}

template<typename E>
void WindowOrderIndex::PlaceRows(const idx_t place,
                                 const std::span<const E> rows) {
  auto& data = std::get<Places<E>>(places);
  if (!data.rows.empty()) {
    absl::c_copy(rows, data.rows.data() + place);
  }
  if (!data.by_row.empty()) {
    for (idx_t i = 0; i < rows.size(); ++i) {
      data.by_row[rows[i]] = static_cast<E>(place + i);
    }
  }
  if (!data.counted.empty()) {
    const auto& included = wavelet.included;
    irs::Resolve(included.Size() != 0, [&]<bool INCLUDED> {
      for (idx_t i = 0; i < rows.size(); ++i) {
        idx_t row = rows[i];
        if constexpr (INCLUDED) {
          if (!included.Contains(row)) {
            continue;
          }
          row = included.Rank1(row);
        }
        data.counted[row] = static_cast<E>(place + i);
      }
    });
  }
}

void WindowOrderIndex::FinishBlocks(const Blocks& blocks) {
  if (!HasPeers()) {
    return;
  }
  ResolveIndex([&]<typename E> {
    const auto by_row = std::get<Places<E>>(places).by_row.data();
    auto place = static_cast<E>(std::accumulate(
      task_deltas.begin(), task_deltas.begin() + blocks.task, idx_t(0)));
    ScanColumn<E>(IndexColumn(), blocks,
                  [&](const idx_t row, std::span<const E> rows) {
                    const auto differs = deltas.data() + row;
                    for (idx_t i = 0; i < rows.size(); ++i) {
                      place += differs[i];
                      by_row[rows[i]] = place;
                    }
                  });
  });
}

void WindowOrderIndex::Finish() {
  irs::containers::FreeMemory(deltas);
  if (!NeedsWavelet()) {
    return;
  }
  const auto last_place = HasPeers() ? absl::c_accumulate(task_deltas, idx_t(0))
                                     : row_count - (row_count != 0);
  wavelet.Allocate(counted_count, last_place, allocator);
  ResolveIndex([&]<typename E> {
    auto& data = std::get<Places<E>>(places);
    data.even = irs::ScratchVector<E>(counted_count, allocator);
    data.odd = irs::ScratchVector<E>(counted_count, allocator);
  });
}

idx_t WindowOrderIndex::Rank(const idx_t lower, const idx_t upper,
                             const idx_t row) const {
  if (lower >= upper) {
    return 1;
  }
  return CountBefore(wavelet.RangeOf({lower, upper}), Place(row)) + 1;
}

idx_t WindowOrderIndex::PeerEnd(const idx_t lower, const idx_t upper,
                                const idx_t row) const {
  if (lower >= upper) {
    return lower;
  }
  return lower + CountBefore(wavelet.RangeOf({lower, upper}), Place(row) + 1);
}

idx_t WindowOrderIndex::CountBefore(const WindowWavelet::Range& range,
                                    const idx_t place) const {
  const auto count = range.end - range.begin;
  if (count > kScannedRows) {
    return count == row_count && !HasPeers()
             ? place
             : wavelet.matrix.CountLess(range, place);
  }
  return ResolveIndex([&]<typename E> -> idx_t {
    const auto limit = static_cast<E>(place);
    E before = 0;
    for (const auto counted : Counted<E>(range)) {
      before += counted < limit;
    }
    return before;
  });
}

idx_t WindowOrderIndex::SelectNth(std::span<const FrameBounds> frames,
                                  const idx_t n, const bool from_end) const {
  D_ASSERT(n != 0);
  WindowWavelet::Ranges ranges;
  const auto count = wavelet.FrameRanges(frames, ranges);
  if (n > count) {
    return DConstants::INVALID_INDEX;
  }
  const auto rank = from_end ? count - n : n - 1;
  if (count == row_count) {
    return RowAt(rank);
  }
  if (frames.size() == 1 && count <= kScannedRows) {
    if (rank == 0) {
      return RowAt(PlaceFrom(ranges[0], 0));
    }
    if (rank == count - 1) {
      return RowAt(PlaceBelow(ranges[0], row_count));
    }
  }
  return RowAt(wavelet.matrix.Select(ranges, frames.size(), rank));
}

std::optional<idx_t> WindowOrderIndex::SelectFrom(const FrameBounds& frame,
                                                  const idx_t row,
                                                  const int64_t offset) const {
  D_ASSERT(offset != 0);
  if (frame.start >= frame.end) {
    return std::nullopt;
  }
  const auto range = wavelet.RangeOf(frame);
  const auto count = range.end - range.begin;
  const bool is_behind = offset > 0;
  if (offset == 1 || offset == -1) {
    static constexpr idx_t kNearDistance = 8;
    if (count == counted_count && row_count <= kNearDistance * count) {
      if (const auto near = SelectNear(Place(row), is_behind)) {
        return near;
      }
    }
    if (count <= kScannedRows) {
      const auto place = is_behind ? PlaceFrom(range, Place(row) + 1)
                                   : PlaceBelow(range, Place(row));
      if (place == DConstants::INVALID_INDEX) {
        return std::nullopt;
      }
      return RowAt(place);
    }
  }
  const auto counted = CountBefore(range, Place(row) + is_behind);
  const auto distance = is_behind ? static_cast<idx_t>(offset)
                                  : idx_t(0) - static_cast<idx_t>(offset);
  if (distance > (is_behind ? count - counted : counted)) {
    return std::nullopt;
  }
  const auto n = is_behind ? counted + distance - 1 : counted - distance;
  const auto place =
    count == row_count ? n : wavelet.matrix.Select(std::array{range}, 1, n);
  return RowAt(place);
}

std::optional<idx_t> WindowOrderIndex::SelectNear(const idx_t place,
                                                  const bool is_behind) const {
  static constexpr idx_t kNearPlaces = 16;
  const auto last =
    std::min(kNearPlaces, is_behind ? row_count - 1 - place : place);
  const auto& included = wavelet.included;
  return ResolveIndex([&]<typename E> -> std::optional<idx_t> {
    const auto* const rows = std::get<Places<E>>(places).rows.data();
    for (idx_t i = 1; i <= last; ++i) {
      const idx_t row = rows[is_behind ? place + i : place - i];
      if (!included.Size() || included.Contains(row)) {
        return row;
      }
    }
    return std::nullopt;
  });
}

idx_t WindowOrderIndex::PlaceFrom(const WindowWavelet::Range& range,
                                  const idx_t limit) const {
  return ResolveIndex([&]<typename E> -> idx_t {
    static constexpr auto kNone = std::numeric_limits<E>::max();
    const auto from = static_cast<E>(limit);
    E first = kNone;
    for (const auto place : Counted<E>(range)) {
      first = std::min(first, place >= from ? place : kNone);
    }
    return first == kNone ? DConstants::INVALID_INDEX : first;
  });
}

idx_t WindowOrderIndex::PlaceBelow(const WindowWavelet::Range& range,
                                   const idx_t limit) const {
  return ResolveIndex([&]<typename E> -> idx_t {
    const auto below = static_cast<E>(limit);
    E end = 0;
    for (const auto place : Counted<E>(range)) {
      end = std::max(end, place < below ? static_cast<E>(place + 1) : E(0));
    }
    return end == 0 ? DConstants::INVALID_INDEX : end - 1;
  });
}

}  // namespace duckdb
