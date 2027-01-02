////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "server/function/aggregate/executor.hpp"
#include "server/function/window/index_sort.hpp"
#include "server/function/window/wavelet.hpp"

namespace duckdb {

class WindowOrderIndex final : public WindowIndexSort {
 public:
  enum class Use : uint8_t {
    COMPARE_PEERS,
    RANK_PEERS,
    RANK_ROWS,
    SELECT_ROWS,
    RANK_AND_SELECT_ROWS,
  };

  class Local : public WindowIndexSort::Local {
   public:
    Local(ExecutionContext& context, WindowOrderIndex& index);

    void SinkValues(ExecutionContext& context, DataChunk& chunk,
                    const Vector& values, idx_t row_idx,
                    InterruptState& interrupt);

   private:
    WindowOrderIndex& index;
    SelectionVector counted;
  };

  WindowOrderIndex(ClientContext& client,
                   const std::vector<BoundOrderByNode>& orders,
                   std::vector<column_t> order_idx, idx_t count, Use use,
                   bool skips_nulls = false);

  void Build(ExecutionContext& context, InterruptState& interrupt);

  idx_t Place(const idx_t row) const {
    return ResolveIndex([&]<typename E> IRS_FORCE_INLINE -> idx_t {
      return std::get<Places<E>>(places).by_row[row];
    });
  }

  //! The rank of the row within the range, beginning with 1
  idx_t Rank(idx_t lower, idx_t upper, idx_t row) const;

  //! The end of the row's peers within the range
  idx_t PeerEnd(idx_t lower, idx_t upper, idx_t row) const;

  //! The n-th row of the frames, beginning with 1, counted from their begin or
  //! from their end, or INVALID_INDEX if they have fewer rows
  idx_t SelectNth(std::span<const FrameBounds> frames, idx_t n,
                  bool from_end) const;

  //! The row of the frame that is so many places behind the row, or before it
  std::optional<idx_t> SelectFrom(const FrameBounds& frame, idx_t row,
                                  int64_t offset) const;

 private:
  static constexpr idx_t kScannedRows = STANDARD_VECTOR_SIZE;

  template<typename E>
  struct Places {
    const E* AtLevel(const idx_t level) const {
      if (level) {
        return AfterLevel(level - 1);
      }
      return (counted.empty() ? by_row : counted).data();
    }
    auto* AfterLevel(this auto& self, const idx_t level) {
      return (level % 2 == 0 ? self.even : self.odd).data();
    }

    irs::ScratchVector<E> rows;
    irs::ScratchVector<E> by_row;
    irs::ScratchVector<E> counted;
    irs::ScratchVector<E> even;
    irs::ScratchVector<E> odd;
  };

  template<typename E>
  std::span<const E> Counted(const WindowWavelet::Range& range) const {
    return {std::get<Places<E>>(places).AtLevel(0) + range.begin,
            range.end - range.begin};
  }

  idx_t RowAt(const idx_t place) const {
    return ResolveIndex([&]<typename E> IRS_FORCE_INLINE -> idx_t {
      return std::get<Places<E>>(places).rows[place];
    });
  }

  bool HasPeers() const {
    return use == Use::COMPARE_PEERS || use == Use::RANK_PEERS;
  }
  bool KeepsPlaces() const { return use != Use::SELECT_ROWS; }
  bool KeepsRows() const {
    return use == Use::SELECT_ROWS || use == Use::RANK_AND_SELECT_ROWS;
  }

  bool NeedsWavelet() const {
    return KeepsRows() ||
           (use != Use::COMPARE_PEERS && row_count > kScannedRows);
  }

  void Allocate(idx_t count) final;
  void BuildBlocks(const Blocks& blocks) final;
  void FinishBlocks(const Blocks& blocks) final;
  void Finish() final;

  template<typename E>
  void PlaceRows(idx_t place, std::span<const E> rows);
  idx_t CountBefore(const WindowWavelet::Range& range, idx_t place) const;
  std::optional<idx_t> SelectNear(idx_t place, bool is_behind) const;
  idx_t PlaceFrom(const WindowWavelet::Range& range, idx_t limit) const;
  idx_t PlaceBelow(const WindowWavelet::Range& range, idx_t limit) const;

  const Use use;
  idx_t row_count = 0;
  idx_t counted_count = 0;
  WindowWavelet wavelet;
  std::tuple<Places<uint32_t>, Places<uint64_t>> places;
  irs::ScratchVector<uint8_t> deltas;
  irs::TrackedVector<idx_t> task_deltas;
};

}  // namespace duckdb
