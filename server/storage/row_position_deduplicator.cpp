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

#include "server/storage/row_position_deduplicator.hpp"

#include <bit>
#include <limits>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/storage/row_position.hpp"

namespace sdb::connector {
namespace {

constexpr uint32_t kWordBits = RowPositions::kWordDocs;
constexpr uint32_t kPageShift = irs::DocumentMask::kChunkShift;
constexpr uint32_t kPageLow = (uint32_t{1} << kPageShift) - 1;
static_assert(kPageShift <= kRowPositionDocBits);

}  // namespace

RowPositionDeduplicator::RowPositionDeduplicator(
  std::span<const irs::SegmentView> view)
  : _segments{static_cast<uint32_t>(view.size())},
    _first_page{irs::MakeTrackedArray<uint32_t>(_segments + 1)} {
  for (uint32_t segment = 0; segment != _segments; ++segment) {
    const uint32_t docs = view[segment].Docs();
    _first_page[segment + 1] =
      _first_page[segment] + ((docs + kPageLow) >> kPageShift);
  }
  _pages = irs::MakeTrackedArray<std::atomic<Bitset*>>(_first_page[_segments]);
}

RowPositionDeduplicator::~RowPositionDeduplicator() {
  for (uint32_t page = 0; page != _first_page[_segments]; ++page) {
    if (auto* bits = _pages[page].load(std::memory_order_relaxed)) {
      irs::DocumentMaskBuilder::BitsetFree{}(bits);
    }
  }
}

uint64_t* RowPositionDeduplicator::WordsOf(uint32_t segment,
                                           irs::doc_id_t doc) {
  SDB_ASSERT(segment < _segments);
  const auto page = _first_page[segment] + (doc >> kPageShift);
  SDB_ASSERT(page < _first_page[segment + 1]);
  auto& slot = _pages[page];
  auto* bits = slot.load(std::memory_order_acquire);
  if (!bits) {
    auto fresh = irs::DocumentMaskBuilder::NewBitset();
    if (slot.compare_exchange_strong(bits, fresh.get(),
                                     std::memory_order_acq_rel,
                                     std::memory_order_acquire)) {
      bits = fresh.release();
    }
  }
  return irs::DocumentMaskBuilder::Words(*bits);
}

duckdb::idx_t RowPositionDeduplicator::Register(duckdb::DataChunk& chunk,
                                                duckdb::idx_t rowid) {
  const auto count = chunk.size();
  const RowPositions positions{chunk.data[rowid], count};
  duckdb::SelectionVector keep;
  duckdb::idx_t kept = 0;
  auto cached = std::numeric_limits<uint64_t>::max();
  uint64_t* words = nullptr;
  for (duckdb::idx_t i = 0; i < count;) {
    const auto [first, docs, end] = positions.WordAt(i);
    const uint32_t doc = RowPositionDoc(first);
    if (const auto page = first >> kPageShift; page != cached) {
      words = WordsOf(RowPositionIndex(first), doc);
      cached = page;
    }
    auto seen =
      docs & std::atomic_ref{words[(doc & kPageLow) / kWordBits]}.fetch_or(
               docs, std::memory_order_relaxed);
    const bool all_new =
      seen == 0 && static_cast<uint32_t>(std::popcount(docs)) == end - i;
    if (all_new && !keep.IsSet()) {
      kept += end - i;
      i = end;
      continue;
    }
    if (!keep.IsSet()) {
      keep.Initialize(count);
      for (duckdb::idx_t j = 0; j < kept; ++j) {
        keep.set_index(j, j);
      }
    }
    for (; i < end; ++i) {
      const auto bit = uint64_t{1} << positions[i] % kWordBits;
      keep.set_index(kept, i);
      kept += (seen & bit) == 0;
      seen |= bit;
    }
  }
  if (kept != count) {
    chunk.Slice(keep, kept);
  }
  return kept;
}

void RowPositionDeduplicator::Register(uint32_t segment, irs::doc_id_t doc) {
  auto& word = WordsOf(segment, doc)[(doc & kPageLow) / kWordBits];
  std::atomic_ref{word}.fetch_or(uint64_t{1} << doc % kWordBits,
                                 std::memory_order_relaxed);
}

irs::DocRemovalBuilder RowPositionDeduplicator::Positions() && {
  irs::DocRemovalBuilder positions;
  for (uint32_t segment = 0; segment != _segments; ++segment) {
    const auto first = _first_page[segment];
    for (auto page = first; page != _first_page[segment + 1]; ++page) {
      if (irs::DocumentMaskBuilder::BitsetPtr bits{
            _pages[page].exchange(nullptr, std::memory_order_relaxed)}) {
        positions.Group(segment).AppendBitset(
          static_cast<uint16_t>(page - first), std::move(bits));
      }
    }
  }
  return positions;
}

}  // namespace sdb::connector
