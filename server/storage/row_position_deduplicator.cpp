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

#include <array>
#include <bit>
#include <limits>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/storage/row_position.hpp"

namespace sdb::connector {
namespace {

constexpr uint32_t kWordBits = irs::BitsRequired<uint64_t>();
constexpr uint32_t kPageShift = irs::DocumentMask::kChunkShift;
constexpr uint32_t kPageLow = (uint32_t{1} << kPageShift) - 1;
static_assert(kPageShift <= kRowPositionDocBits);

using GatheredPositions = std::array<int64_t, STANDARD_VECTOR_SIZE>;

const int64_t* PositionsOf(const duckdb::Vector& rows, duckdb::idx_t count,
                           GatheredPositions& gathered) {
  duckdb::UnifiedVectorFormat format;
  rows.ToUnifiedFormat(format);
  const auto* positions = duckdb::UnifiedVectorFormat::GetData<int64_t>(format);
  if (!format.sel->IsSet()) {
    return positions;
  }
  SDB_ASSERT(count <= gathered.size());
  for (duckdb::idx_t i = 0; i < count; ++i) {
    gathered[i] = positions[format.sel->get_index(i)];
  }
  return gathered.data();
}

bool IsRun(const int64_t* positions, uint32_t count) {
  int64_t other = positions[count - 1] ^ (positions[0] + count - 1);
  if (other == 0) {
    for (uint32_t i = 0; i < count; ++i) {
      other |= positions[i] ^ (positions[0] + i);
    }
  }
  return other == 0;
}

}  // namespace

RowPositionDeduplicator::RowPositionDeduplicator(
  std::span<const irs::SegmentView> view)
  : _segments{static_cast<uint32_t>(view.size())},
    _first_page{std::make_unique<uint32_t[]>(_segments + 1)} {
  for (uint32_t segment = 0; segment != _segments; ++segment) {
    const uint32_t docs = view[segment].Docs();
    _first_page[segment + 1] =
      _first_page[segment] + ((docs + kPageLow) >> kPageShift);
  }
  _pages = std::make_unique<std::atomic<Bitset*>[]>(_first_page[_segments]);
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
  GatheredPositions gathered;
  const auto* const positions = PositionsOf(chunk.data[rowid], count, gathered);
  duckdb::SelectionVector keep;
  duckdb::idx_t kept = 0;
  auto cached = std::numeric_limits<uint64_t>::max();
  uint64_t* words = nullptr;
  for (duckdb::idx_t i = 0; i < count;) {
    const auto first = static_cast<uint64_t>(positions[i]);
    const uint32_t doc = RowPositionDoc(first);
    const auto shift = doc % kWordBits;
    const auto rest = kWordBits - shift;
    uint64_t mask = 0;
    auto end = i;
    if (rest <= count - i && IsRun(positions + i, rest)) {
      mask = ~uint64_t{0} << shift;
      end += rest;
    } else {
      auto position = first;
      do {
        mask |= uint64_t{1} << position % kWordBits;
        ++end;
      } while (end < count &&
               (position = static_cast<uint64_t>(positions[end])) / kWordBits ==
                 first / kWordBits);
    }
    if (const auto page = first >> kPageShift; page != cached) {
      words = WordsOf(RowPositionIndex(first), doc);
      cached = page;
    }
    auto seen =
      mask & std::atomic_ref{words[(doc & kPageLow) / kWordBits]}.fetch_or(
               mask, std::memory_order_relaxed);
    const bool all_new =
      seen == 0 && static_cast<uint32_t>(std::popcount(mask)) == end - i;
    if (all_new && !keep.IsSet()) {
      kept += end - i;
    } else {
      if (!keep.IsSet()) {
        keep.Initialize(count);
        for (duckdb::idx_t j = 0; j < kept; ++j) {
          keep.set_index(j, j);
        }
      }
      for (auto j = i; j < end; ++j) {
        const auto bit = uint64_t{1}
                         << static_cast<uint64_t>(positions[j]) % kWordBits;
        keep.set_index(kept, j);
        kept += (seen & bit) == 0;
        seen |= bit;
      }
    }
    i = end;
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
