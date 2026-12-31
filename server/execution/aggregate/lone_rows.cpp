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

#include "server/execution/aggregate/lone_rows.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cmath>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/execution/collection/tuple_data_iterator.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"

namespace irs {
namespace {

using duckdb::hash_t;
using duckdb::PackedBins;
using duckdb::TupleDataChunkIterator;
using duckdb::TupleDataPinProperties;
using duckdb::ValidityMask;

constexpr size_t kMaskBits = ValidityMask::BITS_PER_VALUE;

}  // namespace

LoneRows::LoneRows(duckdb::ClientContext& context,
                   const duckdb::TupleDataLayout& layout)
  : _context{context},
    _hash_offset{layout.GetOffsets()[layout.ColumnCount() - 1]} {}

template<typename T>
std::span<T> LoneRows::Reserve(duckdb::AllocatedData& data, size_t count) {
  if (const size_t bytes = count * sizeof(T); data.GetSize() < bytes) {
    data.Reset();
    data = duckdb::BufferAllocator::Get(_context).TryAllocateHuge(bytes);
  }
  return {reinterpret_cast<T*>(data.get()), count};
}

bool LoneRows::Find(duckdb::TupleDataCollection& rows, RowsPerGroup& known) {
  _rows = rows.Count();
  if (!known.IsKnown() &&
      !RowsPerGroup::LeavesLoneRows(SampleRowsPerGroup(rows))) {
    return false;
  }
  CountRows(rows);
  if (_lone_rows < SharedCount()) {
    known.NoteFewLoneRows();
    return false;
  }
  SDB_IF_FAILURE("irs::LoneRowsFound") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("irs::LoneRowsFound"));
  }
  return true;
}

double LoneRows::SampleRowsPerGroup(duckdb::TupleDataCollection& rows) {
  SDB_IF_FAILURE("irs::LoneRowsSampleErrs") { return 1; }
  constexpr double kExpectedPairs = 16;
  const auto all_rows = static_cast<double>(_rows);
  const double wanted = std::sqrt(2 * kExpectedPairs * all_rows);
  const auto step_end = static_cast<uint32_t>(2 * all_rows / wanted) + 1;
  _sampled_keys.Start(static_cast<size_t>(2 * wanted));
  _random.SetSeed(_rows);
  size_t sampled_rows = 0;
  size_t next = _random.NextRandomInteger(0, step_end);
  TupleDataChunkIterator iterator(
    rows, TupleDataPinProperties::UNPIN_AFTER_DONE, false);
  const auto* const locations = iterator.GetRowLocations();
  do {
    const size_t count = iterator.GetCurrentChunkCount();
    for (; next < count; next += _random.NextRandomInteger(1, step_end)) {
      _sampled_keys.Add(duckdb::Load<hash_t>(locations[next] + _hash_offset));
      ++sampled_rows;
    }
    next -= count;
  } while (iterator.Next());
  const double draws =
    DrawsForDistinct(static_cast<double>(sampled_rows), all_rows);
  return all_rows /
         ValuesForDistinct(static_cast<double>(_sampled_keys.Count()), draws,
                           all_rows);
}

void LoneRows::CountRows(duckdb::TupleDataCollection& rows) {
  constexpr size_t kLeastBinsPerRow = 8;
  constexpr size_t kMostBins = size_t{1} << 32;
  constexpr size_t kBlockRows = 256;
  const size_t bin_count =
    std::min(std::bit_ceil(kLeastBinsPerRow * _rows), kMostBins);
  const auto counts =
    Reserve<PackedBins::Word>(_words, bin_count / PackedBins::BINS_PER_WORD);
  absl::c_fill(counts, 0);
  const auto hash_offset = _hash_offset;
  const auto mask = bin_count - 1;
  auto* const words = counts.data();
  auto* bins = Reserve<uint32_t>(_bins, _rows + kMaskBits).data();
  TupleDataChunkIterator iterator(
    rows, TupleDataPinProperties::UNPIN_AFTER_DONE, false);
  const auto* const locations = iterator.GetRowLocations();
  do {
    _context.InterruptCheck();
    const size_t count = iterator.GetCurrentChunkCount();
    for (size_t begin = 0; begin < count; begin += kBlockRows) {
      const size_t end = std::min(begin + kBlockRows, count);
      for (size_t i = begin; i < end; ++i) {
        const auto hash = duckdb::Load<hash_t>(locations[i] + hash_offset);
        bins[i] = static_cast<uint32_t>(hash & mask);
        __builtin_prefetch(words + bins[i] / PackedBins::BINS_PER_WORD, 1);
      }
      for (size_t i = begin; i < end; ++i) {
        PackedBins::AddRow(words, bins[i]);
      }
    }
    bins += count;
  } while (iterator.Next());
  std::fill_n(bins, kMaskBits, 0);
  _lone_rows = PackedBins::CountLoneRows(counts);
}

size_t LoneRows::SelectShared(size_t offset, size_t count,
                              duckdb::SelectionVector& shared,
                              duckdb::SelectionVector* lone) const {
  using simd::I32x8;
  using simd::U32x8;
  constexpr uint32_t kBinsPerHalf = PackedBins::BINS_PER_WORD / 2;
  constexpr size_t kLanes = simd::kLanes<U32x8>;
  static_assert(std::endian::native == std::endian::little);
  SDB_ASSERT(count != 0 && offset + count <= _rows);
  const auto* const halves = reinterpret_cast<const uint32_t*>(_words.get());
  const auto* const bins =
    reinterpret_cast<const uint32_t*>(_bins.get()) + offset;
  duckdb::validity_t mask[ValidityMask::STANDARD_ENTRY_COUNT];
  for (size_t begin = 0; begin < count; begin += kMaskBits) {
    duckdb::validity_t word = 0;
    for (size_t i = 0; i < kMaskBits; i += kLanes) {
      const auto lanes = simd::Load<U32x8>(bins + begin + i);
      const auto loads =
        simd::Gather(halves, std::bit_cast<I32x8>(U32x8{lanes / kBinsPerHalf}));
      const auto seen_twice = std::bit_cast<I32x8>(
        loads << (2 * (kBinsPerHalf - 1 - lanes % kBinsPerHalf)));
      word |= duckdb::validity_t{simd::MoveMask(seen_twice < 0)} << i;
    }
    mask[begin / kMaskBits] = word;
  }
  const size_t last = (count - 1) / kMaskBits;
  const auto rows_of_last =
    ValidityMask::EntryWithValidBits(count - last * kMaskBits);
  mask[last] &= rows_of_last;
  const size_t shared_count = shared.SelectMask(mask, count);
  if (lone) {
    for (size_t i = 0; i <= last; ++i) {
      mask[i] = ~mask[i];
    }
    mask[last] &= rows_of_last;
    lone->SelectMask(mask, count);
  }
  return shared_count;
}

}  // namespace irs
