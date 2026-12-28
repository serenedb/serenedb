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

#include "iresearch/formats/column/norm_column_reader.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <iresearch/common/allocator.hpp>
#include <span>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr uint32_t kPageShift =
  static_cast<uint32_t>(std::countr_zero(duckdb::PageResidency::kPageSize));
constexpr size_t kCollectRows = 4096;

template<uint32_t Bytes, typename Visit>
void VisitWindow(const NormRegion& region, const NormWindow& window,
                 doc_id_t first, doc_id_t end, Visit& visit) {
  uint32_t row = first - window.first_doc;
  const uint32_t last = end - window.first_doc;
  for (auto slot = FindNormSlot(window, first, 0).slot; slot < window.count;
       ++slot) {
    const auto at = window.RowAt(slot);
    if (at >= last) {
      return;
    }
    const auto doc = window.first_doc + static_cast<doc_id_t>(at);
    const auto region_row = static_cast<uint32_t>(doc - region.first_doc);
    if (at < row) [[unlikely]] {
      region.Corrupt(region_row);
    }
    row = at + 1;
    auto value = region.value;
    if constexpr (Bytes != 0) {
      value = LoadNormSlot<Bytes>(window.slots, slot);
    }
    if (region.exceptions && value >= region.first_code) [[unlikely]] {
      value = region.Exception(region_row, value);
    }
    visit(doc, value);
  }
}

template<typename Visit>
void VisitSparse(const NormRegion& region, doc_id_t first, doc_id_t end,
                 Visit&& visit) {
  const auto windows = region.sparse;
  Resolve<NormSlotBytesAxis>(region.bits, [&]<uint32_t Bytes>() {
    for (auto it = FindNormWindow(windows, first);
         it != windows.end() && it->first_doc < end; ++it) {
      VisitWindow<Bytes>(region, *it, std::max(first, it->first_doc),
                         std::min(end, it->end_doc), visit);
    }
  });
}

}  // namespace

uint32_t ScanNormRows(const byte_type* rows, uint32_t slot, uint32_t count,
                      uint32_t row) noexcept {
  const auto want = simd::U16x8{} + static_cast<uint16_t>(row);
  for (; slot < count; slot += kNormRowLanes) {
    const auto past = simd::MoveMask(std::bit_cast<simd::U8x16>(
      simd::Load<simd::U16x8>(rows + size_t{slot} * sizeof(uint16_t)) >= want));
    if (past != 0) {
      const auto lane = static_cast<uint32_t>(std::countr_zero(past)) /
                        static_cast<uint32_t>(sizeof(uint16_t));
      return std::min(slot + lane, count);
    }
  }
  return count;
}

uint32_t NormRegion::Overflow(uint32_t row) const {
  const auto row_at = [&](size_t i) {
    return absl::little_endian::Load32(overflow_rows + i * sizeof(uint32_t));
  };
  const auto at =
    PartitionIndex(0, overflow, [&](size_t i) { return row_at(i) < row; });
  if (at == overflow || row_at(at) != row) [[unlikely]] {
    Corrupt(row);
  }
  return absl::little_endian::Load32(overflow_values + at * sizeof(uint32_t));
}

void ThrowCorruptedNorms(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG(".nrm reader: ", what));
}

void NormRegion::Corrupt(uint32_t row) const {
  ThrowCorruptedNorms(absl::StrCat(
    "norm of doc ", static_cast<uint32_t>(first_doc) + row, " is corrupt"));
}

const byte_type* NormColumnReader::Map(const duckdb::InputFile& file,
                                       uint64_t offset, uint64_t size) {
  auto pinned = file.Pin(offset, size);
  const auto* const bytes = pinned.Ptr();
  if (pinned.IsValid()) {
    _pins.push_back(std::move(pinned));
  }
  return bytes;
}

NormColumnReader::NormColumnReader(field_id id, const NormColumnMeta& meta,
                                   const duckdb::InputFile* file)
  : _file{file},
    _id{id},
    _row_count{meta.row_count},
    _paged{file && file->IsPaged()} {
  SDB_ASSERT(file || absl::c_all_of(meta.regions, [](const auto& m) {
               return NormDataSize(m) == 0;
             }));
  const bool blocks = file && !file->IsMapped();
  containers::SmallVector<duckdb::FileRange, 16> ranges;
  size_t windows = 0;
  for (const auto& m : meta.regions) {
    const auto size = NormDataSize(m);
    if (size == 0) {
      continue;
    }
    windows += m.windows;
    if (blocks) {
      ranges.push_back({.offset = m.file_offset, .size = size});
    } else if (m.windows != 0) {
      ranges.push_back({.offset = m.window_offset,
                        .size = uint64_t{m.windows} * kNormWindowBytes});
    }
    if (m.exceptions != 0) {
      ranges.push_back({.offset = m.table_offset,
                        .size = blocks
                                  ? NormTableSize(m)
                                  : (uint64_t{NormBuckets(m)} + m.overflow) *
                                      sizeof(uint32_t)});
    }
  }
  if (!ranges.empty()) {
    file->Prefetch(std::span{ranges.data(), ranges.size()});
  }
  _sparse.reserve(windows);
  _regions.reserve(meta.regions.size());
  _stats.reserve(meta.regions.size());
  auto first = doc_limits::kMin;
  for (const auto& m : meta.regions) {
    _stats.push_back(m.stats);
    auto& r = _regions.emplace_back();
    r.first_doc = first;
    r.end_doc = first + static_cast<uint32_t>(m.stats.rows);
    r.bits = m.bits;
    r.value = m.value;
    _sum += m.stats.sum;
    _non_zero += m.stats.non_zero;
    first = r.end_doc;
    const uint64_t size = NormDataSize(m);
    if (size == 0) {
      continue;
    }
    const auto* data = Map(*file, m.file_offset, size);
    r.window = _windows.size();
    if (m.windows != 0) {
      OpenWindows(m, data, r);
    } else {
      const uint64_t bytes = m.bits / 8;
      r.base = data - static_cast<uint32_t>(r.first_doc) * bytes;
      const uint64_t window_bytes = (uint64_t{1} << kNormWindowShift) * bytes;
      irs::containers::ReserveMore(_windows, (size - 1) / window_bytes + 1);
      for (uint64_t at = 0; at < size; at += window_bytes) {
        _windows.emplace_back(data + at, std::min(window_bytes, size - at));
      }
    }
    r.windows = _windows.size() - r.window;
    r.first_page = reinterpret_cast<uintptr_t>(data) >> kPageShift;
    r.page = _pages;
    _pages += (reinterpret_cast<uintptr_t>(data + size - 1) >> kPageShift) -
              r.first_page + 1;
    if (m.exceptions == 0) {
      continue;
    }
    const auto buckets = NormBuckets(m);
    const auto* table = Map(*file, m.table_offset, NormTableSize(m));
    r.exceptions = true;
    r.first_code = NormFirstCode(m.bits);
    r.shift = m.shift;
    r.direct = m.exceptions - m.overflow;
    r.overflow = m.overflow;
    r.exception_bytes = m.exception_bytes;
    r.bases = table;
    r.overflow_rows = table + buckets * sizeof(uint32_t);
    r.overflow_values = r.overflow_rows + uint64_t{m.overflow} * 4;
    r.values = r.overflow_values + uint64_t{m.overflow} * 4;
    uint32_t prev = 0;
    for (uint64_t b = 0; b != buckets; ++b) {
      const auto at = absl::little_endian::Load32(r.bases + b * 4);
      if (!(at >= prev && at <= r.direct)) [[unlikely]] {
        ThrowCorruptedNorms(absl::StrCat("norm exceptions index on column id ",
                                         _id, " is corrupt at bucket ", b));
      }
      prev = at;
    }
    for (uint32_t k = 0; k != m.overflow; ++k) {
      const auto row =
        absl::little_endian::Load32(r.overflow_rows + size_t{k} * 4);
      if (!(row < m.stats.rows &&
            (k == 0 || row > absl::little_endian::Load32(r.overflow_rows +
                                                         size_t{k - 1} * 4))))
        [[unlikely]] {
        ThrowCorruptedNorms(
          absl::StrCat("norm overflow exceptions on column id ", _id,
                       " are corrupt at ", k));
      }
    }
  }
  if (_paged) {
    _residency.Reset(_pages);
  }
  _reservation = {duckdb::BufferAllocator::Get().Budget(),
                  duckdb::MemoryTag::EXTENSION};
  _reservation.Resize(_regions.capacity() * sizeof(NormRegion) +
                      _stats.capacity() * sizeof(NormStats) +
                      _windows.capacity() * sizeof(std::span<const byte_type>) +
                      _sparse.capacity() * sizeof(NormWindow) +
                      _pins.capacity() * sizeof(duckdb::FilePin));
}

void NormColumnReader::OpenWindows(const NormRegionMeta& meta,
                                   const byte_type* data, NormRegion& region) {
  const uint64_t size = meta.window_offset - meta.file_offset;
  const auto* entry = data + size;
  const auto opened = _sparse.size();
  irs::containers::ReserveMore(_windows, meta.windows);
  uint64_t at = 0;
  uint64_t values = 0;
  uint64_t first_row = 0;
  const auto check = [&](bool valid) {
    if (!valid) [[unlikely]] {
      ThrowCorruptedNorms(absl::StrCat("norms on column id ", _id,
                                       " are corrupt at window ",
                                       _sparse.size() - opened));
    }
  };
  for (uint32_t k = 0; k != meta.windows; ++k, entry += kNormWindowBytes) {
    const uint32_t number = absl::little_endian::Load16(entry);
    const uint32_t count = absl::little_endian::Load16(entry + 2) + 1;
    const uint32_t shift = absl::little_endian::Load16(entry + 4);
    const uint64_t row = uint64_t{number} << kNormWindowShift;
    check(row >= first_row && row < meta.stats.rows &&
          shift <= kNormWindowShift);
    const auto rows = NormWindowRows(meta.stats.rows, number);
    const uint64_t index =
      uint64_t{NormWindowBuckets(rows, shift)} * sizeof(uint16_t);
    const uint64_t slots = index + uint64_t{count} * sizeof(uint16_t);
    const uint64_t bytes = slots + uint64_t{count} * (meta.bits / 8);
    check(count <= rows && bytes <= size - at);
    _windows.emplace_back(data + at, bytes);
    _sparse.push_back({
      .buckets = data + at,
      .rows = data + at + index,
      .slots = data + at + slots,
      .first_doc = region.first_doc + static_cast<doc_id_t>(row),
      .end_doc = region.first_doc + static_cast<doc_id_t>(row + rows),
      .count = count,
      .shift = shift,
    });
    at += bytes;
    values += count;
    first_row = row + rows;
  }
  check(at == size && values == meta.stats.non_zero);
  region.sparse = std::span{_sparse}.subspan(opened);
}

const NormRegion& NormColumnReader::Locate(doc_id_t doc) const noexcept {
  SDB_ASSERT(doc_limits::valid(doc));
  SDB_ASSERT(static_cast<uint32_t>(doc) < _row_count);
  const auto it = absl::c_upper_bound(
    _regions, doc,
    [](doc_id_t d, const NormRegion& r) { return d < r.end_doc; });
  SDB_ASSERT(it != _regions.end());
  return *it;
}

void NormColumnReader::Decode(doc_id_t first, size_t n,
                              uint32_t* IRS_RESTRICT values) const {
  if (n == 0) {
    return;
  }
  const auto& r = Locate(first);
  SDB_ASSERT(n <= static_cast<uint32_t>(r.end_doc - first));
  if (!r.sparse.empty()) {
    std::memset(values, 0, n * sizeof(uint32_t));
    VisitSparse(r, first, first + static_cast<doc_id_t>(n),
                [&](doc_id_t doc, uint32_t value)
                  IRS_FORCE_INLINE { values[doc - first] = value; });
    return;
  }
  if (r.bits == 0) {
    std::fill_n(values, n, r.value);
    return;
  }
  Resolve<NormBytesAxis>(r.bits, [&]<uint32_t Bytes>() IRS_FORCE_INLINE {
    const auto* const base = r.base + static_cast<size_t>(first) * Bytes;
    for (size_t i = 0; i != n; ++i) {
      values[i] = LoadNormSlot<Bytes>(base + i * Bytes, 0);
    }
  });
  if (r.exceptions) {
    PatchNormSlots(
      r,
      [row = static_cast<uint32_t>(first - r.first_doc)](size_t i) {
        return row + static_cast<uint32_t>(i);
      },
      values, n);
  }
}

void NormColumnReader::Collect(doc_id_t first, size_t n,
                               std::vector<NormEntry>& entries) const {
  SDB_ASSERT(n != 0);
  const auto& r = Locate(first);
  const auto end = first + static_cast<doc_id_t>(n);
  if (!r.sparse.empty()) {
    VisitSparse(r, first, end,
                [&](doc_id_t doc, uint32_t value) IRS_FORCE_INLINE {
                  entries.emplace_back(static_cast<uint32_t>(doc), value);
                });
    return;
  }
  std::array<uint32_t, kCollectRows> values;
  for (auto doc = first; doc != end;) {
    const auto rows = std::min<size_t>(end - doc, kCollectRows);
    Decode(doc, rows, values.data());
    for (size_t i = 0; i != rows; ++i) {
      if (values[i] != 0) {
        entries.emplace_back(static_cast<uint32_t>(doc + i), values[i]);
      }
    }
    doc += static_cast<doc_id_t>(rows);
  }
}

}  // namespace irs
