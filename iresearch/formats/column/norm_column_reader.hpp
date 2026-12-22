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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/norm_writer.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

static_assert(kNormWindowDocs <= doc_limits::kHeadroom);

struct NormBytesAxis : Axis<uint32_t{1}, uint32_t{2}, uint32_t{4}> {
  static constexpr uint32_t Of(uint32_t bits) noexcept { return bits / 8; }
};

template<uint32_t Bytes>
IRS_FORCE_INLINE inline uint32_t LoadNormSlot(const byte_type* base,
                                              uint32_t doc) noexcept {
  const auto* const at = base + size_t{doc} * Bytes;
  if constexpr (Bytes == sizeof(uint8_t)) {
    return *at;
  } else if constexpr (Bytes == sizeof(uint16_t)) {
    return absl::little_endian::Load16(at);
  } else {
    return absl::little_endian::Load32(at);
  }
}

[[noreturn]] void ThrowCorruptedNorms(std::string_view what);

struct NormSlotBytesAxis
  : Axis<uint32_t{0}, uint32_t{1}, uint32_t{2}, uint32_t{4}> {
  static constexpr uint32_t Of(uint32_t bits) noexcept { return bits / 8; }
};

struct NormWindow {
  const byte_type* buckets = nullptr;
  const byte_type* rows = nullptr;
  const byte_type* slots = nullptr;
  doc_id_t first_doc = 0;
  doc_id_t end_doc = 0;
  uint32_t count = 0;
  uint32_t shift = 0;
};

inline auto FindNormWindow(std::span<const NormWindow> windows,
                           doc_id_t doc) noexcept {
  return absl::c_upper_bound(windows, doc, [](doc_id_t d, const NormWindow& w) {
    return d < w.end_doc;
  });
}

IRS_FORCE_INLINE inline uint32_t NormBucketStart(const NormWindow& window,
                                                 uint32_t row) noexcept {
  return std::min<uint32_t>(
    absl::little_endian::Load16(window.buckets +
                                size_t{row >> window.shift} * sizeof(uint16_t)),
    window.count);
}

struct NormHit {
  uint32_t slot;
  uint32_t present;
};

uint32_t ScanNormRows(const byte_type* rows, uint32_t slot, uint32_t count,
                      uint32_t row) noexcept;

IRS_FORCE_INLINE inline NormHit FindNormSlot(const NormWindow& window,
                                             doc_id_t doc,
                                             uint32_t from) noexcept {
  const uint32_t row = doc - window.first_doc;
  const auto first = NormBucketStart(window, row);
  const auto rows =
    simd::Load<simd::U16x8>(window.rows + size_t{first} * sizeof(uint16_t));
  const auto want = simd::U16x8{} + static_cast<uint16_t>(row);
  const auto past = simd::MoveMask(std::bit_cast<simd::U8x16>(rows >= want));
  if (past == 0) [[unlikely]] {
    const auto slot = ScanNormRows(
      window.rows, std::max(first + static_cast<uint32_t>(kNormRowLanes), from),
      window.count, row);
    return {slot, slot != window.count &&
                    absl::little_endian::Load16(
                      window.rows + size_t{slot} * sizeof(uint16_t)) == row};
  }
  const auto same = simd::MoveMask(std::bit_cast<simd::U8x16>(rows == want));
  const auto at = static_cast<uint32_t>(std::countr_zero(past));
  const auto slot = first + at / static_cast<uint32_t>(sizeof(uint16_t));
  return {slot, (uint32_t{same} >> at) & uint32_t{slot < window.count}};
}

struct NormRegion {
  std::span<const NormWindow> sparse;
  const byte_type* base = nullptr;
  const byte_type* bases = nullptr;
  const byte_type* overflow_rows = nullptr;
  const byte_type* overflow_values = nullptr;
  const byte_type* values = nullptr;
  doc_id_t first_doc = 0;
  doc_id_t end_doc = 0;
  uint32_t bits = 0;
  uint32_t value = 0;
  uint32_t first_code = 0;
  uint32_t shift = 0;
  uint32_t direct = 0;
  uint32_t overflow = 0;
  uint32_t exception_bytes = 0;
  bool exceptions = false;
  size_t window = 0;
  size_t windows = 0;
  size_t page = 0;
  uintptr_t first_page = 0;

  IRS_FORCE_INLINE uint32_t Slot(uint32_t doc) const noexcept {
    if (bits == 0) {
      return value;
    }
    return Resolve<NormBytesAxis>(bits, [&]<uint32_t Bytes>() IRS_FORCE_INLINE {
      return LoadNormSlot<Bytes>(base, doc);
    });
  }

  IRS_FORCE_INLINE uint32_t Exception(uint32_t row, uint32_t code) const {
    SDB_ASSERT(exceptions && code >= first_code);
    if (code != first_code + kNormDirect) [[likely]] {
      const uint32_t at =
        absl::little_endian::Load32(bases + size_t{row >> shift} * 4) +
        (code - first_code);
      if (at >= direct) [[unlikely]] {
        Corrupt(row);
      }
      return exception_bytes == 2
               ? absl::little_endian::Load16(values + size_t{at} * 2)
               : absl::little_endian::Load32(values + size_t{at} * 4);
    }
    return Overflow(row);
  }

  uint32_t Overflow(uint32_t row) const;

  [[noreturn]] void Corrupt(uint32_t row) const;
};

template<typename RowAt>
IRS_NO_INLINE void PatchNormEscapes(const NormRegion& region, RowAt row_at,
                                    uint32_t* IRS_RESTRICT values, size_t n) {
  size_t i = 0;
  const auto limit = static_cast<int32_t>(region.first_code - 1);
  for (; i + 8 <= n; i += 8) {
    ForEachSetBit(simd::MoveMask(simd::Load<simd::I32x8>(values + i) > limit),
                  [&](uint32_t bit) IRS_FORCE_INLINE {
                    values[i + bit] =
                      region.Exception(row_at(i + bit), values[i + bit]);
                  });
  }
  for (; i != n; ++i) {
    if (values[i] >= region.first_code) {
      values[i] = region.Exception(row_at(i), values[i]);
    }
  }
}

template<typename RowAt>
IRS_FORCE_INLINE void PatchNormSlots(const NormRegion& region, RowAt row_at,
                                     uint32_t* IRS_RESTRICT values, size_t n) {
  bool escaped = false;
  for (size_t i = 0; i != n; ++i) {
    escaped |= values[i] >= region.first_code;
  }
  if (escaped) [[unlikely]] {
    PatchNormEscapes(region, row_at, values, n);
  }
}

class NormColumnReader final {
 public:
  NormColumnReader(field_id id, const NormColumnMeta& meta,
                   const duckdb::InputFile* file);

  field_id Id() const noexcept { return _id; }
  uint64_t RowCount() const noexcept { return _row_count; }
  uint64_t Sum() const noexcept { return _sum; }
  uint64_t NonZeroCount() const noexcept { return _non_zero; }
  size_t RegionCount() const noexcept { return _regions.size(); }
  size_t WindowCount() const noexcept { return _windows.size(); }
  size_t PageCount() const noexcept { return _pages; }
  bool Paged() const noexcept { return _paged; }
  bool Sparse() const noexcept { return !_sparse.empty(); }

  const NormRegion& Region(size_t i) const noexcept {
    SDB_ASSERT(i < _regions.size());
    return _regions[i];
  }

  const NormStats& Stats(size_t i) const noexcept {
    SDB_ASSERT(i < _stats.size());
    return _stats[i];
  }

  const NormRegion& Locate(doc_id_t doc) const noexcept;

  std::span<const byte_type> Window(size_t i) const noexcept {
    SDB_ASSERT(i < _windows.size());
    return _windows[i];
  }

  const duckdb::PageResidencyMap& Residency() const noexcept {
    return _residency;
  }

  void Prefetch(const byte_type* from, size_t size) const noexcept {
    SDB_ASSERT(_paged);
    _file->Prefetch(static_cast<uint64_t>(from - _file->Data()), size);
  }

  void Decode(doc_id_t first, size_t n, uint32_t* values) const;

  void Collect(doc_id_t first, size_t n, std::vector<NormEntry>& entries) const;

 private:
  const byte_type* Map(const duckdb::InputFile& file, uint64_t offset,
                       uint64_t size);

  void OpenWindows(const NormRegionMeta& meta, const byte_type* data,
                   NormRegion& region);

  const duckdb::InputFile* _file;
  field_id _id;
  std::vector<NormRegion> _regions;
  std::vector<NormStats> _stats;
  std::vector<std::span<const byte_type>> _windows;
  std::vector<NormWindow> _sparse;
  duckdb::PageResidencyMap _residency;
  std::vector<duckdb::FilePin> _pins;
  uint64_t _row_count = 0;
  uint64_t _sum = 0;
  uint64_t _non_zero = 0;
  size_t _pages = 0;
  bool _paged = false;
};

}  // namespace irs
