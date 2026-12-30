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

#include <absl/base/internal/endian.h>

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/formats/norm/column_writer.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {

inline constexpr uint32_t kNormWindowShift = 16;
inline constexpr doc_id_t kNormWindowDocs = doc_id_t{1} << kNormWindowShift;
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

struct NormRegion {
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

  IRS_FORCE_INLINE uint32_t Exception(doc_id_t doc, uint32_t code) const {
    SDB_ASSERT(exceptions && code >= first_code);
    const uint32_t row = doc - first_doc;
    if (code != first_code + kNormDirect) [[likely]] {
      const uint32_t at =
        absl::little_endian::Load32(bases + size_t{row >> shift} * 4) +
        (code - first_code);
      if (at >= direct) [[unlikely]] {
        Corrupt(doc);
      }
      return exception_bytes == 2
               ? absl::little_endian::Load16(values + size_t{at} * 2)
               : absl::little_endian::Load32(values + size_t{at} * 4);
    }
    return Overflow(row);
  }

  uint32_t Overflow(uint32_t row) const;

  [[noreturn]] void Corrupt(doc_id_t doc) const;
};

template<typename DocAt>
IRS_NO_INLINE void PatchNormEscapes(const NormRegion& region, DocAt doc_at,
                                    uint32_t* IRS_RESTRICT values, size_t n) {
  size_t i = 0;
  const auto limit = static_cast<int32_t>(region.first_code - 1);
  for (; i + 8 <= n; i += 8) {
    ForEachSetBit(simd::MoveMask(simd::Load<simd::I32x8>(values + i) > limit),
                  [&](uint32_t bit) IRS_FORCE_INLINE {
                    values[i + bit] =
                      region.Exception(doc_at(i + bit), values[i + bit]);
                  });
  }
  for (; i != n; ++i) {
    if (values[i] >= region.first_code) {
      values[i] = region.Exception(doc_at(i), values[i]);
    }
  }
}

template<typename DocAt>
IRS_FORCE_INLINE void PatchNormSlots(const NormRegion& region, DocAt doc_at,
                                     uint32_t* IRS_RESTRICT values, size_t n) {
  bool escaped = false;
  for (size_t i = 0; i != n; ++i) {
    escaped |= values[i] >= region.first_code;
  }
  if (escaped) [[unlikely]] {
    PatchNormEscapes(region, doc_at, values, n);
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

 private:
  const byte_type* Map(const duckdb::InputFile& file, uint64_t offset,
                       uint64_t size);

  const duckdb::InputFile* _file;
  field_id _id;
  TrackedVector<NormRegion> _regions;
  TrackedVector<NormStats> _stats;
  TrackedVector<std::span<const byte_type>> _windows;
  duckdb::PageResidencyMap _residency;
  TrackedVector<duckdb::FilePin> _pins;
  uint64_t _row_count = 0;
  uint64_t _sum = 0;
  uint64_t _non_zero = 0;
  size_t _pages = 0;
  bool _paged = false;
};

}  // namespace irs
