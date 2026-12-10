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
#include <functional>
#include <iresearch/common/serializer/write_stream.hpp>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/types.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/tracked_buffer.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

inline constexpr uint32_t kNormCodes = 16;
inline constexpr uint32_t kNormDirect = kNormCodes - 1;
inline constexpr uint64_t kNormExceptionShare = 256;
inline constexpr uint64_t kNormBucketTarget = 4;
inline constexpr uint32_t kNormMaxShift = 24;
inline constexpr size_t kNormValueSlack = sizeof(uint32_t);

constexpr uint32_t NormFirstCode(uint32_t bits) noexcept {
  return static_cast<uint32_t>((uint64_t{1} << bits) - kNormCodes);
}

struct NormStats {
  uint64_t rows = 0;
  uint64_t sum = 0;
  uint64_t non_zero = 0;
  uint64_t wide8 = 0;
  uint64_t wide16 = 0;
  uint32_t min = std::numeric_limits<uint32_t>::max();
  uint32_t max = 0;

  void Add(std::span<const uint32_t> values) noexcept;
  void Merge(const NormStats& other) noexcept;
};

struct NormLayout {
  uint32_t bits = 0;
  uint32_t value = 0;
  uint64_t exceptions = 0;
};

NormLayout PickNormLayout(const NormStats& stats) noexcept;

struct NormRegionMeta {
  NormStats stats;
  uint64_t file_offset = 0;
  uint64_t table_offset = 0;
  uint32_t value = 0;
  uint32_t exceptions = 0;
  uint32_t overflow = 0;
  uint8_t bits = 0;
  uint8_t shift = 0;
  uint8_t exception_bytes = 0;
};

struct NormColumnMeta {
  uint64_t row_count = 0;
  std::span<const NormRegionMeta> regions;
};

struct NormColumnSpec {
  field_id id = 0;
  NormColumnMeta meta;
};

inline uint64_t NormSlotsSize(const NormRegionMeta& region) noexcept {
  return region.stats.rows * (region.bits / 8);
}

inline uint64_t NormBuckets(const NormRegionMeta& region) noexcept {
  return ((region.stats.rows - 1) >> region.shift) + 1;
}

inline uint64_t NormTableSize(const NormRegionMeta& region) noexcept {
  return NormBuckets(region) * sizeof(uint32_t) +
         uint64_t{region.overflow} * 2 * sizeof(uint32_t) +
         uint64_t{region.exceptions - region.overflow} *
           region.exception_bytes +
         kNormValueSlack;
}

class NormColumnWriter final {
 public:
  using Open = std::function<duckdb::WriteStream&()>;

  NormColumnWriter(field_id id, uint32_t row_group_size, Open open,
                   ArenaAllocator& arena);

  NormColumnWriter(const NormColumnWriter&) = delete;
  NormColumnWriter& operator=(const NormColumnWriter&) = delete;
  ~NormColumnWriter() { _regions.Free(get_allocator()); }

  TrackedAllocator<> get_allocator() const noexcept {
    return _values.get_allocator();
  }

  void Append(uint64_t target_row, uint32_t value);

  void PadTo(uint64_t target);

  void OpenRegion(const NormStats& planned);

  void Write(std::span<const uint32_t> values);

  void CloseRegion();

  void Finalize();

  field_id Id() const noexcept { return _id; }

  uint64_t RowCount() const noexcept {
    return _row_count + _values.size() + _region.stats.rows;
  }

  NormColumnMeta Meta() const noexcept {
    return {.row_count = _row_count,
            .regions = {_regions.data(), _regions.size()}};
  }

  containers::TrackedBuffer<NormRegionMeta> TakeRegions() noexcept {
    return std::move(_regions);
  }

 private:
  void FlushRowGroup();
  void EncodeRowGroup(std::span<const uint32_t> values);
  void Begin(const NormStats& planned);
  void EncodeValues(std::span<const uint32_t> values, uint64_t first_row);
  template<size_t Bytes>
  void EncodeSlots(std::span<const uint32_t> values, uint64_t first_row);
  uint32_t Escape(uint64_t row, uint32_t value);

  field_id _id;
  duckdb::WriteStream* _out = nullptr;
  Open _open;
  uint32_t _row_group_size;
  uint64_t _row_count = 0;
  containers::TrackedBuffer<NormRegionMeta> _regions;
  TrackedVector<uint32_t> _values;
  NormRegionMeta _region;
  bool _open_region = false;
  TrackedVector<uint32_t> _bases;
  TrackedVector<uint32_t> _direct;
  TrackedVector<uint32_t> _overflow_rows;
  TrackedVector<uint32_t> _overflow_values;
  TrackedVector<byte_type> _staging;
};

}  // namespace irs
