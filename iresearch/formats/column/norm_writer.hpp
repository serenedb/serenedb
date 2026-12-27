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

#include <algorithm>
#include <cstdint>
#include <functional>
#include <iresearch/common/serializer/write_stream.hpp>
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/types.hpp"
#include "iresearch/utils/dispatch.hpp"

namespace irs {

inline constexpr uint32_t kNormCodes = 16;
inline constexpr uint32_t kNormDirect = kNormCodes - 1;
inline constexpr uint64_t kNormExceptionShare = 256;
inline constexpr uint64_t kNormBucketTarget = 4;
inline constexpr uint32_t kNormMaxShift = 24;
inline constexpr size_t kNormValueSlack = sizeof(uint32_t);
inline constexpr uint32_t kNormWindowShift = 16;
inline constexpr doc_id_t kNormWindowDocs = doc_id_t{1} << kNormWindowShift;
inline constexpr size_t kNormWindowBytes = 3 * sizeof(uint16_t);
inline constexpr size_t kNormRowLanes = 8;
inline constexpr size_t kNormRowSlack =
  kNormRowLanes * sizeof(uint32_t) - kNormWindowBytes;

constexpr uint32_t NormFirstCode(uint32_t bits) noexcept {
  return static_cast<uint32_t>((uint64_t{1} << bits) - kNormCodes);
}

struct NormBytesAxis : Axis<uint32_t{1}, uint32_t{2}, uint32_t{4}> {
  static constexpr uint32_t Of(uint32_t bits) noexcept { return bits / 8; }
};

struct NormEntry {
  uint32_t row;
  uint32_t value;
};

struct NormStats {
  uint64_t rows = 0;
  uint64_t sum = 0;
  uint64_t non_zero = 0;
  uint64_t wide8 = 0;
  uint64_t wide16 = 0;
  uint32_t min = std::numeric_limits<uint32_t>::max();
  uint32_t max = 0;

  void Add(std::span<const uint32_t> values) noexcept;
  void Add(std::span<const NormEntry> entries, uint64_t covered) noexcept;
  void AddRepeated(uint64_t count, uint32_t value) noexcept;
  void Merge(const NormStats& other) noexcept;
};

struct NormLayout {
  uint32_t bits = 0;
  uint32_t value = 0;
  uint64_t exceptions = 0;
  bool sparse = false;
};

NormLayout PickNormLayout(const NormStats& stats) noexcept;

bool JoinNormRegions(const NormStats& left, const NormStats& right) noexcept;

struct NormRegionMeta {
  NormStats stats;
  uint64_t file_offset = 0;
  uint64_t table_offset = 0;
  uint64_t window_offset = 0;
  uint32_t windows = 0;
  uint32_t value = 0;
  uint32_t exceptions = 0;
  uint32_t overflow = 0;
  uint8_t bits = 0;
  uint8_t shift = 0;
  uint8_t exception_bytes = 0;
};

struct NormColumnMeta {
  uint64_t row_count = 0;
  std::vector<NormRegionMeta> regions;
};

struct NormColumnSpec {
  field_id id = 0;
  NormColumnMeta meta;
};

inline uint32_t NormWindowRows(uint64_t rows, uint32_t window) noexcept {
  return static_cast<uint32_t>(
    std::min<uint64_t>(rows - (uint64_t{window} << kNormWindowShift),
                       uint64_t{1} << kNormWindowShift));
}

inline uint32_t NormWindowBuckets(uint32_t rows, uint32_t shift) noexcept {
  return ((rows - 1) >> shift) + 1;
}

inline uint64_t NormDataSize(const NormRegionMeta& region) noexcept {
  return region.windows == 0
           ? region.stats.rows * (region.bits / 8)
           : region.window_offset - region.file_offset +
               uint64_t{region.windows} * kNormWindowBytes + kNormRowSlack;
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

  NormColumnWriter(field_id id, uint32_t row_group_size, Open open);

  NormColumnWriter(const NormColumnWriter&) = delete;
  NormColumnWriter& operator=(const NormColumnWriter&) = delete;

  void Append(uint64_t target_row, uint32_t value);

  void PadTo(uint64_t target);

  void Reorder(std::span<const uint32_t> new2old,
               std::span<const doc_id_t> old2new, uint32_t row_group_size);

  uint64_t StagedBytes() const noexcept {
    return _values.capacity() * sizeof(uint32_t) +
           _entries.capacity() * sizeof(NormEntry);
  }

  void OpenRegion(const NormStats& planned);

  bool Sparse() const noexcept { return _sparse_region; }

  void Write(std::span<const uint32_t> values);

  void Write(std::span<const NormEntry> entries, uint64_t rows);

  void WriteRepeated(uint64_t rows, uint32_t value);

  void CloseRegion();

  void Finalize();

  field_id Id() const noexcept { return _id; }

  uint64_t RowCount() const noexcept { return Written() + _staged; }

  const NormColumnMeta& Meta() const noexcept { return _meta; }
  NormColumnMeta TakeMeta() noexcept { return std::move(_meta); }

 private:
  struct Window {
    uint16_t number;
    uint16_t last;
    uint16_t shift;
  };

  uint64_t Written() const noexcept {
    return _meta.row_count + _region.stats.rows + _window_rows;
  }

  void Stage(uint64_t rows);
  void StageEntries();
  void SealRowGroup();
  void SealEntries();
  void EncodeRowGroup(std::span<const uint32_t> values);
  void EncodeRegion(std::span<const NormEntry> entries, const NormStats& stats);
  void Begin(const NormStats& planned);
  void End();
  duckdb::WriteStream& Out();
  template<typename Collect>
  void Put(uint64_t rows, Collect&& collect);
  void Put(std::span<const uint32_t> values);
  void CloseWindow();
  void WriteWindow();
  void WriteDirectory(NormRegionMeta& region);
  void WriteExceptions(NormRegionMeta& region);
  void EncodeEntries(std::span<const NormEntry> entries, uint64_t base);
  void EncodeValues(std::span<const uint32_t> values, uint64_t first_row);
  template<typename EntryAt>
  void EncodeSlots(size_t count, EntryAt entry_at);
  template<size_t Bytes, typename EntryAt>
  void EncodeSlotsOf(size_t count, EntryAt entry_at);
  uint32_t Escape(uint64_t row, uint32_t value);
  byte_type* Staging(size_t bytes);

  field_id _id;
  duckdb::WriteStream* _out = nullptr;
  Open _open;
  uint32_t _row_group_size;
  bool _sparse = false;
  bool _open_region = false;
  bool _sparse_region = false;
  uint32_t _window_rows = 0;
  NormColumnMeta _meta;
  uint64_t _staged = 0;
  uint64_t _padding = 0;
  std::vector<uint32_t> _values;
  std::vector<NormEntry> _entries;
  size_t _sealed_entries = 0;
  NormStats _sealed;
  NormStats _planned;
  NormRegionMeta _region;
  std::vector<NormEntry> _window;
  std::vector<Window> _windows;
  std::vector<uint32_t> _bases;
  std::vector<uint32_t> _direct;
  std::vector<uint32_t> _overflow_rows;
  std::vector<uint32_t> _overflow_values;
  std::vector<byte_type> _staging;
};

}  // namespace irs
