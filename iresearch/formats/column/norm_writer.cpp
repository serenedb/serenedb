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

#include "iresearch/formats/column/norm_writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr size_t kStagingRows = 4096;
constexpr uint64_t kPaddedRows = 64;
constexpr uint64_t kSparseShare = 64;
constexpr uint64_t kSortShare = 16;
constexpr uint64_t kSplitRows = 8192;
constexpr uint64_t kRegionBytes = 256;
constexpr uint64_t kExceptionBytes = 4;
constexpr uint64_t kSortedRowBytes = 3;
constexpr std::array<byte_type, kNormRowSlack> kSlack{};

constexpr uint32_t NormOverflowCode(uint32_t bits) noexcept {
  return static_cast<uint32_t>((uint64_t{1} << bits) - 1);
}

uint8_t PickShift(uint64_t rows, uint64_t exceptions) noexcept {
  const auto span =
    std::max<uint64_t>(rows * kNormBucketTarget / exceptions, 1);
  return static_cast<uint8_t>(std::min<uint32_t>(
    static_cast<uint32_t>(std::bit_width(span)) - 1, kNormMaxShift));
}

void EncodeRows(std::span<const NormEntry> window, uint32_t buckets,
                uint32_t shift, byte_type* out) noexcept {
  auto entry = window.begin();
  for (uint32_t b = 0; b != buckets; ++b) {
    while (entry != window.end() && (entry->row >> shift) < b) {
      ++entry;
    }
    absl::little_endian::Store16(out,
                                 static_cast<uint16_t>(entry - window.begin()));
    out += sizeof(uint16_t);
  }
  for (const auto& [row, value] : window) {
    absl::little_endian::Store16(out, static_cast<uint16_t>(row));
    out += sizeof(uint16_t);
  }
}

uint64_t RegionBytes(const NormStats& stats) noexcept {
  const auto layout = PickNormLayout(stats);
  const uint64_t slot = layout.bits / 8;
  return (layout.sparse ? stats.non_zero * (kSortedRowBytes + slot)
                        : stats.rows * slot) +
         layout.exceptions * kExceptionBytes;
}

}  // namespace

void NormStats::Add(std::span<const uint32_t> values) noexcept {
  rows += values.size();
  for (const auto v : values) {
    sum += v;
    non_zero += v != 0;
    wide8 += v >= NormFirstCode(8);
    wide16 += v >= NormFirstCode(16);
    min = std::min(min, v);
    max = std::max(max, v);
  }
}

void NormStats::Add(std::span<const NormEntry> entries,
                    uint64_t covered) noexcept {
  SDB_ASSERT(entries.size() <= covered);
  for (const auto& entry : entries) {
    AddRepeated(1, entry.value);
  }
  AddRepeated(covered - entries.size(), 0);
}

void NormStats::AddRepeated(uint64_t count, uint32_t value) noexcept {
  if (count == 0) {
    return;
  }
  rows += count;
  sum += count * value;
  non_zero += value != 0 ? count : 0;
  wide8 += value >= NormFirstCode(8) ? count : 0;
  wide16 += value >= NormFirstCode(16) ? count : 0;
  min = std::min(min, value);
  max = std::max(max, value);
}

void NormStats::Merge(const NormStats& other) noexcept {
  rows += other.rows;
  sum += other.sum;
  non_zero += other.non_zero;
  wide8 += other.wide8;
  wide16 += other.wide16;
  min = std::min(min, other.min);
  max = std::max(max, other.max);
}

NormLayout PickNormLayout(const NormStats& stats) noexcept {
  SDB_ASSERT(stats.rows != 0);
  if (stats.min == stats.max) {
    return {.value = stats.min};
  }
  const bool sparse =
    stats.non_zero * kSparseShare + kRegionBytes <= stats.rows;
  if (sparse && stats.sum == stats.non_zero * stats.max) {
    return {.value = stats.max, .sparse = true};
  }
  const auto slots = sparse ? stats.non_zero : stats.rows;
  if (stats.wide8 * kNormExceptionShare <= slots) {
    return {.bits = 8, .exceptions = stats.wide8, .sparse = sparse};
  }
  if (stats.wide16 * kNormExceptionShare <= slots) {
    return {.bits = 16, .exceptions = stats.wide16, .sparse = sparse};
  }
  return {.bits = 32, .sparse = sparse};
}

bool JoinNormRegions(const NormStats& left, const NormStats& right) noexcept {
  auto both = left;
  both.Merge(right);
  return RegionBytes(both) <=
         RegionBytes(left) + RegionBytes(right) + kRegionBytes;
}

NormColumnWriter::NormColumnWriter(field_id id, uint32_t row_group_size,
                                   Open open)
  : _id{id}, _open{std::move(open)}, _row_group_size{row_group_size} {}

void NormColumnWriter::Append(uint64_t target_row, uint32_t value) {
  SDB_ASSERT(target_row >= RowCount(),
             "NormColumnWriter::Append target_row=", target_row,
             " below RowCount=", RowCount(), " on column ", _id);
  if (target_row != RowCount()) {
    PadTo(target_row);
  }
  if (!_sparse) {
    _values.push_back(value);
  } else if (value != 0) {
    _entries.emplace_back(static_cast<uint32_t>(target_row), value);
  }
  Stage(1);
}

void NormColumnWriter::PadTo(uint64_t target) {
  while (RowCount() < target) {
    SDB_ENSURE(_row_group_size != 0 || _meta.row_count == 0,
               "NormColumnWriter: streamed column ", _id, " holds ", RowCount(),
               " rows, cannot pad to ", target);
    const auto gap = target - RowCount();
    const auto rows =
      _row_group_size == 0
        ? gap
        : std::min(gap, _row_group_size - (_staged - _sealed.rows));
    if (!_sparse) {
      if (_padding + rows > _values.size() - _padding + kPaddedRows) {
        StageEntries();
      } else {
        _values.insert(_values.end(), rows, 0);
        _padding += rows;
      }
    }
    Stage(rows);
  }
}

void NormColumnWriter::Stage(uint64_t rows) {
  _staged += rows;
  if (_row_group_size != 0 && _staged - _sealed.rows == _row_group_size) {
    SealRowGroup();
  }
}

void NormColumnWriter::StageEntries() {
  SDB_ASSERT(!_sparse && _entries.empty());
  _sparse = true;
  _padding = 0;
  const auto values = std::exchange(_values, {});
  auto row = static_cast<uint32_t>(_meta.row_count);
  for (const auto value : values) {
    if (value != 0) {
      _entries.emplace_back(row, value);
    }
    ++row;
  }
}

void NormColumnWriter::Reorder(std::span<const uint32_t> new2old,
                               std::span<const doc_id_t> old2new,
                               uint32_t row_group_size) {
  SDB_ASSERT(_row_group_size == 0 && row_group_size != 0);
  SDB_ASSERT(_meta.row_count == 0);
  SDB_ASSERT(new2old.empty() || _staged == new2old.size());
  _row_group_size = row_group_size;
  const auto rows = std::exchange(_staged, 0);
  auto values = std::exchange(_values, {});
  _padding = 0;
  if (std::exchange(_sparse, false)) {
    auto entries = std::exchange(_entries, {});
    if (new2old.empty() || entries.size() * kSortShare <= rows) {
      if (!new2old.empty()) {
        for (auto& entry : entries) {
          entry.row = static_cast<uint32_t>(old2new[entry.row]);
        }
        absl::c_sort(entries,
                     [](const NormEntry& left, const NormEntry& right) {
                       return left.row < right.row;
                     });
      }
      for (const auto& entry : entries) {
        Append(entry.row, entry.value);
      }
      PadTo(rows);
      return;
    }
    values.resize(rows);
    for (const auto& entry : entries) {
      values[entry.row] = entry.value;
    }
  }
  if (new2old.empty()) {
    const std::span<const uint32_t> staged = values;
    const auto sealed = staged.size() - staged.size() % _row_group_size;
    for (size_t at = 0; at != sealed; at += _row_group_size) {
      EncodeRowGroup(staged.subspan(at, _row_group_size));
    }
    values.erase(values.begin(), values.begin() + sealed);
    _values = std::move(values);
    _staged = _values.size();
    return;
  }
  _values.reserve(std::min<size_t>(rows, _row_group_size));
  for (const auto old : new2old) {
    _values.push_back(values[old]);
    Stage(1);
  }
}

void NormColumnWriter::SealRowGroup() {
  if (!_sparse) {
    EncodeRowGroup(_values);
    _values.clear();
    _padding = 0;
    _staged = 0;
    return;
  }
  NormStats group;
  group.Add(std::span<const NormEntry>{_entries}.subspan(_sealed_entries),
            _staged - _sealed.rows);
  if (_sealed.rows != 0 && !JoinNormRegions(_sealed, group)) {
    EncodeRegion({_entries.data(), _sealed_entries}, _sealed);
    _entries.erase(_entries.begin(), _entries.begin() + _sealed_entries);
    _staged -= _sealed.rows;
    _sealed = {};
  }
  _sealed.Merge(group);
  _sealed_entries = _entries.size();
  const bool waits = _sealed.max == 0 || PickNormLayout(_sealed).sparse;
  if (!waits || _entries.size() * sizeof(NormEntry) >=
                  _row_group_size * sizeof(uint32_t)) {
    SealEntries();
  }
}

void NormColumnWriter::SealEntries() {
  SDB_ASSERT(_sparse && _staged == _sealed.rows);
  EncodeRegion(_entries, _sealed);
  _entries.clear();
  _sealed_entries = 0;
  _sealed = {};
  _staged = 0;
  _sparse = false;
}

void NormColumnWriter::EncodeRowGroup(std::span<const uint32_t> values) {
  if (values.empty()) {
    return;
  }
  NormStats stats;
  stats.Add(values);
  Begin(stats);
  if (_sparse_region) {
    Put(values);
  } else {
    _region.stats = stats;
    EncodeValues(values, 0);
  }
  CloseRegion();
}

void NormColumnWriter::EncodeRegion(std::span<const NormEntry> entries,
                                    const NormStats& stats) {
  Begin(stats);
  if (_sparse_region) {
    Put(entries, stats.rows);
  } else {
    _region.stats = stats;
    EncodeEntries(entries, _meta.row_count, 0, stats.rows);
  }
  CloseRegion();
}

void NormColumnWriter::OpenRegion(const NormStats& planned) {
  SDB_ASSERT(_row_group_size == 0 && !_open_region);
  if (planned.rows == 0) {
    return;
  }
  Begin(planned);
}

void NormColumnWriter::Write(std::span<const uint32_t> values) {
  SDB_ASSERT(_open_region || values.empty());
  if (_sparse_region) {
    Put(values);
    return;
  }
  const uint64_t first_row = _region.stats.rows;
  _region.stats.Add(values);
  EncodeValues(values, first_row);
}

void NormColumnWriter::Write(std::span<const NormEntry> entries,
                             uint64_t rows) {
  SDB_ASSERT(_open_region || rows == 0);
  if (_sparse_region) {
    Put(entries, rows);
    return;
  }
  const uint64_t first_row = _region.stats.rows;
  _region.stats.Add(entries, rows);
  EncodeEntries(entries, _meta.row_count + first_row, first_row, rows);
}

void NormColumnWriter::WriteRepeated(uint64_t rows, uint32_t value) {
  SDB_ASSERT(_open_region || rows == 0);
  if (_sparse_region && value == 0) {
    Put(std::span<const NormEntry>{}, rows);
    return;
  }
  if (!_sparse_region && _region.bits == 0) {
    SDB_ASSERT(rows == 0 || _region.value == value);
    _region.stats.AddRepeated(rows, value);
    return;
  }
  std::array<uint32_t, kStagingRows> values;
  std::fill_n(values.data(), std::min<uint64_t>(rows, kStagingRows), value);
  while (rows != 0) {
    const auto n = std::min<uint64_t>(rows, kStagingRows);
    Write(std::span<const uint32_t>{values.data(), n});
    rows -= n;
  }
}

void NormColumnWriter::CloseRegion() {
  if (_window_rows != 0) {
    CloseWindow();
  }
  End();
  _open_region = false;
  _sparse_region = false;
}

template<typename Collect>
void NormColumnWriter::Put(uint64_t rows, Collect&& collect) {
  SDB_ASSERT(_sparse_region);
  for (uint64_t at = 0; at != rows;) {
    const auto n = static_cast<uint32_t>(
      std::min<uint64_t>(rows - at, kNormWindowDocs - _window_rows));
    collect(at, n);
    _window_rows += n;
    at += n;
    if (_window_rows == kNormWindowDocs) {
      CloseWindow();
    }
  }
}

void NormColumnWriter::Put(std::span<const uint32_t> values) {
  Put(values.size(), [&](uint64_t at, uint32_t rows) {
    for (uint32_t i = 0; i != rows; ++i) {
      if (const auto value = values[at + i]; value != 0) {
        _window.emplace_back(_window_rows + i, value);
      }
    }
  });
}

void NormColumnWriter::Put(std::span<const NormEntry> entries, uint64_t rows) {
  const auto first = Written();
  auto entry = entries.begin();
  Put(rows, [&](uint64_t at, uint32_t n) {
    for (; entry != entries.end() && entry->row - first < at + n; ++entry) {
      _window.emplace_back(
        _window_rows + static_cast<uint32_t>(entry->row - first - at),
        entry->value);
    }
  });
  SDB_ASSERT(entry == entries.end());
}

void NormColumnWriter::CloseWindow() {
  NormStats stats;
  stats.Add(_window, _window_rows);
  if (stats.non_zero * kSparseShare < stats.rows + kSplitRows) {
    if (!_window.empty()) {
      WriteWindow();
    }
    _region.stats.Merge(stats);
  } else {
    const auto planned = _planned;
    End();
    Begin(stats);
    SDB_ASSERT(!_sparse_region);
    _region.stats = stats;
    EncodeEntries(_window, 0, 0, stats.rows);
    End();
    Begin(planned);
  }
  _window.clear();
  _window_rows = 0;
}

void NormColumnWriter::WriteWindow() {
  const auto count = static_cast<uint32_t>(_window.size());
  const auto shift =
    std::min<uint32_t>(PickShift(_window_rows, count), kNormWindowShift);
  const auto buckets = NormWindowBuckets(_window_rows, shift);
  const auto size = size_t{buckets + count} * sizeof(uint16_t);
  auto* const out = Staging(size);
  EncodeRows(_window, buckets, shift, out);
  if (_windows.empty()) {
    _region.file_offset = Out().Position();
  }
  _out->WriteData(out, size);
  const auto first_row = static_cast<uint32_t>(_region.stats.rows);
  SDB_ASSERT(first_row % kNormWindowDocs == 0);
  EncodeSlots(count, [&](size_t i) {
    return NormEntry{first_row + _window[i].row, _window[i].value};
  });
  _windows.push_back({
    .number = static_cast<uint16_t>(first_row >> kNormWindowShift),
    .last = static_cast<uint16_t>(count - 1),
    .shift = static_cast<uint16_t>(shift),
  });
}

void NormColumnWriter::WriteDirectory(NormRegionMeta& region) {
  region.window_offset = _out->Position();
  region.windows = static_cast<uint32_t>(_windows.size());
  for (const auto& window : _windows) {
    _out->Write<uint16_t>(window.number);
    _out->Write<uint16_t>(window.last);
    _out->Write<uint16_t>(window.shift);
  }
  _out->WriteData(kSlack.data(), kSlack.size());
  _windows.clear();
}

void NormColumnWriter::WriteExceptions(NormRegionMeta& region) {
  const auto exceptions = _direct.size() + _overflow_rows.size();
  if (exceptions == 0) {
    region.shift = 0;
    region.exception_bytes = 0;
    return;
  }
  SDB_ENSURE(exceptions <= std::numeric_limits<uint32_t>::max(), "norm column ",
             _id, " has ", exceptions, " exceptions");
  region.exceptions = static_cast<uint32_t>(exceptions);
  region.overflow = static_cast<uint32_t>(_overflow_rows.size());
  region.table_offset = _out->Position();
  _bases.resize(NormBuckets(region), static_cast<uint32_t>(_direct.size()));
  for (const auto base : _bases) {
    _out->Write<uint32_t>(base);
  }
  for (const auto row : _overflow_rows) {
    _out->Write<uint32_t>(row);
  }
  for (const auto v : _overflow_values) {
    _out->Write<uint32_t>(v);
  }
  for (const auto v : _direct) {
    if (region.exception_bytes == 2) {
      _out->Write<uint16_t>(static_cast<uint16_t>(v));
    } else {
      _out->Write<uint32_t>(v);
    }
  }
  _out->Write<uint32_t>(0);
  SDB_ASSERT(_out->Position() - region.table_offset == NormTableSize(region));
}

void NormColumnWriter::Begin(const NormStats& planned) {
  const auto layout = PickNormLayout(planned);
  _planned = planned;
  _open_region = true;
  _sparse_region = layout.sparse;
  _region = {};
  _region.bits = static_cast<uint8_t>(layout.bits);
  _region.value = layout.value;
  if (layout.exceptions != 0) {
    _region.shift = PickShift(planned.rows, layout.exceptions);
    _region.exception_bytes =
      planned.max <= std::numeric_limits<uint16_t>::max() ? 2 : 4;
  }
  _bases.clear();
  _direct.clear();
  _overflow_rows.clear();
  _overflow_values.clear();
}

void NormColumnWriter::End() {
  auto region = std::exchange(_region, {});
  if (region.stats.rows == 0) {
    return;
  }
  if (region.stats.max == 0) {
    region = {.stats = region.stats};
  } else if (!_windows.empty()) {
    WriteDirectory(region);
  }
  WriteExceptions(region);
  _meta.row_count += region.stats.rows;
  _meta.regions.push_back(region);
}

duckdb::WriteStream& NormColumnWriter::Out() {
  if (!_out) {
    _out = &_open();
  }
  return *_out;
}

byte_type* NormColumnWriter::Staging(size_t bytes) {
  if (_staging.size() < bytes) {
    _staging.resize(bytes);
  }
  return _staging.data();
}

uint32_t NormColumnWriter::Escape(uint64_t row, uint32_t value) {
  const uint64_t bucket = row >> _region.shift;
  if (bucket >= _bases.size()) {
    _bases.resize(bucket + 1, static_cast<uint32_t>(_direct.size()));
  }
  const auto local = static_cast<uint32_t>(_direct.size()) - _bases.back();
  if (local == kNormDirect) {
    _overflow_rows.push_back(static_cast<uint32_t>(row));
    _overflow_values.push_back(value);
    return NormOverflowCode(_region.bits);
  }
  _direct.push_back(value);
  return NormFirstCode(_region.bits) + local;
}

template<size_t Bytes, typename EntryAt>
void NormColumnWriter::EncodeSlotsOf(size_t count, EntryAt entry_at) {
  const bool escapes = _region.exception_bytes != 0;
  const uint32_t first_code = NormFirstCode(Bytes * 8);
  for (size_t at = 0; at < count; at += kStagingRows) {
    const auto slots = std::min(kStagingRows, count - at);
    auto* out = Staging(slots * Bytes);
    for (size_t i = 0; i != slots; ++i) {
      auto [row, v] = entry_at(at + i);
      if (escapes && v >= first_code) [[unlikely]] {
        v = Escape(row, v);
      }
      SDB_ASSERT(escapes || Bytes == 4 || v < first_code);
      if constexpr (Bytes == 1) {
        out[i] = static_cast<byte_type>(v);
      } else if constexpr (Bytes == 2) {
        absl::little_endian::Store16(out + i * 2, static_cast<uint16_t>(v));
      } else {
        absl::little_endian::Store32(out + i * 4, v);
      }
    }
    _out->WriteData(out, slots * Bytes);
  }
}

template<typename EntryAt>
void NormColumnWriter::EncodeSlots(size_t count, EntryAt entry_at) {
  switch (_region.bits) {
    case 0:
      return;
    case 8:
      return EncodeSlotsOf<1>(count, entry_at);
    case 16:
      return EncodeSlotsOf<2>(count, entry_at);
    default:
      return EncodeSlotsOf<4>(count, entry_at);
  }
}

void NormColumnWriter::EncodeValues(std::span<const uint32_t> values,
                                    uint64_t first_row) {
  if (_region.bits == 0) {
    SDB_ASSERT(
      absl::c_all_of(values, [&](uint32_t v) { return v == _region.value; }));
    return;
  }
  if (values.empty()) {
    return;
  }
  if (first_row == 0) {
    _region.file_offset = Out().Position();
  }
  EncodeSlots(values.size(), [&](size_t i) {
    return NormEntry{static_cast<uint32_t>(first_row + i), values[i]};
  });
}

void NormColumnWriter::EncodeEntries(std::span<const NormEntry> entries,
                                     uint64_t base, uint64_t first_row,
                                     uint64_t rows) {
  if (_region.bits == 0) {
    SDB_ASSERT(entries.size() == (_region.value == 0 ? 0 : rows));
    return;
  }
  std::array<uint32_t, kStagingRows> values;
  auto entry = entries.begin();
  for (uint64_t at = 0; at != rows;) {
    const auto n = std::min<uint64_t>(rows - at, kStagingRows);
    std::memset(values.data(), 0, n * sizeof(uint32_t));
    for (; entry != entries.end() && entry->row - base < at + n; ++entry) {
      values[entry->row - base - at] = entry->value;
    }
    EncodeValues({values.data(), n}, first_row + at);
    at += n;
  }
  SDB_ASSERT(entry == entries.end());
}

void NormColumnWriter::Finalize() {
  SDB_ASSERT(!_open_region);
  if (_staged != _sealed.rows) {
    SealRowGroup();
  }
  if (_staged != 0) {
    SealEntries();
  }
  _values = {};
  _entries = {};
  _window = {};
  _windows = {};
  _bases = {};
  _direct = {};
  _overflow_rows = {};
  _overflow_values = {};
  _staging = {};
}

}  // namespace irs
