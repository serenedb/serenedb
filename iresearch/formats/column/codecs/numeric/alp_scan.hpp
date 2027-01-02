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
#include <array>
#include <cstring>
#include <memory>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/numeric/alp_primitives.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/scan_type.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::codecs::alp {

inline constexpr duckdb::idx_t kDecodeDistance = kVectorSize / 64;
inline constexpr uint32_t kPackedAlignment = sizeof(uint32_t);

constexpr duckdb::idx_t PackedPadding(duckdb::idx_t vector_start,
                                      uint32_t header_size) noexcept {
  return (kPackedAlignment - (vector_start + header_size) % kPackedAlignment) %
         kPackedAlignment;
}

struct SegmentLayout {
  duckdb::const_data_ptr_t base = nullptr;
  uint32_t data_start = 0;
  uint32_t data_end = 0;
  uint32_t vector_count = 0;
};

inline uint32_t MetadataEnd(duckdb::const_data_ptr_t base, duckdb::idx_t size,
                            uint32_t header_size, std::string_view codec) {
  const uint32_t metadata_end =
    size < kMetadataPointerSize ? 0 : duckdb::Load<uint32_t>(base);
  if (metadata_end < header_size) [[unlikely]] {
    ThrowCorrupted(codec, "metadata ends before the segment header");
  }
  if (metadata_end > size) [[unlikely]] {
    ThrowCorrupted(codec, "metadata offset table exceeds the segment");
  }
  return metadata_end;
}

inline SegmentLayout ReadLayout(duckdb::const_data_ptr_t base,
                                uint32_t data_start, uint32_t metadata_end,
                                duckdb::idx_t count, std::string_view codec) {
  const duckdb::idx_t vector_count =
    count / kVectorSize + (count % kVectorSize != 0);
  if (data_start > metadata_end ||
      vector_count > (metadata_end - data_start) / kMetadataPointerSize)
    [[unlikely]] {
    ThrowCorrupted(codec, "metadata offset table exceeds the segment");
  }
  return {
    .base = base,
    .data_start = data_start,
    .data_end =
      static_cast<uint32_t>(metadata_end - vector_count * kMetadataPointerSize),
    .vector_count = static_cast<uint32_t>(vector_count),
  };
}

[[noreturn]] IRS_NO_INLINE inline void ThrowVectorOffsets(
  std::string_view codec) {
  ThrowCorrupted(codec, "vector offsets do not describe a data range");
}

IRS_FORCE_INLINE inline duckdb::const_data_ptr_t OffsetEntry(
  const SegmentLayout& layout, duckdb::idx_t vector_index) noexcept {
  SDB_ASSERT(vector_index < layout.vector_count);
  return layout.base + layout.data_end +
         (layout.vector_count - 1 - vector_index) * kMetadataPointerSize;
}

IRS_FORCE_INLINE inline duckdb::const_data_ptr_t VectorStart(
  const SegmentLayout& layout, duckdb::idx_t vector_index) noexcept {
  return layout.base +
         duckdb::Load<uint32_t>(OffsetEntry(layout, vector_index));
}

IRS_FORCE_INLINE inline std::span<const uint8_t> VectorBytes(
  const SegmentLayout& layout, duckdb::idx_t vector_index, uint32_t min_size,
  std::string_view codec) {
  const auto* entry = OffsetEntry(layout, vector_index);
  const auto start = duckdb::Load<uint32_t>(entry);
  const auto end = vector_index + 1 < layout.vector_count
                     ? duckdb::Load<uint32_t>(entry - kMetadataPointerSize)
                     : layout.data_end;
  if (!(layout.data_start <= start && start <= end && end <= layout.data_end &&
        min_size <= end - start)) [[unlikely]] {
    ThrowVectorOffsets(codec);
  }
  return {layout.base + start, end - start};
}

IRS_FORCE_INLINE inline void CheckPackedAlignment(
  const SegmentLayout& layout, duckdb::const_data_ptr_t packed,
  std::string_view codec) {
  if ((packed - layout.base) % kPackedAlignment != 0) [[unlikely]] {
    ThrowVectorOffsets(codec);
  }
  SDB_ASSERT(reinterpret_cast<uintptr_t>(packed) % kPackedAlignment == 0);
}

template<typename State>
IRS_NO_INLINE const typename State::Value* DecodedVector(
  State& state, duckdb::idx_t vector_index) {
  auto& held = *state.vector_state;
  if (held.decoded_vector != vector_index) {
    LoadVector(state, vector_index, held.decoded_values);
    held.decoded_vector = vector_index;
  }
  return held.decoded_values;
}

template<typename State>
void SkipValues(State& state, duckdb::idx_t skip_count) {
  SDB_ASSERT(state.total_value_count <= state.count);
  SDB_ASSERT(skip_count <= state.count - state.total_value_count);
  state.total_value_count += skip_count;
}

template<typename State>
std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment) {
  return std::make_unique<State>(
    segment.Pin(), segment,
    std::make_unique_for_overwrite<typename State::VectorState>());
}

template<typename State>
void Scan(const ColumnSegment&, ColumnScanState& state,
          duckdb::idx_t scan_count, duckdb::Vector& result,
          duckdb::idx_t result_offset, duckdb::ScanVectorType) {
  auto& scan_state = utils::downCast<State>(*state.scan_state);
  SDB_ASSERT(scan_state.total_value_count <= scan_state.count);
  SDB_ASSERT(scan_count <= scan_state.count - scan_state.total_value_count);

  auto* current_result_ptr = ResultValues(scan_state, result);
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  current_result_ptr += result_offset;

  for (duckdb::idx_t scanned = 0; scanned < scan_count;) {
    const auto vector_index = scan_state.total_value_count / kVectorSize;
    const auto offset = scan_state.total_value_count % kVectorSize;
    const auto to_scan = std::min(scan_count - scanned, kVectorSize - offset);
    auto* values = current_result_ptr + scanned;
    if (to_scan == kVectorSize) {
      LoadVector(scan_state, vector_index, values);
    } else {
      std::memcpy(values, DecodedVector(scan_state, vector_index) + offset,
                  sizeof(typename State::Value) * to_scan);
    }
    scan_state.total_value_count += to_scan;
    scanned += to_scan;
  }
}

template<typename State>
void Skip(const ColumnSegment&, ColumnScanState& state,
          duckdb::idx_t skip_count) {
  SkipValues(utils::downCast<State>(*state.scan_state), skip_count);
}

template<typename State>
void Select(const ColumnSegment&, ColumnScanState& state,
            duckdb::idx_t vector_count, duckdb::Vector& result,
            duckdb::idx_t result_offset, const duckdb::SelectionVector& sel,
            duckdb::idx_t sel_count, duckdb::ScanVectorType) {
  auto& scan_state = utils::downCast<State>(*state.scan_state);
  SDB_ASSERT(vector_count <= scan_state.count - scan_state.total_value_count);
  auto* out = ResultValues(scan_state, result) + result_offset;
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  const auto start = scan_state.total_value_count;
  for (duckdb::idx_t i = 0; i < sel_count;) {
    const auto vector_index = (start + sel.get_index(i)) / kVectorSize;
    auto end = i + 1;
    while (end < sel_count &&
           (start + sel.get_index(end)) / kVectorSize == vector_index) {
      ++end;
    }
    if (end - i >= kSparseRows ||
        scan_state.vector_state->decoded_vector == vector_index) {
      const auto* decoded = DecodedVector(scan_state, vector_index);
      for (; i < end; ++i) {
        out[i] = decoded[(start + sel.get_index(i)) % kVectorSize];
      }
      continue;
    }
    const auto vector = OpenVector(scan_state, vector_index);
    for (; i < end; ++i) {
      out[i] =
        ValueAt(scan_state, vector, (start + sel.get_index(i)) % kVectorSize);
    }
  }
  SkipValues(scan_state, vector_count);
}

template<typename State>
struct FetchState final : SegmentScanState {
  FetchState(duckdb::BufferHandle handle, const ColumnSegment& segment)
    : scan_state{std::move(handle), segment} {}

  State scan_state;
  State::Vector held;
  duckdb::idx_t held_vector = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t opened_vector = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t previous_row = duckdb::DConstants::INVALID_INDEX;
  uint32_t opened_rows = 0;
  bool dense = false;
};

template<typename State>
IRS_FORCE_INLINE bool Dense(FetchState<State>& fetch_state,
                            const duckdb::idx_t* rows, duckdb::idx_t i,
                            duckdb::idx_t count, duckdb::idx_t last_vector) {
  const auto row = rows[i];
  const auto vector_index = row / kVectorSize;
  if (i + kSparseRows <= count &&
      rows[i + kSparseRows - 1] / kVectorSize == vector_index) {
    return true;
  }
  if (vector_index != fetch_state.opened_vector) {
    return false;
  }
  const bool near = row - fetch_state.previous_row <= kDecodeDistance;
  fetch_state.previous_row = row;
  return ++fetch_state.opened_rows >= kSparseRows ||
         (near && fetch_state.dense && vector_index == last_vector);
}

template<typename State>
bool HoldsDecoded(const FetchState<State>& fetch_state,
                  duckdb::idx_t vector_index) noexcept {
  const auto& held = fetch_state.scan_state.vector_state;
  return held && held->decoded_vector == vector_index;
}

template<typename State>
IRS_NO_INLINE void DecodeVector(FetchState<State>& fetch_state,
                                duckdb::idx_t vector_index) {
  auto& state = fetch_state.scan_state;
  if (!state.vector_state) {
    state.vector_state =
      std::make_unique_for_overwrite<typename State::VectorState>();
  }
  DecodedVector(state, vector_index);
  if (vector_index != fetch_state.opened_vector) {
    fetch_state.dense = fetch_state.opened_rows >= kSparseRows;
    fetch_state.opened_rows = 0;
  }
}

template<typename State>
IRS_FORCE_INLINE bool CopyOneDecoded(FetchState<State>& fetch_state,
                                     const duckdb::idx_t* rows,
                                     duckdb::idx_t count,
                                     typename State::Value* result,
                                     const duckdb::SelectionVector& sel) {
  if (count != 1 || !HoldsDecoded(fetch_state, rows[0] / kVectorSize)) {
    return false;
  }
  ++fetch_state.opened_rows;
  result[sel.get_index(0)] =
    fetch_state.scan_state.vector_state->decoded_values[rows[0] % kVectorSize];
  return true;
}

template<typename State>
IRS_NO_INLINE duckdb::idx_t CopyDecoded(FetchState<State>& fetch_state,
                                        const duckdb::idx_t* rows,
                                        duckdb::idx_t i, duckdb::idx_t count,
                                        typename State::Value* result,
                                        const duckdb::SelectionVector& sel) {
  const auto vector_index = rows[i] / kVectorSize;
  if (!HoldsDecoded(fetch_state, vector_index)) {
    DecodeVector(fetch_state, vector_index);
  }
  const auto* decoded = fetch_state.scan_state.vector_state->decoded_values;
  const auto first = i;
  const auto from = rows[i] % kVectorSize;
  if (const auto run = std::min<duckdb::idx_t>(count - i, kVectorSize - from);
      !sel.IsSet() && rows[i + run - 1] - rows[i] == run - 1) {
    std::copy_n(decoded + from, run, result + i);
    i += run;
  } else {
    do {
      result[sel.get_index(i)] = decoded[rows[i] % kVectorSize];
      ++i;
    } while (i < count && rows[i] / kVectorSize == vector_index);
  }
  fetch_state.opened_rows += static_cast<uint32_t>(i - first);
  return i;
}

template<typename State>
IRS_NO_INLINE duckdb::idx_t FetchApart(FetchState<State>& fetch_state,
                                       const duckdb::idx_t* rows,
                                       duckdb::idx_t i, duckdb::idx_t count,
                                       duckdb::idx_t last_vector,
                                       typename State::Value* result,
                                       const duckdb::SelectionVector& sel) {
  constexpr size_t kAtOnce = 16;
  struct Run {
    typename State::Vector vector;
    duckdb::idx_t vector_index;
    duckdb::idx_t end;
  };
  const auto& state = fetch_state.scan_state;
  std::array<Run, kAtOnce> runs;
  size_t opened = 0;
  auto end = i;
  const auto goes_on = [&](duckdb::idx_t vector_index) {
    return opened != 0 && runs[opened - 1].vector_index == vector_index;
  };
  do {
    const auto vector_index = rows[end] / kVectorSize;
    if (vector_index != fetch_state.opened_vector) {
      fetch_state.opened_vector = vector_index;
      fetch_state.previous_row = rows[end];
      fetch_state.dense = fetch_state.opened_rows >= kSparseRows;
      fetch_state.opened_rows = 1;
    }
    if (!goes_on(vector_index)) {
      runs[opened++].vector_index = vector_index;
      __builtin_prefetch(VectorStart(state.layout, vector_index));
    }
    runs[opened - 1].end = ++end;
  } while (end != count &&
           (opened != kAtOnce || goes_on(rows[end] / kVectorSize)) &&
           !HoldsDecoded(fetch_state, rows[end] / kVectorSize) &&
           !Dense(fetch_state, rows, end, count, last_vector));
  const auto found = std::span{runs}.first(opened);
  for (auto at = i; auto& run : found) {
    if (run.vector_index != fetch_state.held_vector) {
      fetch_state.held = OpenVector(state, run.vector_index);
      fetch_state.held_vector = run.vector_index;
    }
    run.vector = fetch_state.held;
    PrefetchValue(state, run.vector, rows[at] % kVectorSize);
    PrefetchValue(state, run.vector, rows[run.end - 1] % kVectorSize);
    at = run.end;
  }
  for (auto at = i; const auto& run : found) {
    for (; at != run.end; ++at) {
      result[sel.get_index(at)] =
        ValueAt(state, run.vector, rows[at] % kVectorSize);
    }
  }
  return end;
}

template<typename State>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const duckdb::idx_t* rows, duckdb::idx_t count,
               duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel,
               duckdb::idx_t result_offset) {
  SDB_ASSERT(count != 0 && rows[count - 1] < segment.count);
  auto& fetch_state = state.GetOrCreateSegmentState<FetchState<State>>([&] {
    return std::make_unique<FetchState<State>>(segment.Pin(), segment);
  });
  auto* result_data =
    duckdb::FlatVector::GetDataMutableUnsafe<typename State::Value>(result) +
    result_offset;
  if (CopyOneDecoded(fetch_state, rows, count, result_data, result_sel)) {
    return;
  }
  const duckdb::idx_t last_vector = rows[count - 1] / kVectorSize;
  for (duckdb::idx_t i = 0; i < count;) {
    if (HoldsDecoded(fetch_state, rows[i] / kVectorSize) ||
        Dense(fetch_state, rows, i, count, last_vector)) {
      i = CopyDecoded(fetch_state, rows, i, count, result_data, result_sel);
      continue;
    }
    i = FetchApart(fetch_state, rows, i, count, last_vector, result_data,
                   result_sel);
  }
}

}  // namespace irs::codecs::alp
