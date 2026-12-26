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

#include <algorithm>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/dictionary_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/immutable_strings.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/storage/buffer/buffer_handle.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/dictionary_cache.hpp"
#include "iresearch/formats/column/codecs/frame_meta.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.hpp"
#include "iresearch/formats/column/codecs/text/text_function.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::codecs::text {

using duckdb::const_data_ptr_t;
using duckdb::data_ptr_t;
using duckdb::idx_t;
using duckdb::string_t;

template<Shape S, typename Leaf>
struct EntryFrames {
  static constexpr bool kDedup = S == Shape::Dictionary;
  static constexpr uint32_t kFirstEntry = kDedup ? 1 : 0;

  EntryFrames(const ColumnSegment& segment, duckdb::BufferHandle handle_p,
              bool load)
    : handle{std::move(handle_p)},
      base{handle.GetDataMutable()},
      header{SegmentHeader(base, segment, S, Leaf::kCodec)},
      type{segment.type},
      length_reader{base + header.off_lengths, header.length_width},
      streams{segment.cache_slot.streams} {
    if (!load) {
      return;
    }
    LoadFrames();
    if (!kDedup && streams) {
      leaf.emplace(segment, *this);
      return;
    }
    if constexpr (kDedup) {
      dictionary = duckdb::DictionaryVector::CreateReusableDictionary(
        type, header.entry_count);
    } else {
      dictionary = std::make_shared<duckdb::DictionaryEntry>(
        duckdb::Vector{type, header.entry_count});
      duckdb::FlatVector::SetSize(dictionary->data, header.entry_count);
    }
    auto& dict_data = dictionary->data;
    values = duckdb::FlatVector::GetDataMutable<string_t>(dict_data);
    if (!streams) {
      heap = duckdb::char_ptr_cast(
        duckdb::StringVector::GetStringAllocator(dict_data).Allocate(
          header.raw_bytes + frames.size() * kFrameSlack));
    }
    duckdb::StringVector::AddAuxiliaryData(
      dict_data, std::make_unique<ImmutablePayloads>());
    leaf.emplace(segment, *this);
  }

  void LoadFrames() {
    frames.resize(header.frame_count);
    frame_off.resize(header.frame_count);
    decoded.assign(header.frame_count, 0);
    uint64_t raw = 0;
    for (uint32_t i = 0; i < header.frame_count; ++i) {
      const auto f = FrameAt(base + header.off_frames, i);
      if (!((i == 0 ? f.first_entry == kFirstEntry
                    : f.first_entry > frames[i - 1].first_entry) &&
            f.first_entry < header.entry_count &&
            CompEnd(f) <= header.data_size &&
            raw + f.raw_len <= header.raw_bytes)) [[unlikely]] {
        ThrowCorrupted("text", "frame table is inconsistent");
      }
      frames[i] = f;
      frame_off[i] = raw + i * kFrameSlack;
      raw += f.raw_len;
    }
    if (!(raw == header.raw_bytes &&
          (header.frame_count != 0 || header.entry_count == kFirstEntry)))
      [[unlikely]] {
      ThrowCorrupted("text", "frame table is inconsistent");
    }
  }

  uint32_t FrameEnd(uint32_t f) const noexcept {
    return f + 1 < frames.size() ? frames[f + 1].first_entry
                                 : header.entry_count;
  }

  uint32_t FrameOf(uint32_t entry) const noexcept {
    const auto it = absl::c_upper_bound(
      frames, entry,
      [](uint32_t e, const FrameMeta& m) { return e < m.first_entry; });
    SDB_ASSERT(it != frames.begin());
    return static_cast<uint32_t>(it - frames.begin()) - 1;
  }

  bool Complete() const noexcept { return decoded_count == frames.size(); }

  void DecodeAll() {
    for (uint32_t f = 0; f < frames.size(); ++f) {
      if (!decoded[f]) {
        DecodeFrame(f);
      }
    }
  }

  IRS_NO_INLINE void DecodeFrame(uint32_t f) {
    SDB_ASSERT(!decoded[f]);
    leaf->DecodeFrame(*this, f, FrameOut(f));
    decoded[f] = 1;
    ++decoded_count;
  }

  char* FrameOut(uint32_t f) {
    if (heap) {
      return heap + frame_off[f];
    }
    SDB_ASSERT(streams);
    auto frame = std::make_shared<FrameBytes>(frames[f].raw_len);
    char* out = frame->data.get();
    duckdb::StringVector::AddAuxiliaryData(
      dictionary->data, std::make_unique<FrameReference>(std::move(frame)));
    return out;
  }

  void LocateFrame(uint32_t e, uint32_t& f) const noexcept {
    if (f == kNoFrame || e < frames[f].first_entry || e >= FrameEnd(f)) {
      f = FrameOf(e);
    }
  }

  void EnsureEntry(uint32_t e, uint32_t& f, bool sparse) {
    LocateFrame(e, f);
    if (decoded[f]) {
      return;
    }
    if constexpr (Sorted(Leaf::kCodec)) {
      if (sparse) {
        leaf->EnsureEntry(*this, e, f);
        return;
      }
    }
    DecodeFrame(f);
  }

  void EnsureRange(uint32_t first, uint32_t end) {
    SDB_ASSERT(first < end);
    if (Complete()) {
      return;
    }
    for (auto f = FrameOf(first);; ++f) {
      if (!decoded[f]) {
        DecodeFrame(f);
      }
      if (FrameEnd(f) >= end) {
        return;
      }
    }
  }

  void WriteRange(duckdb::Vector& result, idx_t result_offset, uint32_t first,
                  uint32_t end) {
    EnsureRange(first, end);
    WriteRefs(result, result_offset, end - first,
              [first](idx_t i) { return first + i; });
  }

  template<typename Entry>
  void EnsureEach(idx_t count, Entry entry_at) {
    const bool sparse = count <= kSparseRows;
    uint32_t f = kNoFrame;
    for (idx_t i = 0; i < count; ++i) {
      const auto e = static_cast<uint32_t>(entry_at(i));
      if (e >= kFirstEntry) {
        EnsureEntry(e, f, sparse);
      }
    }
  }

  template<typename Entry>
  void EnsureRows(idx_t count, Entry entry_at) {
    uint32_t f = kNoFrame;
    for (idx_t i = 0; i < count; ++i) {
      const auto e = static_cast<uint32_t>(entry_at(i));
      if (e < kFirstEntry) {
        continue;
      }
      LocateFrame(e, f);
      if (!decoded[f]) {
        leaf->EnsureRow(*this, e, f);
      }
    }
  }

  template<typename Entry>
  void EnsureSparse(idx_t count, Entry entry_at, uint32_t window_first,
                    uint32_t window_end) {
    if (Complete()) {
      return;
    }
    auto f = sparse_frame;
    for (idx_t i = 0; i < count;) {
      const auto e = static_cast<uint32_t>(entry_at(i));
      SDB_ASSERT(f == kNoFrame || e >= frames[f].first_entry);
      if (f == kNoFrame || e >= FrameEnd(f)) {
        f = FrameOf(e);
      }
      const auto first = frames[f].first_entry;
      const auto end = FrameEnd(f);
      auto last = e;
      uint64_t distinct = 1;
      auto j = i + 1;
      for (; j < count; ++j) {
        const auto next = static_cast<uint32_t>(entry_at(j));
        SDB_ASSERT(next >= first);
        if (next >= end) {
          break;
        }
        distinct += next != last;
        last = next;
      }
      if (!decoded[f]) {
        const auto lo = std::max(window_first, first);
        const auto hi = std::min(window_end, end);
        SDB_ASSERT(lo < hi);
        const uint64_t range = hi - lo;
        const uint64_t entry_bytes = frames[f].raw_len / (end - first);
        if ((distinct <= kSparseRows && range < end - first) ||
            distinct * (entry_bytes + entry_bytes / 8 + kSingleRowCost) <=
              range * (entry_bytes + kFrameRowCost)) {
          for (auto k = i; k < j; ++k) {
            leaf->EnsureEntry(*this, static_cast<uint32_t>(entry_at(k)), f);
          }
        } else {
          DecodeFrame(f);
        }
      }
      i = j;
    }
    sparse_frame = f;
  }

  template<typename Entry>
  IRS_FORCE_INLINE void WriteRefs(duckdb::Vector& result, idx_t result_offset,
                                  idx_t count, Entry entry_at) {
    ReferenceHeap(result);
    auto writer =
      duckdb::FlatVector::Writer<string_t>(result, count, result_offset);
    for (idx_t i = 0; i < count; ++i) {
      writer.WriteStringRef(values[entry_at(i)]);
    }
  }

  const char* Data() const noexcept {
    return reinterpret_cast<const char*>(base + header.off_data);
  }

  void Keep(uint32_t e, std::string_view v) noexcept {
    std::construct_at(values + e, v);
  }

  uint64_t CacheBytes() const noexcept {
    return DictionaryBytes(header) + (leaf ? leaf->HeapBytes() : 0);
  }

  void ReferenceHeap(duckdb::Vector& result) {
    ReferenceOnce(heap_reference, dictionary->data, result);
  }

  HeapReference heap_reference;
  duckdb::BufferHandle handle;
  data_ptr_t base;
  Header header;
  duckdb::LogicalType type;
  PackedReader length_reader;
  bool streams;
  std::shared_ptr<duckdb::DictionaryEntry> dictionary;
  string_t* values = nullptr;
  char* heap = nullptr;
  std::vector<FrameMeta> frames;
  std::vector<uint64_t> frame_off;
  std::vector<uint8_t> decoded;
  size_t decoded_count = 0;
  uint32_t sparse_frame = kNoFrame;
  std::optional<Leaf> leaf;
};

template<typename Leaf>
struct FetchFrames {
  bool Switch(const ColumnSegment& segment, data_ptr_t base, Shape shape) {
    if (switched) {
      return false;
    }
    header = SegmentHeader(base, segment, shape, Leaf::kCodec);
    switched = true;
    lengths = PackedReader{base + header.off_lengths, header.length_width};
    leaf.Reset(header, base);
    decoded.reset();
    return true;
  }

  IRS_FORCE_INLINE void Emit(const ColumnSegment& segment, data_ptr_t base,
                             uint32_t entry, duckdb::Vector& result, idx_t at,
                             bool batched) {
    if (header.frame_count == 0) [[unlikely]] {
      ThrowCorrupted("text", "frame table is inconsistent");
    }
    if (entry < frame.first_entry || entry >= frame_end) {
      const auto* table = base + header.off_frames;
      frame_index = FrameOfEntry(table, header.frame_count, entry);
      frame = FrameAt(table, frame_index);
      frame_end = frame_index + 1 < header.frame_count
                    ? FrameAt(table, frame_index + 1).first_entry
                    : header.entry_count;
      if (!(frame.first_entry <= entry && frame.raw_len <= header.raw_bytes &&
            CompEnd(frame) <= header.data_size)) [[unlikely]] {
        ThrowCorrupted("text", "frame table is inconsistent");
      }
    }
    leaf.Emit(segment, header, base, lengths, frame_index, frame, entry, result,
              at, batched);
  }

  bool switched = false;
  uint32_t frame_index = 0;
  uint32_t frame_end = 0;
  FrameMeta frame{};
  Header header;
  PackedReader lengths{nullptr, 0};
  ScratchVector<EntryAt> order;
  std::shared_ptr<DecodedDictionary> decoded;
  HeapReference heap_reference;
  typename Leaf::Fetch leaf;
};

template<typename Scan>
std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment) {
  return std::make_unique<Scan>(segment, segment.Pin());
}

template<typename Scan>
void ScanVector(const ColumnSegment&, ColumnScanState& state, idx_t scan_count,
                duckdb::Vector& result, idx_t result_offset,
                duckdb::ScanVectorType scan_type) {
  auto& scan = utils::downCast<Scan>(*state.scan_state);
  if (scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR) {
    scan.ScanVector(result, state.GetPositionInSegment(), scan_count);
    return;
  }
  scan.ScanFlat(result, result_offset, state.GetPositionInSegment(),
                scan_count);
}

template<typename Scan>
void Select(const ColumnSegment&, ColumnScanState& state, idx_t vector_count,
            duckdb::Vector& result, idx_t result_offset,
            const duckdb::SelectionVector& sel, idx_t sel_count,
            duckdb::ScanVectorType scan_type) {
  utils::downCast<Scan>(*state.scan_state)
    .Select(result, result_offset, state.GetPositionInSegment(), vector_count,
            sel, sel_count, scan_type);
}

template<typename Scan>
void Filter(const ColumnSegment&, ColumnScanState& state, idx_t vector_count,
            duckdb::Vector& result, duckdb::SelectionVector& sel,
            idx_t& sel_count, const duckdb::TableFilter& filter,
            duckdb::TableFilterState& filter_state) {
  utils::downCast<Scan>(*state.scan_state)
    .Filter(result, state.GetPositionInSegment(), vector_count, sel, sel_count,
            filter, filter_state);
}

template<typename Scan>
std::shared_ptr<DecodedDictionary> DecodeWhole(const ColumnSegment& segment) {
  Scan scan{segment, segment.Pin()};
  scan.EnsureDictionary();
  const auto bytes = scan.entries.CacheBytes();
  return std::make_shared<DecodedDictionary>(std::move(scan.entries.dictionary),
                                             bytes);
}

template<typename Scan>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t result_offset) {
  SDB_ASSERT(!segment.cache_slot.streams);
  using Fetch = typename Scan::Fetch;
  auto& handle = state.GetOrInsertHandle(segment);
  auto* base = handle.GetDataMutable();
  auto& fetch = state.GetOrCreateSegmentState<Fetch>(
    [] { return std::make_unique<Fetch>(); });
  auto& frames = fetch.frames;
  if (frames.Switch(segment, base, Scan::kShape)) {
    fetch.Reset(segment);
  }
  if (count == 1) {
    const auto at = result_offset + result_sel.get_index(0);
    const auto entry = fetch.ReadOne(base, rows[0]);
    if constexpr (Scan::kShape == Shape::Dictionary) {
      if (entry == 0) {
        duckdb::FlatVector::ValidityMutable(result).SetInvalid(at);
        return;
      }
    }
    if constexpr (Scan::kDecodesWhole) {
      if (!frames.decoded && fetch.Whole()) {
        frames.decoded = DecodeWhole<Scan>(segment);
      }
    }
    if (frames.decoded) {
      const EntryAt one{.entry = entry, .at = at};
      EmitDecoded(*frames.decoded, std::span<const EntryAt>{&one, 1}, result,
                  frames.heap_reference);
      return;
    }
    frames.Emit(segment, base, entry, result, at, false);
    if constexpr (Scan::kDecodesWhole) {
      if (fetch.Whole()) {
        frames.decoded = DecodeWhole<Scan>(segment);
      }
    }
    return;
  }
  fetch.Read(base, rows, count, result, result_sel, result_offset);
  auto& order = frames.order;
  const bool batched = order.size() > 1;
  if constexpr (Scan::kDecodesWhole) {
    if (!frames.decoded) {
      if (fetch.Whole()) {
        frames.decoded = DecodeWhole<Scan>(segment);
      } else if (batched && fetch.PlanBatch(base)) {
        frames.decoded = DecodeWhole<Scan>(segment);
      }
    }
  } else {
    [[maybe_unused]] const bool whole = fetch.PlanBatch(base);
    SDB_ASSERT(!whole);
  }
  if (frames.decoded) {
    EmitDecoded(*frames.decoded, order, result, frames.heap_reference);
    return;
  }
  auto* strings = duckdb::FlatVector::GetDataMutable<string_t>(result);
  for (size_t i = 0; i < order.size(); ++i) {
    if (i != 0 && order[i].entry == order[i - 1].entry) {
      strings[order[i].at] = strings[order[i - 1].at];
      continue;
    }
    frames.Emit(segment, base, order[i].entry, result, order[i].at, batched);
    if constexpr (Scan::kDecodesWhole) {
      if (fetch.Whole()) {
        frames.decoded = DecodeWhole<Scan>(segment);
        EmitDecoded(*frames.decoded,
                    std::span<const EntryAt>{order}.subspan(i + 1), result,
                    frames.heap_reference);
        return;
      }
    }
  }
}

template<typename Scan>
BlockEntries Entries(const ColumnSegment&, ColumnScanState& state,
                     const duckdb::TableFilter* filter,
                     duckdb::TableFilterState* filter_state) {
  auto& scan = utils::downCast<Scan>(*state.scan_state);
  SDB_ASSERT(!scan.entries.streams);
  const auto first = scan.nullable ? Scan::kNullEntry : Scan::kFirstEntry;
  const auto count = scan.entries.header.entry_count;
  BlockEntries entries{.different = count - first, .complete = true};
  if (filter) {
    entries.count = scan.AcceptEntries(*filter, *filter_state);
    return entries;
  }
  scan.EnsureDictionary();
  entries.dictionary = scan.entries.dictionary;
  entries.first = first;
  entries.count = count;
  return entries;
}

template<typename Scan>
void EntryValues(const ColumnSegment&, ColumnScanState& state, uint32_t first,
                 idx_t count, duckdb::Vector& result) {
  auto& scan = utils::downCast<Scan>(*state.scan_state);
  scan.WriteCodes(result, 0,
                  duckdb::SelectionVector{scan.accepted.data() + first, count},
                  count);
}

template<typename Scan>
inline constexpr DecompressionFunction kStringDecompression = [] consteval {
  DecompressionFunction f{
    .init_scan = InitScan<Scan>,
    .scan = ScanVector<Scan>,
    .select = Select<Scan>,
    .fetch_rows = FetchRows<Scan>,
    .get_segment_info = SegmentInfo,
    .validity = Scan::kValidity,
  };
  if constexpr (Scan::kShape == Shape::Dictionary) {
    f.filter = Filter<Scan>;
    f.entries = Entries<Scan>;
    f.entry_values = EntryValues<Scan>;
  }
  return f;
}();

template<typename Scan, typename Compression,
         const CompressionFunction& kFunction = kTextFunction<Compression>>
consteval Codec StringCodec() {
  static_assert(Compression::kCodec == Scan::kCodec);
  static_assert(Compression::kShape == Scan::kShape);
  return {
    .type = CodecOf(Scan::kShape, Scan::kCodec),
    .compression = {&kFunction, 1},
    .decompression = kStringDecompression<Scan>,
  };
}

}  // namespace irs::codecs::text
