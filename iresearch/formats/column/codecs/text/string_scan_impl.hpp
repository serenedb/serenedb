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
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/dictionary_cache.hpp"
#include "iresearch/formats/column/codecs/frame_meta.hpp"
#include "iresearch/formats/column/codecs/text/function.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.hpp"
#include "iresearch/formats/column/codecs/via_strings.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "iresearch/vector/writer.hpp"
#include "re2/literal_finder.h"

namespace irs::codecs::text {

using duckdb::const_data_ptr_t;
using duckdb::data_ptr_t;
using duckdb::idx_t;
using duckdb::string_t;

template<Shape S, typename Leaf>
struct EntryFrames {
  static constexpr bool kDedup = S == Shape::Dictionary;
  static constexpr bool kKeepsFrames = kDedup || !kMeasuresCodes<Leaf>;
  static constexpr uint32_t kFirstEntry = kDedup ? 1 : 0;

  EntryFrames(const ColumnSegment& segment_p, duckdb::BufferHandle handle_p)
    : segment{&segment_p},
      handle{std::move(handle_p)},
      base{handle.GetDataMutable()},
      header{SegmentHeader(base, segment_p, S, Leaf::kCodec)},
      type{segment_p.type},
      length_reader{base + header.off_lengths, header.length_width},
      prefix_reader{base + header.off_lcps, header.lcp_width},
      streams{segment_p.cache_slot.streams} {}

  IRS_FORCE_INLINE void Open() {
    if (!leaf) [[unlikely]] {
      OpenLeaf();
    }
  }

  IRS_NO_INLINE void OpenLeaf() {
    OpenFrames();
    leaf.emplace(*segment, *this);
  }

  void OpenFrames() {
    if (frames.empty()) {
      LoadFrames();
    }
  }

  IRS_FORCE_INLINE void Allocate() {
    if (!values) [[unlikely]] {
      AllocateValues();
    }
  }

  IRS_NO_INLINE void AllocateValues() {
    Open();
    if (!kDedup && streams) {
      return;
    }
    if constexpr (kDedup) {
      dictionary = duckdb::DictionaryVector::CreateReusableDictionary(
        type, header.entry_count);
      if (header.sorted != 0) {
        dictionary->SetOrdered();
      }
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
          HeapSize()));
    }
    duckdb::StringVector::AddAuxiliaryData(
      dict_data, std::make_unique<ImmutablePayloads>());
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

  template<typename Entry, typename OnValue, typename OnFrame>
  IRS_FORCE_INLINE void ForEachFrame(idx_t count, Entry entry_at,
                                     OnValue&& on_value, OnFrame&& on_frame) {
    const auto visit = [&](idx_t i, idx_t end) IRS_NO_INLINE {
      const auto* strings = values;
      for (; i < end; ++i) {
        on_value(i, strings[entry_at(i)]);
      }
    };
    if (count == 0 || (kKeepsFrames && full)) {
      visit(0, count);
      return;
    }
    Open();
    for (idx_t i = 0; i < count;) {
      LocateFrame(entry_at(i), run_frame);
      const auto frame_end = FrameEnd(run_frame);
      const auto end = entry_at.Until(frame_end, i, count);
      if constexpr (!kMeasuresCodes<Leaf>) {
        if (!decoded[run_frame] && entry_at.Reached(end) < frame_end) {
          Allocate();
          DecodeFrame(run_frame);
        }
      }
      SDB_ASSERT(kKeepsFrames || !decoded[run_frame]);
      if (kKeepsFrames && decoded[run_frame]) {
        visit(i, end);
      } else {
        on_frame(*leaf, run_frame, i, end);
      }
      i = end;
    }
  }

  template<typename Visit>
  void ForEachContaining(const duckdb::TextNeedle& needle, Visit&& visit) {
    const char* const end = heap + frame_off.back() + frames.back().raw_len;
    uint32_t e = 0;
    const char* value = nullptr;
    const char* frame_end = nullptr;
    const auto enter = [&](uint32_t f) {
      e = frames[f].first_entry;
      value = heap + frame_off[f];
      frame_end = value + frames[f].raw_len;
    };
    uint32_t f = 0;
    enter(f);
    while (const char* hit = needle.finder.Find(needle.text, value, end)) {
      if (hit >= frame_end) {
        while (f + 1 < frames.size() && hit >= heap + frame_off[f + 1]) {
          enter(++f);
        }
        if (hit >= frame_end) {
          SDB_ASSERT(f + 1 < frames.size());
          enter(++f);
          continue;
        }
      }
      auto size = values[e].GetSize();
      while (value + size <= hit) {
        value += size;
        size = values[++e].GetSize();
      }
      value += size;
      if (hit + needle.text.size() <= value) {
        visit(e);
      }
      ++e;
    }
  }

  template<ColumnOutput O, typename Entry>
  void Derive(idx_t count, Entry entry_at, OutputArgs args,
              duckdb::Vector& result, OutputValue<O>* out) {
    if constexpr (O == ColumnOutput::Substring) {
      SliceWriter slices{args, head_bytes, result, out};
      bool refers = false;
      ForEachFrame(
        count, entry_at,
        [&](idx_t i, const string_t& value) IRS_FORCE_INLINE {
          if (kDedup && value.GetSize() > args.uncut) {
            slices.Write(i, value.AsView());
          } else {
            out[i] = OutputOf<O>(value, args);
            refers = true;
          }
        },
        [&](auto& reader, uint32_t f, idx_t i, idx_t end) {
          reader.FrameHeads(*this, f, i, end, entry_at, slices);
        });
      head_bytes = slices.Want();
      if (refers) {
        ReferenceHeap(result);
      }
    } else {
      Lengths<O>(count, entry_at,
                 [&](idx_t i, uint64_t length)
                   IRS_FORCE_INLINE { out[i] = static_cast<int64_t>(length); });
    }
  }

  template<ColumnOutput O, typename Entry, typename Visit>
  IRS_FORCE_INLINE void Lengths(idx_t count, Entry entry_at, Visit&& visit) {
    if constexpr (O == ColumnOutput::NonZeroLength && Leaf::kPrefixedEntries) {
      length_reader.ForEach(
        entry_at, 0, count,
        [&](idx_t i, uint32_t len, uint32_t prefix)
          IRS_FORCE_INLINE { visit(i, uint64_t{(len | prefix) != 0}); },
        prefix_reader);
    } else if constexpr (kFromSizes<Leaf, O>) {
      length_reader.ForEach(
        entry_at, 0, count, [&](idx_t i, uint32_t len) IRS_FORCE_INLINE {
          visit(i, O == ColumnOutput::NonZeroLength ? uint64_t{len != 0}
                                                    : uint64_t{len});
        });
    } else {
      ForEachFrame(
        count, entry_at,
        [&](idx_t i, const string_t& value) IRS_FORCE_INLINE {
          visit(i, static_cast<uint64_t>(OutputOf<O>(value)));
        },
        [&](auto& reader, uint32_t f, idx_t i, idx_t end) {
          reader.template FrameLengths<O>(*this, f, i, end, entry_at, visit);
        });
    }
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
    auto* out = FrameOut(f);
    leaf->DecodeFrame(*this, f, out);
    std::memset(out + frames[f].raw_len, 0, kFrameSlack);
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
    WriteRefs(result, result_offset, end - first, EntryRun{first});
  }

  template<typename Entry>
  void EnsureEach(idx_t count, Entry entry_at, bool sparse) {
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

  void EnsureSparse(idx_t count, SelectedEntries entry_at) {
    if (Complete()) {
      return;
    }
    auto f = sparse_frame;
    for (idx_t i = 0; i < count;) {
      const auto e = entry_at(i);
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
        const auto next = entry_at(j);
        SDB_ASSERT(next >= first);
        if (next >= end) {
          break;
        }
        distinct += next != last;
        last = next;
      }
      if (!decoded[f]) {
        const auto lo = std::max(entry_at.first, first);
        const auto hi = std::min(entry_at.end, end);
        SDB_ASSERT(lo < hi);
        const uint64_t range = hi - lo;
        const uint64_t entry_bytes = frames[f].raw_len / (end - first);
        if ((distinct <= kSparseRows && range < end - first) ||
            distinct * (entry_bytes + entry_bytes / 8 + kSingleRowCost) <=
              range * (entry_bytes + kFrameRowCost)) {
          for (auto k = i; k < j; ++k) {
            leaf->EnsureEntry(*this, entry_at(k), f);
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

  uint64_t HeapSize() const noexcept {
    return header.raw_bytes + frames.size() * kFrameSlack;
  }

  uint64_t CacheBytes() const noexcept {
    return DictionaryBytes(header) + (leaf ? leaf->HeapBytes() : 0);
  }

  void ReferenceHeap(duckdb::Vector& result) {
    ReferenceOnce(heap_reference, dictionary->data, result);
  }

  HeapReference heap_reference;
  const ColumnSegment* segment;
  duckdb::BufferHandle handle;
  data_ptr_t base;
  Header header;
  duckdb::LogicalType type;
  PackedReader length_reader;
  PackedReader prefix_reader;
  bool streams;
  bool full = false;
  std::shared_ptr<duckdb::DictionaryEntry> dictionary;
  string_t* values = nullptr;
  char* heap = nullptr;
  std::vector<FrameMeta> frames;
  std::vector<uint64_t> frame_off;
  std::vector<uint8_t> decoded;
  size_t decoded_count = 0;
  uint32_t sparse_frame = kNoFrame;
  uint32_t run_frame = kNoFrame;
  uint64_t head_bytes = 0;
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

  IRS_FORCE_INLINE void Locate(data_ptr_t base, uint32_t entry) {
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
  }

  IRS_FORCE_INLINE void Emit(const ColumnSegment& segment, data_ptr_t base,
                             uint32_t entry, duckdb::Vector& result, idx_t at,
                             bool batched) {
    Locate(base, entry);
    leaf.Emit(segment, header, base, lengths, frame_index, frame, entry, result,
              at, batched);
  }

  uint64_t ByteLength(const ColumnSegment& segment, data_ptr_t base,
                      uint32_t entry) {
    if constexpr (Leaf::kStoredSizes) {
      return lengths.At(entry);
    } else {
      Locate(base, entry);
      return leaf.ByteLength(segment, header, base, lengths, frame_index, frame,
                             entry);
    }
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

inline uint64_t PrefixBytes(duckdb::const_data_ptr_t base,
                            uint64_t size) noexcept {
  if (size < kHeaderSize) {
    return size;
  }
  const auto h = duckdb::Load<Header>(base);
  if (h.version != kSegmentVersion || h.off_symtab > h.off_data ||
      h.off_data > size) {
    return size;
  }
  return h.off_symtab;
}

inline duckdb::FileRange CodesRange(const_data_ptr_t base, uint64_t size,
                                    uint64_t, duckdb::CompressionType codec) {
  const auto h = Header::Parse(base, size, codec);
  return {.offset = h.off_codes, .size = h.off_symtab - h.off_codes};
}

template<typename Scan>
void ScanVector(const ColumnSegment&, ColumnScanState& state, idx_t scan_count,
                duckdb::Vector& result, idx_t result_offset,
                duckdb::ScanVectorType scan_type) {
  auto& scan = utils::downCast<Scan>(*state.scan_state);
  if (scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR) {
    scan.ScanVector(state, result, scan_count);
    return;
  }
  scan.ScanFlat(state, result, result_offset, scan_count);
}

template<typename Scan>
void Select(const ColumnSegment&, ColumnScanState& state, idx_t vector_count,
            duckdb::Vector& result, idx_t result_offset,
            const duckdb::SelectionVector& sel, idx_t sel_count,
            duckdb::ScanVectorType scan_type) {
  utils::downCast<Scan>(*state.scan_state)
    .Select(state, result, result_offset, vector_count, sel, sel_count,
            scan_type);
}

template<typename Scan>
void Filter(const ColumnSegment&, ColumnScanState& state, idx_t vector_count,
            duckdb::Vector& result, duckdb::SelectionVector& sel,
            idx_t& sel_count, duckdb::TableFilterState& filter_state) {
  utils::downCast<Scan>(*state.scan_state)
    .Filter(state, result, vector_count, sel, sel_count, filter_state);
}

template<typename Scan>
std::shared_ptr<DecodedDictionary> DecodeWhole(const ColumnSegment& segment) {
  typename Scan::Entries whole{segment, segment.Pin()};
  whole.EnsureDictionary();
  auto& entries = whole.entries;
  const auto bytes = entries.CacheBytes();
  return std::make_shared<DecodedDictionary>(
    std::move(entries.dictionary), duckdb::CachedTexts{.cached_size = bytes},
    entries.heap);
}

template<typename Fetch>
Fetch& OpenFetch(const ColumnSegment& segment, ColumnFetchState& state,
                 data_ptr_t base) {
  auto& fetch = state.GetOrCreateSegmentState<Fetch>(
    [] { return std::make_unique<Fetch>(); });
  if (fetch.frames.Switch(segment, base, Fetch::kShape)) {
    fetch.Reset(segment);
  }
  return fetch;
}

template<typename Fetch>
bool DecodesWhole(Fetch& fetch, const_data_ptr_t base) {
  return fetch.Whole() ||
         (fetch.frames.order.size() > 1 && fetch.PlanBatch(base));
}

template<typename Scan>
void DecodeWhenWorth(const ColumnSegment& segment, typename Scan::Fetch& fetch,
                     const_data_ptr_t base) {
  auto& frames = fetch.frames;
  if (!frames.decoded && DecodesWhole(fetch, base)) {
    frames.decoded = DecodeWhole<Scan>(segment);
  }
}

template<typename Scan, ColumnOutput O>
void FetchLengths(const ColumnSegment& segment, ColumnFetchState& state,
                  const idx_t* rows, idx_t count, duckdb::Vector& result,
                  const duckdb::SelectionVector& result_sel,
                  idx_t result_offset) {
  auto* base = state.GetOrInsertHandle(segment).GetDataMutable();
  auto& fetch = OpenFetch<typename Scan::Fetch>(segment, state, base);
  auto& frames = fetch.frames;
  fetch.Read(base, rows, count, result, result_sel, result_offset);
  const auto& order = frames.order;
  auto* lengths = duckdb::FlatVector::GetDataMutable<int64_t>(result);
  if constexpr (Scan::kShape == Shape::Dictionary &&
                !Scan::Leaf::kStoredSizes) {
    if (fetch.room) {
      DecodeWhenWorth<Scan>(segment, fetch, base);
    } else if (!frames.decoded) {
      if (const auto* whole = fetch.template WholeLengths<O>(segment, base)) {
        for (const auto& [entry, at] : order) {
          lengths[at] = whole[entry];
        }
        return;
      }
    }
  }
  const auto write = [&](idx_t at, uint64_t bytes) IRS_FORCE_INLINE {
    lengths[at] = static_cast<int64_t>(
      O == ColumnOutput::NonZeroLength ? bytes != 0 : bytes);
  };
  if (frames.decoded) {
    ForEachDecoded(*frames.decoded, order,
                   [&](idx_t at, const string_t& value)
                     IRS_FORCE_INLINE { write(at, value.GetSize()); });
    return;
  }
  for (size_t i = 0; i < order.size(); ++i) {
    if (i != 0 && order[i].entry == order[i - 1].entry) {
      lengths[order[i].at] = lengths[order[i - 1].at];
    } else {
      write(order[i].at, frames.ByteLength(segment, base, order[i].entry));
    }
  }
}

template<typename Scan>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t result_offset) {
  SDB_ASSERT(!segment.cache_slot.streams);
  auto* base = state.GetOrInsertHandle(segment).GetDataMutable();
  auto& fetch = OpenFetch<typename Scan::Fetch>(segment, state, base);
  auto& frames = fetch.frames;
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
    DecodeWhenWorth<Scan>(segment, fetch, base);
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
FrameRuns RunsAt(const ColumnSegment&, ColumnScanState& state,
                 duckdb::TableFilterState* filter_state, bool few_rows) {
  return utils::downCast<Scan>(*state.scan_state)
    .RunsAt(state.GetPositionInSegment(), filter_state, few_rows);
}

template<typename Scan>
idx_t FilterRuns(const ColumnSegment&, ColumnScanState& state,
                 const PickedRuns& picked,
                 duckdb::TableFilterState& filter_state,
                 duckdb::SelectionVector& passed) {
  return utils::downCast<Scan>(*state.scan_state)
    .FilterRuns(state, picked, filter_state, passed);
}

template<typename Scan>
void RunValues(const ColumnSegment&, ColumnScanState& state,
               const PickedRuns& picked, duckdb::Vector& result, idx_t at) {
  utils::downCast<Scan>(*state.scan_state).WriteRuns(picked, result, at);
}

template<typename Scan>
BlockEntries Entries(const ColumnSegment&, ColumnScanState& state,
                     duckdb::TableFilterState* filter_state) {
  return utils::downCast<Scan>(*state.scan_state)
    .OpenEntries(state, filter_state);
}

template<typename Scan>
void EntryValues(const ColumnSegment&, ColumnScanState& state, uint32_t first,
                 idx_t count, duckdb::Vector& result) {
  utils::downCast<Scan>(*state.scan_state).WriteEntries(first, count, result);
}

template<typename Scan>
void EntryCodes(const ColumnSegment&, ColumnScanState& state, uint64_t row,
                idx_t count, uint32_t* out) {
  utils::downCast<Scan>(*state.scan_state).ReadCodes(row, count, out);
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
  if constexpr (Scan::kFilters) {
    f.filter = Filter<Scan>;
    f.filters_only_selected = true;
  }
  if constexpr (Scan::kShape == Shape::Dictionary) {
    f.runs = RunsAt<Scan>;
    f.filter_runs = FilterRuns<Scan>;
    f.run_values = RunValues<Scan>;
    f.entries = Entries<Scan>;
    f.entry_values = EntryValues<Scan>;
    f.codes = EntryCodes<Scan>;
    f.codes_range = CodesRange;
  }
  return f;
}();

template<typename Scan, ColumnOutput O>
inline constexpr DecompressionFunction kCommonOutput = [] consteval {
  using Leaf = typename Scan::Leaf;
  auto f = kViaStrings<kStringDecompression<Scan>>;
  if constexpr (!kReadsText<O>) {
    f.fetch_rows = FetchLengths<Scan, O>;
  }
  if constexpr (kFromSizes<Leaf, O>) {
    f.prefix_bytes = PrefixBytes;
  }
  return f;
}();

template<typename Scan>
inline constexpr OutputFunctions kStringOutputs{};

template<typename Scan, typename Compression,
         const CompressionFunction& kFunction = kTextFunction<Compression>>
consteval Codec StringCodec() {
  static_assert(Compression::kCodec == Scan::kCodec);
  static_assert(Compression::kShape == Scan::kShape);
  static_assert(kStringOutputs<Scan>.front());
  return {
    .type = CodecOf(Scan::kShape, Scan::kCodec),
    .compression = {&kFunction, 1},
    .decompression = kStringDecompression<Scan>,
    .outputs = kStringOutputs<Scan>,
  };
}

}  // namespace irs::codecs::text
