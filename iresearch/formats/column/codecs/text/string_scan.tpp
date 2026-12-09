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
#include <duckdb/common/types/selection_vector.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/dictionary_vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/immutable_strings.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <duckdb/common/vector/vector_writer.hpp>
#include <duckdb/planner/table_filter.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/buffer/buffer_handle.hpp>
#include <duckdb/storage/statistics/string_stats.hpp>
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

  EntryFrames(const ColumnSegment& segment, duckdb::BufferHandle handle_p)
    : handle{std::move(handle_p)},
      base{handle.GetDataMutable()},
      header{SegmentHeader(base, segment, S, Leaf::kCodec)},
      type{segment.type},
      length_reader{base + header.off_lengths, header.length_width} {}

  void Open(const ColumnSegment& segment) {
    if (leaf) {
      return;
    }
    LoadFrames();
    leaf.emplace(segment, *this);
  }

  void Allocate() {
    if (values) {
      return;
    }
    if constexpr (kDedup) {
      dictionary = duckdb::DictionaryVector::CreateReusableDictionary(
        type, header.entry_count);
    } else {
      dictionary = duckdb::make_buffer<duckdb::DictionaryEntry>(
        duckdb::Vector{type, header.entry_count});
      duckdb::FlatVector::SetSize(dictionary->data, header.entry_count);
    }
    auto& dict_data = dictionary->data;
    values = duckdb::FlatVector::GetDataMutable<string_t>(dict_data);
    heap = duckdb::char_ptr_cast(
      duckdb::StringVector::GetStringAllocator(dict_data).Allocate(
        header.raw_bytes));
    duckdb::StringVector::AddAuxiliaryData(
      dict_data, duckdb::make_uniq<ImmutablePayloads>());
  }

  template<typename Visit>
  void Empties(uint32_t first, uint32_t end, Visit&& visit) {
    if constexpr (Leaf::kPrefixedEntries) {
      PackedReader prefixes{base + header.off_lcps, header.lcp_width};
      length_reader.ForEach(
        first, end, [&](duckdb::idx_t e, uint32_t len) IRS_FORCE_INLINE {
          visit(static_cast<uint32_t>(e), len == 0 && prefixes.At(e) == 0);
        });
    } else {
      length_reader.ForEach(
        first, end, [&](duckdb::idx_t e, uint32_t len) IRS_FORCE_INLINE {
          visit(static_cast<uint32_t>(e), len == 0);
        });
    }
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
      frame_off[i] = raw;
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

  uint32_t FrameNear(uint32_t entry) noexcept {
    const auto f = near_frame;
    if (f < frames.size() && frames[f].first_entry <= entry) {
      if (entry < FrameEnd(f)) {
        return f;
      }
      if (f + 1 < frames.size() && entry < FrameEnd(f + 1)) {
        return near_frame = f + 1;
      }
    }
    return near_frame = FrameOf(entry);
  }

  template<typename Visit>
  IRS_FORCE_INLINE void ForEachFrame(uint32_t first, uint32_t end,
                                     Visit&& visit) {
    if (first >= end) {
      return;
    }
    for (auto f = FrameNear(first); first < end; ++f) {
      const auto to = std::min(end, FrameEnd(f));
      visit(f, frames[f], first, to);
      first = to;
    }
  }

  template<typename Visit>
  void ValuePrefixes(uint32_t first, uint32_t end, Visit& visit) {
    ForEachFrame(
      first, end,
      [&](uint32_t f, const FrameMeta& m, uint32_t from, uint32_t to) {
        if (decoded[f]) {
          for (auto e = from; e < to; ++e) {
            visit.Value(e, values[e].AsView(), true);
          }
          return;
        }
        leaf->FramePrefixes(*this, f, m, from, to, visit);
      });
  }

  template<ColumnOutput O, typename Visit>
  IRS_FORCE_INLINE void Lengths(uint32_t first, uint32_t end, Visit&& visit) {
    if constexpr (O == ColumnOutput::OctetLength) {
      leaf->ByteLengths(*this, first, end, visit);
    } else {
      leaf->CharLengths(*this, first, end, visit);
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
    leaf->DecodeFrame(*this, f, FrameOut(f));
    decoded[f] = 1;
    ++decoded_count;
  }

  char* FrameOut(uint32_t f) noexcept { return heap + frame_off[f]; }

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

  std::string_view Heap() const noexcept { return {heap, header.raw_bytes}; }

  void ReferenceHeap(duckdb::Vector& result) {
    ReferenceOnce(heap_reference, dictionary->data, result);
  }

  HeapReference heap_reference;
  duckdb::BufferHandle handle;
  data_ptr_t base;
  Header header;
  duckdb::LogicalType type;
  PackedReader length_reader;
  duckdb::buffer_ptr<duckdb::DictionaryEntry> dictionary;
  string_t* values = nullptr;
  char* heap = nullptr;
  std::vector<FrameMeta> frames;
  std::vector<uint64_t> frame_off;
  std::vector<uint8_t> decoded;
  size_t decoded_count = 0;
  uint32_t sparse_frame = kNoFrame;
  uint32_t near_frame = 0;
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

  template<ColumnOutput O>
  uint64_t Length(const ColumnSegment& segment, data_ptr_t base, uint32_t entry,
                  bool batched) {
    Locate(base, entry);
    if constexpr (O == ColumnOutput::OctetLength) {
      return leaf.ByteLength(segment, header, base, lengths, frame_index, frame,
                             entry);
    } else {
      return leaf.CharLength(segment, header, base, lengths, frame_index, frame,
                             entry, batched);
    }
  }

  bool switched = false;
  uint32_t frame_index = 0;
  uint32_t frame_end = 0;
  FrameMeta frame{};
  Header header;
  PackedReader lengths{nullptr, 0};
  ScratchVector<EntryAt> order;
  duckdb::shared_ptr<DecodedDictionary> decoded;
  HeapReference heap_reference;
  typename Leaf::Fetch leaf;
};

template<typename Scan>
std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment,
                                           const OutputSpec& output) {
  return std::make_unique<Scan>(segment, segment.Pin(), output);
}

template<typename Scan>
bool ReadsPrefix(const duckdb::BaseStatistics& stats,
                 ScanReads reads) noexcept {
  return reads == ScanReads::Emptiness ||
         (Scan::kStoredSizes &&
          (reads == ScanReads::OctetLengths ||
           (reads == ScanReads::Utf8Lengths &&
            !duckdb::StringStats::CanContainUnicode(stats))));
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

template<ColumnOutput O>
inline constexpr ColumnOutput kScanned =
  O == ColumnOutput::RowsOnly ? ColumnOutput::Values : O;

template<typename Scan>
void ScanVector(const ColumnSegment&, ColumnScanState& state, idx_t scan_count,
                duckdb::Vector& result, idx_t result_offset,
                duckdb::ScanVectorType scan_type) {
  auto& scan = state.scan_state->Cast<Scan>();
  if constexpr (Scan::kShape == Shape::Plain) {
    if (state.spec.emptiness &&
        state.spec.output == ColumnOutput::OctetLength) {
      scan.ScanEmpties(result,
                       scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR
                         ? 0
                         : result_offset,
                       state.GetPositionInSegment(), scan_count);
      return;
    }
  }
  Resolve(ForSegment(state.spec.output, scan.ascii),
          [&]<ColumnOutput O>() IRS_FORCE_INLINE {
            if (scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR) {
              scan.template ScanVector<kScanned<O>>(
                result, state.GetPositionInSegment(), scan_count);
              return;
            }
            scan.template ScanFlat<kScanned<O>>(
              result, result_offset, state.GetPositionInSegment(), scan_count);
          });
}

template<typename Scan>
void Select(const ColumnSegment&, ColumnScanState& state, idx_t vector_count,
            duckdb::Vector& result, idx_t result_offset,
            const duckdb::SelectionVector& sel, idx_t sel_count,
            duckdb::ScanVectorType scan_type) {
  auto& scan = state.scan_state->Cast<Scan>();
  if constexpr (Scan::kShape == Shape::Plain) {
    if (state.spec.emptiness &&
        state.spec.output == ColumnOutput::OctetLength) {
      scan.SelectEmpties(result, result_offset, state.GetPositionInSegment(),
                         sel, sel_count);
      return;
    }
  }
  Resolve(ForSegment(state.spec.output, scan.ascii),
          [&]<ColumnOutput O>() IRS_FORCE_INLINE {
            scan.template Select<kScanned<O>>(
              result, result_offset, state.GetPositionInSegment(), vector_count,
              sel, sel_count, scan_type);
          });
}

template<typename Scan>
void Filter(const ColumnSegment&, ColumnScanState& state, idx_t vector_count,
            duckdb::Vector& result, duckdb::SelectionVector& sel,
            idx_t& sel_count, const duckdb::TableFilter& filter,
            duckdb::TableFilterState& filter_state) {
  auto& scan = state.scan_state->Cast<Scan>();
  Resolve(ForSegment(state.spec.output, scan.ascii),
          [&]<ColumnOutput O>() IRS_FORCE_INLINE {
            scan.template Filter<O>(result, state.GetPositionInSegment(),
                                    vector_count, sel, sel_count, filter,
                                    filter_state);
          });
}

template<typename Scan>
duckdb::shared_ptr<DecodedDictionary> DecodeWhole(
  const ColumnSegment& segment) {
  Scan scan{segment, segment.Pin(), kValuesOutput};
  scan.EnsureDictionary();
  const auto bytes = scan.entries.CacheBytes();
  return duckdb::make_shared_ptr<DecodedDictionary>(
    std::move(scan.entries.dictionary), bytes, scan.Heap());
}

template<typename Scan>
auto& FetchState(const ColumnSegment& segment, ColumnFetchState& state,
                 data_ptr_t base) {
  using Fetch = typename Scan::Fetch;
  auto& fetch = state.GetOrCreateSegmentState<Fetch>(
    [] { return std::make_unique<Fetch>(); });
  if (fetch.frames.Switch(segment, base, Scan::kShape)) {
    fetch.Reset(segment);
  }
  return fetch;
}

template<typename Scan, ColumnOutput O>
void FetchEntries(const ColumnSegment& segment, ColumnFetchState& state,
                  const idx_t* rows, idx_t count, duckdb::Vector& result,
                  const duckdb::SelectionVector& result_sel,
                  idx_t result_offset) {
  using Out = std::conditional_t<O == ColumnOutput::Values, string_t, int64_t>;
  constexpr bool kSizesEntries =
    Scan::kShape == Shape::Dictionary && IsLength(O);
  constexpr bool kWhole = Scan::kDecodesWhole && !kSizesEntries;
  auto* base = state.GetOrInsertHandle(segment).GetDataMutable();
  auto& fetch = FetchState<Scan>(segment, state, base);
  auto& frames = fetch.frames;
  auto* out = duckdb::FlatVector::GetDataMutable<Out>(result);
  const auto decoded = [&](std::span<const EntryAt> order) {
    if constexpr (O == ColumnOutput::Values) {
      EmitDecoded(*frames.decoded, order, result, frames.heap_reference);
    } else {
      const auto* values = duckdb::FlatVector::GetData<string_t>(
        frames.decoded->Dictionary()->data);
      for (const auto& one : order) {
        out[one.at] = Output<O>::Of(values[one.entry]);
      }
    }
  };
  const auto emit = [&](uint32_t entry, idx_t at, bool batched) {
    if constexpr (O == ColumnOutput::Values) {
      frames.Emit(segment, base, entry, result, at, batched);
    } else {
      out[at] = static_cast<int64_t>(
        frames.template Length<O>(segment, base, entry, batched));
    }
  };
  const auto whole = [&] {
    if constexpr (kWhole) {
      if (fetch.Whole()) {
        frames.decoded = DecodeWhole<Scan>(segment);
        return true;
      }
    }
    return false;
  };
  const auto sized = [&](std::span<EntryAt> order) -> const int64_t* {
    if constexpr (kSizesEntries) {
      if (const auto* lengths = fetch.template CachedLengths<O>(segment)) {
        return lengths;
      }
      if (!frames.decoded) {
        absl::c_sort(order, [](const EntryAt& l, const EntryAt& r) {
          return l.entry > r.entry;
        });
        return fetch.template SizedLengths<Scan, O>(segment,
                                                    DistinctEntries(order));
      }
    }
    return nullptr;
  };
  if (count == 1) {
    EntryAt one{.entry = fetch.ReadOne(base, rows[0]),
                .at = result_offset + result_sel.get_index(0)};
    if constexpr (Scan::kShape == Shape::Dictionary) {
      if (one.entry == 0) {
        duckdb::FlatVector::ValidityMutable(result).SetInvalid(one.at);
        return;
      }
    }
    if constexpr (kSizesEntries) {
      if (const auto* lengths = sized({&one, 1})) {
        out[one.at] = lengths[one.entry];
        return;
      }
    }
    if (frames.decoded || whole()) {
      decoded({&one, 1});
    } else {
      emit(one.entry, one.at, false);
      whole();
    }
    return;
  }
  fetch.Read(base, rows, count, result, result_sel, result_offset);
  auto& order = frames.order;
  if constexpr (kSizesEntries) {
    if (const auto* lengths = sized(order)) {
      for (const auto& one : order) {
        out[one.at] = lengths[one.entry];
      }
      return;
    }
  }
  const bool batched = order.size() > 1;
  if constexpr (kWhole) {
    if (!frames.decoded && !whole() && batched && fetch.PlanBatch(base)) {
      frames.decoded = DecodeWhole<Scan>(segment);
    }
  } else if constexpr (!Scan::kDecodesWhole) {
    [[maybe_unused]] const bool planned = fetch.PlanBatch(base);
    SDB_ASSERT(!planned);
  }
  if (frames.decoded) {
    decoded(order);
    return;
  }
  for (size_t i = 0; i < order.size(); ++i) {
    if (i != 0 && order[i].entry == order[i - 1].entry) {
      out[order[i].at] = out[order[i - 1].at];
      continue;
    }
    emit(order[i].entry, order[i].at, batched);
    if (whole()) {
      decoded(std::span<const EntryAt>{order}.subspan(i + 1));
      return;
    }
  }
}

template<typename Scan>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t result_offset) {
  const bool ascii = !duckdb::StringStats::CanContainUnicode(segment.stats);
  Resolve(ForSegment(state.spec.output, ascii),
          [&]<ColumnOutput O>() IRS_FORCE_INLINE {
            if constexpr (O == ColumnOutput::Substring) {
              auto& values = Scratch(state.values, segment.type);
              FetchEntries<Scan, ColumnOutput::Values>(
                segment, state, rows, count, values, result_sel, result_offset);
              const auto at = [&](idx_t i) {
                return result_offset + result_sel.get_index(i);
              };
              WriteSlices(values, count, at, at, result, state.spec.args,
                          ascii);
            } else {
              FetchEntries<Scan, kScanned<O>>(
                segment, state, rows, count, result, result_sel, result_offset);
            }
          });
}

template<typename Scan>
inline constexpr DecompressionFunction kStringDecompression = [] consteval {
  DecompressionFunction f{
    .init_scan = InitScan<Scan>,
    .scan = ScanVector<Scan>,
    .select = Select<Scan>,
    .fetch_rows = FetchRows<Scan>,
    .get_segment_info = SegmentInfo,
    .reads_prefix = ReadsPrefix<Scan>,
    .prefix_bytes = PrefixBytes,
    .validity = Scan::kValidity,
  };
  if constexpr (Scan::kShape == Shape::Dictionary) {
    f.filter = Filter<Scan>;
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
