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
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstring>
#include <iresearch/common/bit_utils.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/vector/dictionary_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/formats/raw_predicates.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/storage/statistics/string_stats.hpp>
#include <limits>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/dictionary_cache.hpp"
#include "iresearch/formats/column/codecs/numeric/plain.hpp"
#include "iresearch/formats/column/codecs/numeric/runs.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.tpp"
#include "iresearch/formats/column/filter_selection.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace irs::codecs::text {

inline constexpr uint64_t kInListProbeCost = 8;
inline constexpr uint32_t kSizeSlots = 1024;
inline constexpr uint32_t kEmptyProbe = 1024;

class RowCodes {
 public:
  RowCodes(const_data_ptr_t base, const Header& h) {
    const auto* codes = base + h.off_codes;
    const auto frames =
      ParseFrames(codes, h.off_symtab - h.off_codes, h.row_count, h.codes);
    _shape = ShapeOf(h.codes);
    Resolve<CodesAxis>(_shape, [&]<Shape S>() {
      if constexpr (S == Shape::Plain) {
        _plain.emplace(codes, frames, h.codes);
      } else {
        _runs.emplace(codes, frames, h.codes);
      }
    });
  }

  template<typename F>
  IRS_FORCE_INLINE decltype(auto) Visit(F&& f) {
    return Resolve<CodesAxis>(
      _shape, [&]<Shape S>() IRS_FORCE_INLINE -> decltype(auto) {
        if constexpr (S == Shape::Plain) {
          return f(*_plain);
        } else {
          return f(*_runs);
        }
      });
  }

 private:
  struct CodesAxis : Axis<Shape::Plain, Shape::Runs> {
    static constexpr Shape Of(Shape shape) noexcept { return shape; }
  };

  Shape _shape = Shape::Plain;
  std::optional<numeric::PlainReader<uint32_t>> _plain;
  std::optional<numeric::RunsReader<uint32_t>> _runs;
};

template<typename Leaf>
struct DictionaryFetch final : SegmentScanState {
  void Reset(const ColumnSegment& segment) {
    code_frames.reset();
    frames.decoded = CachedDictionary(segment.cache_slot);
    room = HasRoom(segment.cache_slot, DictionaryBytes(frames.header));
  }

  void Read(data_ptr_t base, const idx_t* rows, idx_t count,
            duckdb::Vector& result, const duckdb::SelectionVector& sel,
            idx_t offset) {
    const auto& h = frames.header;
    auto& order = frames.order;
    order.resize(count);
    auto& validity = duckdb::FlatVector::ValidityMutable(result);
    order.resize(Numeric(base).Visit([&](auto& codes) IRS_FORCE_INLINE {
      auto* out = order.data();
      const uint64_t row_count = h.row_count;
      const uint32_t entries = h.entry_count;
      idx_t kept = 0;
      for (idx_t i = 0; i < count; ++i) {
        SDB_ENSURE(rows[i] < row_count, "col codec: row out of range");
        const uint32_t code =
          codes.Fetch(rows[i], i + 1 == count ? kNoRow : rows[i + 1]);
        const auto at = offset + sel.get_index(i);
        if (code == 0) {
          validity.SetInvalid(at);
          continue;
        }
        if (code >= entries) [[unlikely]] {
          ThrowCorrupted("text", "dictionary code is out of range");
        }
        out[kept++] = {.entry = code, .at = at};
      }
      return kept;
    }));
  }

  IRS_FORCE_INLINE uint32_t ReadOne(data_ptr_t base, idx_t row) {
    const auto& h = frames.header;
    SDB_ENSURE(row < h.row_count, "col codec: row out of range");
    const auto code = Numeric(base).Visit(
      [&](auto& codes) IRS_FORCE_INLINE { return codes.Fetch(row, kNoRow); });
    if (code != 0 && code >= h.entry_count) [[unlikely]] {
      ThrowCorrupted("text", "dictionary code is out of range");
    }
    return code;
  }

  RowCodes& Numeric(data_ptr_t base) {
    if (!code_frames) {
      code_frames.emplace(base, frames.header);
    }
    return *code_frames;
  }

  bool PlanBatch(const_data_ptr_t base) {
    auto& order = frames.order;
    absl::c_sort(order, [](const EntryAt& l, const EntryAt& r) {
      return l.entry > r.entry;
    });
    const auto& h = frames.header;
    if (!room) {
      if constexpr (Sorted(Leaf::kCodec)) {
        return 2 * (frames.leaf.Walked() +
                    DistinctEntries(order) * kMeanChainWalk) >=
               h.entry_count;
      } else if (Distinct()) {
        return false;
      }
    }
    return 2 * (frames.leaf.DecodedBytes() + TouchedBytes(h, base, order)) >=
           h.raw_bytes;
  }

  bool Whole() const noexcept {
    if constexpr (!Sorted(Leaf::kCodec)) {
      if (!room && Distinct()) {
        return false;
      }
    }
    return frames.leaf.Walked() >= frames.header.entry_count ||
           frames.leaf.DecodedBytes() >= frames.header.raw_bytes;
  }

  bool Distinct() const noexcept {
    return 2 * uint64_t{frames.header.entry_count} > frames.header.row_count;
  }

  FetchFrames<Leaf> frames;
  bool room = false;
  std::optional<RowCodes> code_frames;
};

class FilterVerdicts {
 public:
  bool Empty() const noexcept { return _verdicts.empty() && !_ranged; }
  bool Lazy() const noexcept { return _lazy; }
  idx_t Matches() const noexcept { return _matches; }

  uint64_t* Mask(uint32_t entries) {
    _mask.assign((uint64_t{entries} + 63) / 64, ~uint64_t{0});
    return _mask.data();
  }

  void AcceptMask(uint32_t entries) {
    _ranged = false;
    _lazy = false;
    idx_t matches = 0;
    for (const auto word : _mask) {
      matches += std::popcount(word);
    }
    _matches = matches;
    _verdicts.resize(entries);
    const auto* bits = reinterpret_cast<const uint8_t*>(_mask.data());
    uint32_t e = 0;
    for (; e + 8 <= entries; e += 8) {
      std::memcpy(_verdicts.data() + e, &kVerdictBytes[bits[e / 8]],
                  sizeof(uint64_t));
    }
    for (; e < entries; ++e) {
      _verdicts[e] =
        static_cast<uint8_t>(kRejected + ((bits[e / 8] >> (e % 8)) & 1));
    }
    _accepted_bits = entries <= kBitEntries ? _mask[0] : 0;
  }

  void Accept(const EntryRanges& ranges, uint32_t entries) {
    _lazy = false;
    _hole = kNoHole;
    _ranged = ranges.size() <= 1 ||
              (ranges.size() == 2 && ranges[1].lo == ranges[0].hi + 1);
    if (_ranged) {
      _range = ranges.empty() ? EntryRange{}
                              : EntryRange{ranges.front().lo, ranges.back().hi};
      _matches = _range.hi - _range.lo;
      if (ranges.size() == 2) {
        _hole = ranges[0].hi;
        --_matches;
      }
      _verdicts.clear();
      return;
    }
    _verdicts.assign(entries, kRejected);
    _matches = 0;
    for (const auto& [lo, hi] : ranges) {
      std::memset(_verdicts.data() + lo, kAccepted, hi - lo);
      _matches += hi - lo;
    }
    _accepted_bits = AcceptedBits();
  }

  void Accept(const duckdb::SelectionVector& accepted, idx_t count,
              uint32_t entries) {
    _ranged = false;
    _verdicts.assign(entries, kRejected);
    for (idx_t i = 0; i < count; ++i) {
      _verdicts[accepted.get_index(i)] = kAccepted;
    }
    _matches = count;
    _lazy = false;
    _accepted_bits = AcceptedBits();
  }

  template<typename Pass>
  void AcceptWhere(uint32_t entries, uint32_t first, Pass pass) {
    _ranged = false;
    _lazy = false;
    _verdicts.resize(entries);
    std::fill_n(_verdicts.data(), first, kRejected);
    idx_t matches = 0;
    for (uint32_t e = first; e < entries; ++e) {
      const bool accepted = pass(e);
      _verdicts[e] = static_cast<uint8_t>(kRejected + accepted);
      matches += accepted;
    }
    _matches = matches;
    _accepted_bits = AcceptedBits();
  }

  void Defer(uint32_t entries) {
    _ranged = false;
    _verdicts.assign(entries, kUnfiltered);
    _lazy = true;
  }

  std::span<const uint32_t> Unfiltered(const duckdb::SelectionVector& codes,
                                       const duckdb::SelectionVector& rows,
                                       idx_t count) {
    _pending.clear();
    for (idx_t i = 0; i < count; ++i) {
      const auto code = codes.get_index(rows.get_index(i));
      if (_verdicts[code] == kUnfiltered) {
        _verdicts[code] = kPending;
        _pending.emplace_back(static_cast<uint32_t>(code));
      }
    }
    return _pending;
  }

  void AcceptPending(const duckdb::SelectionVector& kept, idx_t kept_count) {
    for (const auto code : _pending) {
      _verdicts[code] = kRejected;
    }
    for (idx_t i = 0; i < kept_count; ++i) {
      _verdicts[_pending[kept.get_index(i)]] = kAccepted;
    }
    _filtered += _pending.size();
  }

  bool MostlyFiltered(uint32_t entries) const noexcept {
    return _filtered * 2 >= entries;
  }

  idx_t KeepAccepted(const duckdb::SelectionVector& codes,
                     duckdb::SelectionVector& rows, idx_t count,
                     idx_t span) const {
    if (_ranged) {
      SDB_ASSERT(_matches != 0);
      const InRange range{.lo = _range.lo, .span = _range.hi - _range.lo - 1};
      if (_hole == kNoHole) {
        return KeepIf(codes, rows, count, span, range);
      }
      return KeepIf(codes, rows, count, span,
                    InRangeBut{.range = range, .hole = _hole});
    }
    if (!_lazy && _verdicts.size() <= kBitEntries) {
      return Resolve(
        _verdicts.size() <= 8 * sizeof(uint32_t),
        [&]<bool kNarrow>() IRS_FORCE_INLINE {
          using Word = std::conditional_t<kNarrow, uint32_t, uint64_t>;
          return KeepIf(
            codes, rows, count, span,
            InBits<Word>{.bits = static_cast<Word>(_accepted_bits)});
        });
    }
    return KeepIf(codes, rows, count, span,
                  InVerdicts{.verdicts = _verdicts.data()});
  }

 private:
  static constexpr size_t kBitEntries = 64;

  using U32x8 = simd::U32x8;
  using I32x8 = simd::I32x8;
  using U8x8 = simd::U8x8;
  using Bools8 = simd::Bools<8>;

  struct InRange {
    uint32_t lo;
    uint32_t span;

    IRS_FORCE_INLINE bool operator()(uint32_t code) const noexcept {
      return code - lo <= span;
    }

    IRS_FORCE_INLINE I32x8 operator()(U32x8 codes) const noexcept {
      return codes - lo <= span;
    }
  };

  struct InRangeBut {
    InRange range;
    uint32_t hole;

    IRS_FORCE_INLINE bool operator()(uint32_t code) const noexcept {
      return range(code) && code != hole;
    }

    IRS_FORCE_INLINE I32x8 operator()(U32x8 codes) const noexcept {
      return range(codes) & (codes != hole);
    }
  };

  template<typename Word>
  struct InBits {
    Word bits;

    IRS_FORCE_INLINE bool operator()(uint32_t code) const noexcept {
      return (bits >> code) & 1;
    }

    IRS_FORCE_INLINE I32x8 operator()(U32x8 codes) const noexcept {
      if constexpr (sizeof(Word) == sizeof(uint32_t)) {
        return ((bits >> codes) & 1) != 0;
      } else {
        const U32x8 words = codes < 32
                              ? U32x8{} + static_cast<uint32_t>(bits)
                              : U32x8{} + static_cast<uint32_t>(bits >> 32);
        return ((words >> (codes & 31)) & 1) != 0;
      }
    }
  };

  struct InVerdicts {
    const uint8_t* verdicts;

    IRS_FORCE_INLINE bool operator()(uint32_t code) const noexcept {
      return verdicts[code] == kAccepted;
    }
  };

  template<typename Accepted>
  IRS_FORCE_INLINE static idx_t KeepIf(const duckdb::SelectionVector& codes,
                                       duckdb::SelectionVector& rows,
                                       idx_t count, idx_t span,
                                       Accepted accepted) {
    const bool every_row = count == span;
    SDB_ASSERT(every_row || ListsWindowRows(rows, count, span));
    const auto* code_of = codes.data();
    auto* kept_rows = rows.data();
    idx_t kept = 0;
    if (!every_row && (count == 0 || kept_rows[count - 1] != count - 1)) {
      for (idx_t i = 0; i < count; ++i) {
        const auto row = kept_rows[i];
        kept_rows[kept] = row;
        kept += accepted(code_of[row]);
      }
      return kept;
    }
    idx_t i = 0;
    U32x8 first{};
    for (; i + 8 <= count; i += 8, first += 8) {
      uint8_t accepts = 0;
      if constexpr (std::is_invocable_v<Accepted, U32x8>) {
        U32x8 eight;
        std::memcpy(&eight, code_of + i, sizeof(eight));
        accepts = std::bit_cast<uint8_t>(
          __builtin_convertvector(accepted(eight), Bools8));
      } else {
        for (uint32_t lane = 0; lane < 8; ++lane) {
          accepts |= static_cast<uint8_t>(accepted(code_of[i + lane]) << lane);
        }
      }
      U8x8 lanes;
      std::memcpy(&lanes, duckdb::SET_BIT_POSITIONS[accepts].data(),
                  sizeof(lanes));
      const U32x8 kept_eight = first + __builtin_convertvector(lanes, U32x8);
      std::memcpy(kept_rows + kept, &kept_eight, sizeof(kept_eight));
      kept += std::popcount(accepts);
    }
    for (; i < count; ++i) {
      kept_rows[kept] = static_cast<duckdb::sel_t>(i);
      kept += accepted(code_of[i]);
    }
    return kept;
  }

  uint64_t AcceptedBits() const noexcept {
    uint64_t bits = 0;
    if (_verdicts.size() <= kBitEntries) {
      for (size_t entry = 0; entry < _verdicts.size(); ++entry) {
        bits |= uint64_t{_verdicts[entry] == kAccepted} << entry;
      }
    }
    return bits;
  }

  static constexpr uint8_t kUnfiltered = 0;
  static constexpr uint8_t kRejected = 1;
  static constexpr uint8_t kAccepted = 2;
  static_assert(kAccepted == kRejected + 1);
  static constexpr uint8_t kPending = 3;
  static constexpr uint32_t kNoHole = std::numeric_limits<uint32_t>::max();
  static constexpr auto kVerdictBytes = [] {
    std::array<uint64_t, 256> bytes{};
    for (uint32_t bits = 0; bits < bytes.size(); ++bits) {
      for (uint32_t j = 0; j < 8; ++j) {
        bytes[bits] |= uint64_t{kRejected + ((bits >> j) & 1)} << (8 * j);
      }
    }
    return bytes;
  }();

  ScratchVector<uint8_t> _verdicts;
  ScratchVector<uint64_t> _mask;
  std::vector<uint32_t> _pending;
  EntryRange _range{};
  uint32_t _hole = kNoHole;
  idx_t _matches = 0;
  uint64_t _filtered = 0;
  uint64_t _accepted_bits = 0;
  bool _lazy = false;
  bool _ranged = false;
};

template<typename Leaf>
struct DictionaryScan final : SegmentScanState {
  using Fetch = DictionaryFetch<Leaf>;
  static constexpr Shape kShape = Shape::Dictionary;
  static constexpr ByteCodec kCodec = Leaf::kCodec;
  static constexpr bool kDecodesWhole = true;
  static constexpr bool kStoredSizes = Leaf::kStoredSizes;
  static constexpr auto kValidity = CompressionValidity::NoValidityRequired;
  static constexpr uint32_t kNullEntry = 0;
  static constexpr uint32_t kFirstEntry =
    EntryFrames<Shape::Dictionary, Leaf>::kFirstEntry;

  DictionaryScan(const ColumnSegment& segment, duckdb::BufferHandle handle,
                 const ColumnScanState& state)
    : entries{segment, std::move(handle)},
      nullable{segment.stats.CanHaveNull()},
      ascii{!duckdb::StringStats::CanContainUnicode(segment.stats)},
      args{state.output.Args()},
      cache_slot{segment.cache_slot},
      room{HasRoom(segment.cache_slot, DictionaryBytes(entries.header))},
      code_frames{entries.base, entries.header} {
    if (state.output.Output() == ColumnOutput::Values) {
      EnsureValues();
    } else if (state.output.Output() == ColumnOutput::Substring) {
      AdoptCached();
    }
  }

  bool AdoptCached() {
    const auto cached = CachedDictionary(cache_slot);
    if (!cached) {
      return false;
    }
    AdoptDictionary(*cached);
    return true;
  }

  void Allocate() {
    if (entries.values) {
      return;
    }
    entries.Open();
    entries.Allocate();
    decoded_heap = entries.Heap();
    entries.values[kNullEntry] = string_t{};
    if (nullable) {
      duckdb::FlatVector::ValidityMutable(entries.dictionary->data)
        .SetInvalid(kNullEntry);
    }
    full = entries.frames.empty();
  }

  void EnsureValues() {
    if (!entries.values && !AdoptCached()) {
      Allocate();
    }
  }

  void AdoptDictionary(const DecodedDictionary& cached) {
    const auto& owner = cached.Dictionary();
    const auto count = entries.header.entry_count;
    duckdb::Vector view{entries.type,
                        duckdb::FlatVector::GetDataMutable(owner->data), count};
    if (nullable) {
      auto& validity = duckdb::FlatVector::ValidityMutable(view);
      validity.Initialize(count);
      validity.SetInvalid(kNullEntry);
    }
    duckdb::StringVector::AddAuxiliaryData(
      view,
      std::make_unique<duckdb::VectorBufferHolder>(owner->data.GetBufferRef()));
    duckdb::StringVector::AddAuxiliaryData(
      view, std::make_unique<ImmutablePayloads>());
    entries.dictionary =
      duckdb::make_buffer<duckdb::DictionaryEntry>(std::move(view));
    entries.dictionary->id = owner->id;
    entries.values =
      duckdb::FlatVector::GetDataMutable<string_t>(entries.dictionary->data);
    decoded_heap = cached.Heap();
    full = true;
  }

  std::string_view Heap() const noexcept { return decoded_heap; }

  void EnsureDictionary() {
    if (full || AdoptCached()) {
      return;
    }
    Allocate();
    if (full) {
      return;
    }
    entries.DecodeAll();
    Admit();
  }

  void Admit() {
    full = true;
    if (!nullable) {
      entries.values[kNullEntry] = entries.values[kFirstEntry];
    }
    if (!SecondTouch(cache_slot)) {
      return;
    }
    const auto bytes = entries.CacheBytes();
    if (HasRoom(cache_slot, bytes)) {
      cache_slot.cache->Put(
        SegmentCacheKey<DecodedDictionary>(cache_slot.cache_id,
                                           cache_slot.file_offset),
        std::make_shared<DecodedDictionary>(entries.dictionary, bytes,
                                            decoded_heap));
    }
  }

  template<ColumnOutput O>
  const duckdb::buffer_ptr<duckdb::DictionaryEntry>& EntryLengths(bool walk) {
    auto& lengths = DerivedOf<O>().entries;
    if (lengths) {
      return lengths;
    }
    const uint32_t n = entries.header.entry_count;
    lengths = duckdb::DictionaryVector::CreateReusableDictionary(
      duckdb::LogicalType::BIGINT, n);
    auto& data = lengths->data;
    FillLengths<O>({duckdb::FlatVector::GetDataMutable<int64_t>(data), n},
                   walk);
    if (nullable) {
      duckdb::FlatVector::ValidityMutable(data).SetInvalid(kNullEntry);
    }
    return lengths;
  }

  const duckdb::buffer_ptr<duckdb::DictionaryEntry>& Slices() {
    auto& slices = DerivedOf<ColumnOutput::Substring>().entries;
    if (slices) {
      return slices;
    }
    if constexpr (!Leaf::kDecodesPrefixes) {
      EnsureDictionary();
    }
    slices = duckdb::DictionaryVector::CreateReusableDictionary(
      entries.type, entries.header.entry_count);
    FillSlices(slices->data);
    return slices;
  }

  void FillSlices(duckdb::Vector& data) {
    const uint32_t n = entries.header.entry_count;
    auto* out = duckdb::FlatVector::GetDataMutable<string_t>(data);
    auto& heap = duckdb::StringVector::GetStringHeap(data);
    out[kNullEntry] = string_t{};
    const auto keep = [&](uint32_t e, std::string_view slice,
                          bool same) IRS_FORCE_INLINE {
      if (same || (e > kFirstEntry && slice == out[e - 1].AsView())) {
        out[e] = out[e - 1];
        return;
      }
      out[e] = heap.AddBlob(slice.data(), slice.size());
    };
    if (n > kFirstEntry) {
      if (full) {
        for (uint32_t e = kFirstEntry; e < n; ++e) {
          keep(e, irs::Slices::Of(entries.values[e].AsView(), args, ascii),
               false);
        }
      } else if constexpr (Leaf::kDecodesPrefixes) {
        entries.Open();
        PrefixSlices visitor{args, ascii, 0, keep};
        entries.ValuePrefixes(kFirstEntry, n, visitor);
      }
    }
    if (nullable) {
      duckdb::FlatVector::ValidityMutable(data).SetInvalid(kNullEntry);
    } else if (n > kFirstEntry) {
      out[kNullEntry] = out[kFirstEntry];
    }
  }

  template<ColumnOutput O>
  bool LengthsHeld() noexcept {
    return DerivedOf<O>().entries || (O == ColumnOutput::OctetLength && full);
  }

  template<ColumnOutput O>
  bool LengthsReady() noexcept {
    return LengthsHeld<O>() ||
           (O == ColumnOutput::OctetLength && Leaf::kStoredSizes);
  }

  bool SlicesReady() noexcept {
    return static_cast<bool>(DerivedOf<ColumnOutput::Substring>().entries);
  }

  const uint32_t* EntryOffsets() {
    if (!entry_offsets.empty()) {
      return entry_offsets.data();
    }
    const uint32_t count = entries.header.entry_count - kFirstEntry;
    entry_offsets.resize(uint64_t{count} + 1);
    uint32_t end = 0;
    for (uint32_t i = 0; i < count; ++i) {
      entry_offsets[i] = end;
      end += entries.values[kFirstEntry + i].GetSize();
    }
    entry_offsets[count] = end;
    SDB_ASSERT(end == decoded_heap.size());
    return entry_offsets.data();
  }

  template<ColumnOutput O>
  void WalkLengths(std::span<int64_t> out) {
    entries.Open();
    const auto keep = [&](uint32_t e, uint64_t n)
                        IRS_FORCE_INLINE { out[e] = static_cast<int64_t>(n); };
    for (uint32_t f = 0; f < entries.frames.size(); ++f) {
      const auto first = entries.frames[f].first_entry;
      const auto end = entries.FrameEnd(f);
      if (entries.decoded[f]) {
        for (auto e = first; e < end; ++e) {
          out[e] = Output<O>::Of(entries.values[e]);
        }
      } else {
        entries.template Lengths<O>(first, end, keep);
      }
    }
  }

  template<ColumnOutput O>
  void FillLengths(std::span<int64_t> out, bool walk) {
    const auto n = static_cast<uint32_t>(out.size());
    out[kNullEntry] = 0;
    constexpr bool kStored =
      Leaf::kStoredSizes && O == ColumnOutput::OctetLength;
    if (!kStored && !full && !entries.leaf) {
      AdoptCached();
    }
    const bool decode = full || !(kStored || walk) ||
                        (!kStored && room && SecondTouch(cache_slot));
    if (decode) {
      EnsureDictionary();
      const auto* values = entries.values;
      for (uint32_t e = kFirstEntry; e < n; ++e) {
        out[e] = Output<O>::Of(values[e]);
      }
    } else {
      WalkLengths<O>(out);
    }
    if (!nullable && n > kFirstEntry) {
      out[kNullEntry] = out[kFirstEntry];
    }
  }

  template<typename F>
  IRS_FORCE_INLINE decltype(auto) ResolveInput(const ScanColumn& input,
                                               F&& f) {
    return irs::Resolve(
      ScanColumn::ForSegment(input.Output(), ascii),
      [&]<ColumnOutput O>() IRS_FORCE_INLINE -> decltype(auto) {
        if constexpr (O == ColumnOutput::Emptiness ||
                      ScanColumn::IsLength(O)) {
          return f.template operator()<O>();
        } else {
          SDB_UNREACHABLE();
          return f.template operator()<ColumnOutput::Emptiness>();
        }
      });
  }

  bool InputReady(const ScanColumn& input) {
    return ResolveInput(input, [&]<ColumnOutput O>() IRS_FORCE_INLINE {
      if constexpr (O == ColumnOutput::Emptiness) {
        return true;
      } else {
        return LengthsReady<O>();
      }
    });
  }

  uint32_t EmptyEntry() {
    const uint32_t n = entries.header.entry_count;
    if (entries.header.sorted != 0) {
      return EmptyEnd() != kFirstEntry ? kFirstEntry : n;
    }
    uint32_t found = n;
    for (uint32_t first = kFirstEntry; first < n && found == n;) {
      const uint32_t end = first + std::min(n - first, kEmptyProbe);
      entries.Empties(first, end,
                      [&](uint32_t e, bool entry_empty)
                        IRS_FORCE_INLINE { found = entry_empty ? e : found; });
      first = end;
    }
    return found;
  }

  void FilterEmptiness(duckdb::TableFilterState& filter_state) {
    duckdb::Vector sides{duckdb::LogicalType::BIGINT, 2};
    auto* side = duckdb::FlatVector::GetDataMutable<int64_t>(sides);
    side[0] = 0;
    side[1] = 1;
    duckdb::FlatVector::SetSize(sides, 2);
    duckdb::SelectionVector passed;
    idx_t count = 2;
    FilterSelection(passed, sides, filter_state, 2, count);
    bool empty = false;
    bool filled = false;
    for (idx_t i = 0; i < count; ++i) {
      (passed.get_index(i) == 0 ? empty : filled) = true;
    }
    const uint32_t n = entries.header.entry_count;
    const auto found = empty == filled ? n : EmptyEntry();
    if (empty && filled) {
      AcceptRanges({{kFirstEntry, n}});
    } else if (empty) {
      AcceptRanges({{found, std::min(found + 1, n)}});
    } else if (filled) {
      AcceptRanges({{kFirstEntry, found}, {std::min(found + 1, n), n}});
    } else {
      AcceptRanges({});
    }
  }

  void AcceptEntries(duckdb::Vector& values,
                     duckdb::TableFilterState& filter_state) {
    const uint32_t n = entries.header.entry_count;
    const auto& executor =
      filter_state.Cast<duckdb::ExpressionFilterState>().fast_executor;
    if (executor && executor->FiltersMasks() &&
        values.GetVectorType() == duckdb::VectorType::FLAT_VECTOR) {
      executor->FilterMask(values, n, verdicts.Mask(n));
      verdicts.AcceptMask(n);
      return;
    }
    duckdb::SelectionVector accepted;
    idx_t count = n;
    FilterSelection(accepted, values, filter_state, n, count);
    verdicts.Accept(accepted, count, n);
  }

  void AcceptRanges(EntryRanges ranges) {
    ranges = Normalize(std::move(ranges));
    if (!nullable && !ranges.empty() && ranges.front().lo == kFirstEntry) {
      ranges.front().lo = kNullEntry;
    }
    verdicts.Accept(ranges, entries.header.entry_count);
  }

  template<typename Entry>
  void EnsureEntries(idx_t count, idx_t span, Entry entry_at) {
    if (full) {
      return;
    }
    EnsureValues();
    if (full) {
      return;
    }
    if constexpr (requires(Leaf& leaf) {
                    leaf.EnsureRow(entries, uint32_t{}, uint32_t{});
                  }) {
      const auto& h = entries.header;
      if (!room && uint64_t{count} * h.row_count * kMeanChainWalk <=
                     uint64_t{span} * h.entry_count) {
        entries.EnsureRows(count, entry_at);
        return;
      }
    }
    entries.EnsureEach(count, entry_at);
    if (entries.Complete()) {
      Admit();
    }
  }

  void OpenOrAdopt() {
    if (!full && !entries.leaf && !AdoptCached()) {
      entries.Open();
    }
  }

  template<typename Before>
  uint32_t Bound(Before before) {
    if constexpr (requires { entries.leaf->Bound(entries, before); }) {
      OpenOrAdopt();
      if (!full) {
        return entries.leaf->Bound(entries, before);
      }
    } else {
      EnsureDictionary();
    }
    return static_cast<uint32_t>(PartitionIndex(
      1, entries.header.entry_count,
      [&](size_t e) { return before(entries.values[e].AsView()); }));
  }

  uint32_t EmptyEnd() {
    if (entries.header.entry_count == kFirstEntry) {
      return kFirstEntry;
    }
    if (full) {
      return kFirstEntry + entries.values[kFirstEntry].Empty();
    }
    bool empty = false;
    entries.Empties(kFirstEntry, kFirstEntry + 1,
                    [&](uint32_t, bool first_empty)
                      IRS_FORCE_INLINE { empty = first_empty; });
    return kFirstEntry + empty;
  }

  uint32_t Lower(std::string_view key) {
    if (key.empty()) {
      return kFirstEntry;
    }
    return Bound([&](std::string_view v) { return v < key; });
  }

  uint32_t Upper(std::string_view key) {
    if (key.empty()) {
      return EmptyEnd();
    }
    return Bound([&](std::string_view v) { return v <= key; });
  }

  EntryRange EqualRange(std::string_view key) {
    return {Lower(key), Upper(key)};
  }

  bool Resolve(const duckdb::Expression& expr, EntryRanges& out) {
    const uint32_t n = entries.header.entry_count;
    switch (expr.GetExpressionClass()) {
      case duckdb::ExpressionClass::BOUND_OPERATOR: {
        const auto& op = expr.Cast<duckdb::BoundOperatorExpression>();
        const auto type = op.GetExpressionType();
        if (type == duckdb::ExpressionType::COMPARE_IN) {
          return entries.header.sorted != 0 && ResolveIn(op.GetChildren(), out);
        }
        if ((type != duckdb::ExpressionType::OPERATOR_IS_NULL &&
             type != duckdb::ExpressionType::OPERATOR_IS_NOT_NULL) ||
            !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(
              *op.GetChildren()[0])) {
          return false;
        }
        out = type == duckdb::ExpressionType::OPERATOR_IS_NULL
                ? EntryRanges{{0, 1}}
                : Normalize({{1, n}});
        return true;
      }
      case duckdb::ExpressionClass::BOUND_FUNCTION:
        if (auto data =
              duckdb::ExpressionFilter::GetOptionalDynamicFilterData(expr)) {
          return entries.header.sorted != 0 &&
                 ResolveBound(expr, std::move(data), out);
        }
        if (const auto child =
              duckdb::ExpressionFilter::GetOptionalFilterChild(expr)) {
          return Resolve(*child, out);
        }
        return entries.header.sorted != 0 &&
               ResolveComparison(expr.Cast<duckdb::BoundFunctionExpression>(),
                                 out);
      case duckdb::ExpressionClass::BOUND_CONJUNCTION: {
        const auto& conjunction =
          expr.Cast<duckdb::BoundConjunctionExpression>();
        const auto kind = conjunction.GetExpressionType();
        const auto& children = conjunction.GetChildren();
        if (!Resolve(*children[0], out)) {
          return false;
        }
        EntryRanges ranges;
        for (size_t i = 1; i < children.size(); ++i) {
          if (!Resolve(*children[i], ranges)) {
            return false;
          }
          if (kind == duckdb::ExpressionType::CONJUNCTION_AND) {
            out = Intersect(out, ranges);
          } else {
            out.insert(out.end(), ranges.begin(), ranges.end());
            out = Normalize(std::move(out));
          }
        }
        return true;
      }
      default:
        return false;
    }
  }

  bool ResolveIn(std::span<const std::unique_ptr<duckdb::Expression>> children,
                 EntryRanges& out) {
    const uint64_t n = entries.header.entry_count;
    if (!duckdb::ExpressionFilter::IsSimpleFilterColumnRef(*children[0]) ||
        (children.size() - 1) * kInListProbeCost * std::bit_width(n) > n) {
      return false;
    }
    EntryRanges ranges;
    for (const auto& child : children.subspan(1)) {
      if (child->GetExpressionClass() !=
          duckdb::ExpressionClass::BOUND_CONSTANT) {
        return false;
      }
      const auto* value =
        StringConstant(child->Cast<duckdb::BoundConstantExpression>());
      if (!value) {
        return false;
      }
      if (!value->IsNull()) {
        ranges.push_back(EqualRange(duckdb::StringValue::Get(*value)));
      }
    }
    out = Normalize(std::move(ranges));
    return true;
  }

  bool ResolveComparison(const duckdb::BoundFunctionExpression& fn,
                         EntryRanges& out) {
    auto comparison = fn.GetExpressionType();
    if (!duckdb::BoundComparisonExpression::IsComparison(comparison)) {
      return false;
    }
    const auto constant =
      duckdb::ExpressionFilter::TryGetColumnConstantComparison(fn, comparison);
    const auto* value = constant ? StringConstant(*constant) : nullptr;
    return value && ResolveConstant(comparison, *value, out);
  }

  bool ResolveBound(const duckdb::Expression& expr,
                    std::shared_ptr<duckdb::DynamicFilterData> data,
                    EntryRanges& out) {
    const auto& fn = duckdb::ExpressionFilter::GetOptionalFilterChild(expr)
                       ->Cast<duckdb::BoundFunctionExpression>();
    if (!duckdb::ExpressionFilter::IsSimpleFilterColumnRef(
          *fn.GetChildren()[0])) {
      return false;
    }
    duckdb::Value constant;
    duckdb::idx_t version = 0;
    {
      const absl::MutexLock lock{data->lock};
      version = data->version.load(std::memory_order_relaxed);
      constant = data->constant;
    }
    if (version == 0) {
      out = Normalize({{0, entries.header.entry_count}});
    } else if (!HoldsString(constant)) {
      return false;
    } else {
      [[maybe_unused]] const bool resolved =
        ResolveConstant(data->comparison_type, constant, out);
      SDB_ASSERT(resolved);
    }
    bound = std::move(data);
    bound_version = version;
    return true;
  }

  bool BoundMoved() const noexcept {
    return bound &&
           bound->version.load(std::memory_order_acquire) != bound_version;
  }

  bool ResolveConstant(duckdb::ExpressionType comparison,
                       const duckdb::Value& value, EntryRanges& out) {
    const uint32_t n = entries.header.entry_count;
    switch (comparison) {
      case duckdb::ExpressionType::COMPARE_EQUAL:
      case duckdb::ExpressionType::COMPARE_NOTEQUAL:
      case duckdb::ExpressionType::COMPARE_LESSTHAN:
      case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
      case duckdb::ExpressionType::COMPARE_GREATERTHAN:
      case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        break;
      default:
        return false;
    }
    if (value.IsNull()) {
      out.clear();
      return true;
    }
    const std::string_view key = duckdb::StringValue::Get(value);
    switch (comparison) {
      case duckdb::ExpressionType::COMPARE_EQUAL:
        out = Normalize({EqualRange(key)});
        break;
      case duckdb::ExpressionType::COMPARE_NOTEQUAL: {
        const auto [lo, hi] = EqualRange(key);
        out = Normalize({{1, lo}, {hi, n}});
        break;
      }
      case duckdb::ExpressionType::COMPARE_LESSTHAN:
        out = Normalize({{1, Lower(key)}});
        break;
      case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
        out = Normalize({{1, Upper(key)}});
        break;
      case duckdb::ExpressionType::COMPARE_GREATERTHAN:
        out = Normalize({{Upper(key), n}});
        break;
      default:
        out = Normalize({{Lower(key), n}});
        break;
    }
    return true;
  }

  const duckdb::SelectionVector& Codes(idx_t start, idx_t count) {
    UnpackCodes(start, count);
    return *code_sel;
  }

  const duckdb::SelectionVector& Codes(idx_t start, idx_t span,
                                       const duckdb::SelectionVector& rows,
                                       idx_t row_count) {
    UnpackCodes(start, span);
    code_sel->SliceInPlace(rows, row_count);
    return *code_sel;
  }

  template<typename T>
  struct Array {
    using Value = T;
    const T* values;

    IRS_FORCE_INLINE T operator()(uint32_t code) const noexcept {
      return values[code];
    }
  };

  template<ColumnOutput O>
  struct LengthsOfEntries {
    using Value = int64_t;
    const string_t* values;

    IRS_FORCE_INLINE int64_t operator()(uint32_t code) const noexcept {
      return Output<O>::Of(values[code]);
    }
  };

  template<ColumnOutput O>
  uint64_t EntryLength(uint32_t e) {
    uint64_t length = 0;
    entries.template Lengths<O>(
      e, e + 1, [&](uint32_t, uint64_t n) IRS_FORCE_INLINE { length = n; });
    return length;
  }

  struct SizeSlot {
    uint32_t entry = kNullEntry;
    uint32_t size = 0;
  };

  template<ColumnOutput O>
  struct SizesOfEntries {
    using Value = int64_t;
    DictionaryScan* s;
    SizeSlot* slots;

    IRS_FORCE_INLINE int64_t operator()(uint32_t code) const {
      auto& slot = slots[code % kSizeSlots];
      if (slot.entry != code) {
        slot = {
          .entry = code,
          .size = static_cast<uint32_t>(s->template EntryLength<O>(code))};
        ++s->template DerivedOf<O>().sized;
      }
      return slot.size;
    }
  };

  struct AsStrings {
    static bool Ready(DictionaryScan& s) noexcept { return s.full; }
    static const duckdb::buffer_ptr<duckdb::DictionaryEntry>& Whole(
      DictionaryScan& s) {
      s.EnsureDictionary();
      return s.entries.dictionary;
    }
    template<typename Entry>
    static void Prepare(DictionaryScan& s, idx_t count, idx_t span,
                        Entry entry_at) {
      s.EnsureEntries(count, span, entry_at);
    }
    template<typename F>
    IRS_FORCE_INLINE static void Rows(DictionaryScan& s, bool,
                                      duckdb::Vector& result, F&& write) {
      s.entries.ReferenceHeap(result);
      write(Array<string_t>{s.entries.values});
    }
  };

  template<ColumnOutput O>
  struct AsLengths {
    static bool Ready(DictionaryScan& s) { return s.template LengthsHeld<O>(); }
    static const duckdb::buffer_ptr<duckdb::DictionaryEntry>& Whole(
      DictionaryScan& s) {
      return s.template EntryLengths<O>(true);
    }
    static bool Sized(const DictionaryScan& s) noexcept {
      return !s.full && (O == ColumnOutput::OctetLength ||
                         (!Leaf::kStoredSizes && !Leaf::kWalksGroups));
    }
    template<typename Entry>
    static void Prepare(DictionaryScan& s, idx_t count, idx_t span,
                        Entry entry_at) {
      auto& derived = s.template DerivedOf<O>();
      if (derived.entries) {
        return;
      }
      if (!Sized(s)) {
        s.EnsureEntries(count, span, entry_at);
        return;
      }
      s.OpenOrAdopt();
      if (derived.slots.empty()) {
        derived.slots.resize(kSizeSlots);
      }
      if (!s.full &&
          SizeEveryEntry(derived.sized, s.entries.header.entry_count)) {
        Whole(s);
      }
    }
    template<typename F>
    IRS_FORCE_INLINE static void Source(DictionaryScan& s, bool whole,
                                        F&& write) {
      auto& derived = s.template DerivedOf<O>();
      if (whole || derived.entries) {
        write(Array<int64_t>{
          duckdb::FlatVector::GetData<int64_t>(derived.entries->data)});
        return;
      }
      if (Sized(s)) {
        write(SizesOfEntries<O>{&s, derived.slots.data()});
        return;
      }
      write(LengthsOfEntries<O>{s.entries.values});
    }
    template<typename F>
    IRS_FORCE_INLINE static void Rows(DictionaryScan& s, bool whole,
                                      duckdb::Vector&, F&& write) {
      Source(s, whole, std::forward<F>(write));
    }
  };

  struct SlicesOfEntries {
    using Value = string_t;
    const string_t* values;
    OutputArgs args;
    bool ascii;

    IRS_FORCE_INLINE string_t operator()(uint32_t code) const noexcept {
      return irs::Slices::Of(values[code], args, ascii);
    }
  };

  struct AsSlices {
    static bool Ready(DictionaryScan& s) { return s.SlicesReady(); }
    static const duckdb::buffer_ptr<duckdb::DictionaryEntry>& Whole(
      DictionaryScan& s) {
      return s.Slices();
    }
    template<typename Entry>
    static void Prepare(DictionaryScan& s, idx_t count, idx_t span,
                        Entry entry_at) {
      s.EnsureEntries(count, span, entry_at);
    }
    template<typename F>
    IRS_FORCE_INLINE static void Rows(DictionaryScan& s, bool whole,
                                      duckdb::Vector& result, F&& write) {
      if (whole) {
        auto& slices = s.template DerivedOf<ColumnOutput::Substring>();
        ReferenceOnce(slices.reference, slices.entries->data, result);
        write(Array<string_t>{
          duckdb::FlatVector::GetData<string_t>(slices.entries->data)});
        return;
      }
      s.entries.ReferenceHeap(result);
      write(SlicesOfEntries{s.entries.values, s.args, s.ascii});
    }
  };

  template<ColumnOutput O>
  using Entries = std::conditional_t<
    O == ColumnOutput::Values, AsStrings,
    std::conditional_t<
      O == ColumnOutput::Substring, AsSlices,
      AsLengths<O == ColumnOutput::Emptiness ? ColumnOutput::OctetLength
                                             : O>>>;

  struct Derived {
    duckdb::buffer_ptr<duckdb::DictionaryEntry> entries;
    std::vector<SizeSlot> slots;
    uint64_t sized = 0;
    HeapReference reference;
  };

  template<ColumnOutput O>
  Derived& DerivedOf() noexcept {
    static_assert(ScanColumn::IsLength(O) || O == ColumnOutput::Substring);
    return derived[O == ColumnOutput::OctetLength  ? 0
                   : O == ColumnOutput::Utf8Length ? 1
                                                   : 2];
  }

  template<typename T, bool kSurvivors, typename Entry, typename Row>
  void WriteRows(bool whole, idx_t count, idx_t span, Entry entry_at,
                 Row row_at, duckdb::Vector& result) {
    const auto write = [&](auto value) IRS_FORCE_INLINE {
      auto* out =
        duckdb::FlatVector::GetDataMutable<typename decltype(value)::Value>(
          result);
      auto& validity = duckdb::FlatVector::ValidityMutable(result);
      if constexpr (kSurvivors) {
        validity.SetAllInvalid(span);
      }
      for (idx_t i = 0; i < count; ++i) {
        const auto row = row_at(i);
        const auto code = static_cast<uint32_t>(entry_at(i));
        if (code != kNullEntry) {
          out[row] = value(code);
          if constexpr (kSurvivors) {
            validity.SetValid(row);
          }
        } else if constexpr (!kSurvivors) {
          validity.SetInvalid(row);
        }
      }
    };
    if (whole) {
      T::Whole(*this);
    } else {
      T::Prepare(*this, count, span, entry_at);
    }
    T::Rows(*this, whole, result, write);
  }

  template<typename T>
  void ScanFlatAs(duckdb::Vector& result, idx_t result_offset, idx_t start,
                  idx_t count) {
    const auto& codes = Codes(start, count);
    WriteRows<T, false>(
      T::Ready(*this) || count * 2 >= STANDARD_VECTOR_SIZE, count, count,
      [&](idx_t i) { return codes.get_index(i); },
      [result_offset](idx_t i) { return result_offset + i; }, result);
  }

  template<ColumnOutput O>
  void ScanFlat(duckdb::Vector& result, idx_t result_offset, idx_t start,
                idx_t count) {
    ScanFlatAs<Entries<O>>(result, result_offset, start, count);
  }

  template<ColumnOutput O>
  void ScanVector(duckdb::Vector& result, idx_t start, idx_t count) {
    using T = Entries<O>;
    if (count != STANDARD_VECTOR_SIZE && entries.header.entry_count > count) {
      ScanFlatAs<T>(result, 0, start, count);
      return;
    }
    const auto& dictionary = T::Whole(*this);
    result.Dictionary(dictionary, Codes(start, count), count);
  }

  template<ColumnOutput O>
  void Select(duckdb::Vector& result, idx_t result_offset, idx_t start,
              idx_t vector_count, const duckdb::SelectionVector& sel,
              idx_t sel_count, duckdb::ScanVectorType scan_type) {
    using T = Entries<O>;
    const auto& codes = Codes(start, vector_count, sel, sel_count);
    const bool ready = T::Ready(*this);
    if (scan_type != duckdb::ScanVectorType::SCAN_FLAT_VECTOR &&
        (ready || sel_count * 4 >= vector_count)) {
      result.Dictionary(T::Whole(*this), codes, sel_count);
      return;
    }
    WriteRows<T, false>(
      ready, sel_count, vector_count,
      [&](idx_t i) { return codes.get_index(i); },
      [result_offset](idx_t i) { return result_offset + i; }, result);
  }

  template<ColumnOutput O>
  void Filter(duckdb::Vector& result, idx_t start, idx_t vector_count,
              duckdb::SelectionVector& sel, idx_t& sel_count,
              const ScanColumn& filtered, const duckdb::TableFilter& filter,
              duckdb::TableFilterState& filter_state) {
    const auto dict_count = entries.header.entry_count;
    const bool dense = sel_count * 4 >= vector_count;
    constexpr bool kWalk =
      O != ColumnOutput::Values &&
      (O != ColumnOutput::Substring || Leaf::kDecodesPrefixes);
    const auto& expr = *filter.Cast<duckdb::ExpressionFilter>().expr;
    const bool reads_derived = filtered.Derived();
    if (verdicts.Empty() || BoundMoved()) {
      EntryRanges ranges;
      if (!reads_derived && Resolve(expr, ranges)) {
        AcceptRanges(std::move(ranges));
      } else {
        bound = nullptr;
        if (dict_count < kLazyFilterEntries || dense ||
            (reads_derived && InputReady(filtered))) {
          FilterEveryEntry(expr, filtered, filter_state, kWalk);
        } else {
          verdicts.Defer(dict_count);
        }
      }
    } else if (verdicts.Lazy() && dense) {
      FilterEveryEntry(expr, filtered, filter_state, kWalk);
    }
    if (!verdicts.Lazy() && verdicts.Matches() == 0) {
      sel_count = 0;
      return;
    }
    const auto& codes = Codes(start, vector_count);
    if (verdicts.Lazy()) {
      FilterTouchedEntries(expr, filtered, codes, vector_count, sel, sel_count,
                           filter_state, kWalk);
    } else if (verdicts.Matches() != dict_count) {
      sel_count = verdicts.KeepAccepted(codes, sel, sel_count, vector_count);
    }
    if constexpr (O != ColumnOutput::FilterOnly) {
      using T = Entries<O>;
      if (!T::Ready(*this) && (room || dense) &&
          verdicts.Matches() * 4 >= dict_count) {
        T::Whole(*this);
      }
      if (T::Ready(*this)) {
        result.Dictionary(T::Whole(*this), codes, vector_count);
        return;
      }
      WriteRows<T, true>(
        false, sel_count, vector_count,
        [&](idx_t i) { return codes.get_index(sel.get_index(i)); },
        [&](idx_t i) { return sel.get_index(i); }, result);
    }
  }

  void FilterEveryEntry(const duckdb::Expression& expr,
                        const ScanColumn& filtered,
                        duckdb::TableFilterState& filter_state, bool walk) {
    if (filtered.Derived()) {
      ResolveInput(filtered, [&]<ColumnOutput I>() IRS_FORCE_INLINE {
        if constexpr (I == ColumnOutput::Emptiness) {
          FilterEmptiness(filter_state);
        } else {
          AcceptEntries(EntryLengths<I>(walk)->data, filter_state);
        }
      });
      return;
    }
    EnsureDictionary();
    if (FilterContaining(expr)) {
      return;
    }
    AcceptEntries(entries.dictionary->data, filter_state);
  }

  bool FilterContaining(const duckdb::Expression& expr) {
    std::vector<duckdb::RawPredicate> predicates;
    if (!duckdb::CollectRawPredicates(expr, true, predicates) ||
        predicates.size() != 1) {
      return false;
    }
    const bool negated =
      predicates.front().kind == duckdb::RawPredicateKind::NOT_LIKE;
    predicates.front().kind = duckdb::RawPredicateKind::LIKE;
    const auto contains = duckdb::RawContains::TryCreate(predicates);
    const uint32_t n = entries.header.entry_count;
    if (!contains || n == kFirstEntry) {
      return false;
    }
    const uint32_t count = n - kFirstEntry;
    SDB_ASSERT(decoded_heap.size() <= std::numeric_limits<uint32_t>::max());
    const auto* starts = EntryOffsets();
    matches.resize(count);
    const auto matched = contains->Find(decoded_heap.data(), starts, starts + 1,
                                        count, matches.data());
    const bool first_found = matched != 0 && matches[0] == 0;
    idx_t next = 0;
    verdicts.AcceptWhere(
      n, nullable ? kFirstEntry : kNullEntry, [&](uint32_t e) IRS_FORCE_INLINE {
        if (e == kNullEntry) {
          return first_found != negated;
        }
        const bool found = next < matched && matches[next] == e - kFirstEntry;
        next += found;
        return found != negated;
      });
    return true;
  }

  struct FilledOfEntries {
    using Value = int64_t;
    DictionaryScan* s;

    IRS_FORCE_INLINE int64_t operator()(uint32_t code) const {
      int64_t filled = 0;
      s->entries.Empties(code, code + 1,
                         [&](uint32_t, bool empty)
                           IRS_FORCE_INLINE { filled = !empty; });
      return filled;
    }
  };

  duckdb::Vector& PendingInput(const ScanColumn& filtered,
                               std::span<const uint32_t> pending, idx_t span) {
    auto& candidates = Scratch(pending_input, filtered.Type());
    auto* out = duckdb::FlatVector::GetDataMutable<int64_t>(candidates);
    auto& validity = duckdb::FlatVector::ValidityMutable(candidates);
    const auto write = [&](auto value) IRS_FORCE_INLINE {
      for (size_t i = 0; i < pending.size(); ++i) {
        if (pending[i] == kNullEntry) {
          validity.SetInvalid(i);
        } else {
          out[i] = value(pending[i]);
        }
      }
    };
    ResolveInput(filtered, [&]<ColumnOutput I>() IRS_FORCE_INLINE {
      if constexpr (I == ColumnOutput::Emptiness) {
        write(FilledOfEntries{this});
      } else {
        AsLengths<I>::Prepare(*this, pending.size(), span,
                              [&](idx_t i) { return pending[i]; });
        AsLengths<I>::Source(*this, false, write);
      }
    });
    duckdb::FlatVector::SetSize(candidates, pending.size());
    return candidates;
  }

  duckdb::Vector PendingValues(std::span<const uint32_t> pending, idx_t span) {
    EnsureEntries(pending.size(), span, [&](idx_t i) { return pending[i]; });
    duckdb::Vector candidates{entries.type, pending.size()};
    duckdb::StringVector::AddHeapReference(candidates,
                                           entries.dictionary->data);
    auto writer =
      duckdb::FlatVector::Writer<string_t>(candidates, pending.size());
    for (const auto code : pending) {
      if (code == kNullEntry) {
        writer.WriteNull();
      } else {
        writer.WriteStringRef(entries.values[code]);
      }
    }
    return candidates;
  }

  void FilterTouchedEntries(const duckdb::Expression& expr,
                            const ScanColumn& filtered,
                            const duckdb::SelectionVector& codes, idx_t span,
                            duckdb::SelectionVector& rows, idx_t& count,
                            duckdb::TableFilterState& filter_state, bool walk) {
    if (const auto pending = verdicts.Unfiltered(codes, rows, count);
        !pending.empty()) {
      duckdb::SelectionVector kept;
      idx_t kept_count = pending.size();
      if (filtered.Derived()) {
        FilterSelection(kept, PendingInput(filtered, pending, span),
                        filter_state, pending.size(), kept_count);
      } else {
        auto candidates = PendingValues(pending, span);
        FilterSelection(kept, candidates, filter_state, pending.size(),
                        kept_count);
      }
      verdicts.AcceptPending(kept, kept_count);
    }
    count = verdicts.KeepAccepted(codes, rows, count, span);
    if (verdicts.MostlyFiltered(entries.header.entry_count)) {
      FilterEveryEntry(expr, filtered, filter_state, walk);
    }
  }

  void UnpackCodes(idx_t start, idx_t count) {
    if (!code_sel || code_sel_size < count) {
      code_sel_size = count;
      code_sel = duckdb::make_buffer<duckdb::SelectionVector>(count);
    }
    auto* codes = code_sel->data();
    code_frames.Visit([&](auto& reader) { reader.Read(start, count, codes); });
    duckdb::sel_t max_code = 0;
    for (idx_t i = 0; i < count; ++i) {
      max_code = std::max(max_code, codes[i]);
    }
    if (max_code >= entries.header.entry_count) [[unlikely]] {
      ThrowCorrupted("text", "dictionary code is out of range");
    }
  }

  EntryFrames<Shape::Dictionary, Leaf> entries;
  bool nullable;
  bool ascii;
  OutputArgs args;
  ReadContext::CacheSlot cache_slot;
  bool room;
  bool full = false;
  std::string_view decoded_heap;
  std::array<Derived, 3> derived;
  duckdb::buffer_ptr<duckdb::SelectionVector> code_sel;
  idx_t code_sel_size = 0;
  RowCodes code_frames;
  FilterVerdicts verdicts;
  ScratchVector<uint32_t> entry_offsets;
  ScratchVector<uint32_t> matches;
  std::unique_ptr<VectorScratch> pending_input;
  std::shared_ptr<duckdb::DynamicFilterData> bound;
  duckdb::idx_t bound_version = 0;
};

}  // namespace irs::codecs::text
