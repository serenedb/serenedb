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
#include <array>
#include <atomic>
#include <bit>
#include <cstring>
#include <duckdb/common/bit_utils.hpp>
#include <duckdb/common/types/selection_vector.hpp>
#include <duckdb/common/vector/dictionary_vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <duckdb/common/vector/vector_writer.hpp>
#include <duckdb/formats/raw_predicates.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/planner/filter/table_filter_functions.hpp>
#include <duckdb/planner/table_filter.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/object_cache.hpp>
#include <duckdb/storage/statistics/string_stats.hpp>
#include <duckdb/storage/table/column_segment.hpp>
#include <functional>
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

enum class Measure : bool {
  IfReady,
  Every,
};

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
    lengths = {};
    sized = 0;
  }

  template<ColumnOutput O>
  const int64_t* CachedLengths(const ColumnSegment& segment) {
    auto& slot = lengths[LengthSlot<O>()];
    return slot.Probe(segment.cache_slot,
                      [&] { return LengthsKey(segment.cache_slot, O); })
             ? duckdb::FlatVector::GetData<int64_t>(slot.array->data)
             : nullptr;
  }

  template<typename Scan, ColumnOutput O>
  const int64_t* SizedLengths(const ColumnSegment& segment, uint64_t distinct) {
    sized += distinct;
    if (!SizeEveryEntry(sized, frames.header.entry_count)) {
      return nullptr;
    }
    Scan scan{segment, segment.Pin(), {.output = O}};
    auto& array = lengths[LengthSlot<O>()].array;
    array = scan.template EntryLengths<O>(true);
    return duckdb::FlatVector::GetData<int64_t>(array->data);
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
  std::array<EntryArraySlot, kLengthOutputCount> lengths;
  uint64_t sized = 0;
};

class FilterVerdicts {
 public:
  bool Empty() const noexcept { return _verdicts.empty() && !_ranged; }
  bool Lazy() const noexcept { return _lazy; }
  idx_t Matches() const noexcept { return _matches; }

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

  template<typename Pass>
  void AcceptPendingWhere(Pass pass) {
    for (const auto code : _pending) {
      _verdicts[code] = static_cast<uint8_t>(kRejected + pass(code));
    }
    _filtered += _pending.size();
  }

  bool MostlyFiltered(uint32_t entries) const noexcept {
    return _filtered * 2 >= entries;
  }

  idx_t KeepAccepted(const duckdb::SelectionVector& codes,
                     duckdb::SelectionVector& rows, idx_t count) const {
    if (_ranged) {
      SDB_ASSERT(_matches != 0);
      const InRange range{.lo = _range.lo, .span = _range.hi - _range.lo - 1};
      if (_hole == kNoHole) {
        return KeepIf(codes, rows, count, range);
      }
      return KeepIf(codes, rows, count,
                    InRangeBut{.range = range, .hole = _hole});
    }
    if (!_lazy && _verdicts.size() <= kBitEntries) {
      return Resolve(
        _verdicts.size() <= 8 * sizeof(uint32_t),
        [&]<bool kNarrow>() IRS_FORCE_INLINE {
          using Word = std::conditional_t<kNarrow, uint32_t, uint64_t>;
          return KeepIf(
            codes, rows, count,
            InBits<Word>{.bits = static_cast<Word>(_accepted_bits)});
        });
    }
    return KeepIf(codes, rows, count, InVerdicts{.verdicts = _verdicts.data()});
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
                                       idx_t count, Accepted accepted) {
    const std::span<duckdb::sel_t> listed{rows.data(), count};
    SDB_ASSERT(absl::c_adjacent_find(listed, std::greater_equal{}) ==
               listed.end());
    const auto* code_of = codes.data();
    auto* kept_rows = listed.data();
    idx_t kept = 0;
    if (count == 0 || kept_rows[count - 1] != count - 1) {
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

  ScratchVector<uint8_t> _verdicts;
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
                 const OutputSpec& output)
    : entries{segment, std::move(handle)},
      nullable{segment.stats.CanHaveNull()},
      ascii{!duckdb::StringStats::CanContainUnicode(segment.stats)},
      args{output.args},
      cache_slot{segment.cache_slot},
      room{HasRoom(segment.cache_slot, DictionaryBytes(entries.header))},
      code_frames{entries.base, entries.header} {
    if (output.output == ColumnOutput::Values) {
      EnsureValues();
    } else if (output.output == ColumnOutput::Substring && !SlicesReady()) {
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
      view, duckdb::make_uniq<duckdb::VectorBufferHolder>(
              owner->data.GetBufferRef()));
    duckdb::StringVector::AddAuxiliaryData(
      view, duckdb::make_uniq<ImmutablePayloads>());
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
      cache_slot.cache->Put(SegmentCacheKey<DecodedDictionary>(
                              cache_slot.file_id, cache_slot.file_offset),
                            duckdb::make_shared_ptr<DecodedDictionary>(
                              entries.dictionary, bytes, decoded_heap));
    }
  }

  template<typename Key, typename Fill>
  const duckdb::buffer_ptr<duckdb::DictionaryEntry>& CachedArray(
    EntryArraySlot& slot, Key&& key, const duckdb::LogicalType& type,
    uint64_t count, uint64_t bytes, Fill&& fill) {
    if (slot.Probe(cache_slot, key)) {
      return slot.array;
    }
    slot.array =
      duckdb::DictionaryVector::CreateReusableDictionary(type, count);
    bytes += fill(slot.array->data);
    if (SecondTouch(cache_slot) && HasRoom(cache_slot, bytes)) {
      cache_slot.cache->Put(key(), duckdb::make_shared_ptr<DecodedDictionary>(
                                     slot.array, bytes, std::string_view{}));
    }
    return slot.array;
  }

  template<ColumnOutput O>
  const duckdb::buffer_ptr<duckdb::DictionaryEntry>& EntryLengths(bool walk) {
    const uint32_t n = entries.header.entry_count;
    return CachedArray(
      entry_lengths[LengthSlot<O>()], [&] { return LengthsKey(cache_slot, O); },
      duckdb::LogicalType::BIGINT, n, uint64_t{n} * (sizeof(int64_t) + 1),
      [&](duckdb::Vector& data) -> uint64_t {
        FillLengths<O>({duckdb::FlatVector::GetDataMutable<int64_t>(data), n},
                       walk);
        if (nullable) {
          duckdb::FlatVector::ValidityMutable(data).SetInvalid(kNullEntry);
        }
        return 0;
      });
  }

  const duckdb::buffer_ptr<duckdb::DictionaryEntry>& Slices() {
    if (SlicesReady()) {
      return slices.array;
    }
    if constexpr (!Leaf::kDecodesPrefixes) {
      EnsureDictionary();
    }
    const uint32_t n = entries.header.entry_count;
    return CachedArray(
      slices, [&] { return SlicesKey(cache_slot, args); }, entries.type, n,
      uint64_t{n} * (sizeof(string_t) + 1),
      [&](duckdb::Vector& data) { return FillSlices(data); });
  }

  uint64_t FillSlices(duckdb::Vector& data) {
    const uint32_t n = entries.header.entry_count;
    auto* out = duckdb::FlatVector::GetDataMutable<string_t>(data);
    auto& heap = duckdb::StringVector::GetStringHeap(data);
    uint64_t bytes = 0;
    out[kNullEntry] = string_t{};
    const auto keep = [&](uint32_t e, std::string_view slice,
                          bool same) IRS_FORCE_INLINE {
      if (same || (e > kFirstEntry && slice == out[e - 1].AsView())) {
        out[e] = out[e - 1];
        return;
      }
      out[e] = heap.AddBlob(slice.data(), slice.size());
      bytes += slice.size();
    };
    if (n > kFirstEntry) {
      if (full) {
        for (uint32_t e = kFirstEntry; e < n; ++e) {
          keep(e, Slice(entries.values[e].AsView(), args, ascii), false);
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
    return bytes;
  }

  template<ColumnOutput O>
  bool LengthsHeld() {
    return entry_lengths[LengthSlot<O>()].Probe(cache_slot, [&] {
      return LengthsKey(cache_slot, O);
    }) || (O == ColumnOutput::OctetLength && full);
  }

  template<ColumnOutput O>
  bool LengthsReady() {
    return LengthsHeld<O>() ||
           (O == ColumnOutput::OctetLength && Leaf::kStoredSizes);
  }

  bool SlicesReady() {
    return slices.Probe(cache_slot,
                        [&] { return SlicesKey(cache_slot, args); });
  }

  const uint32_t* EntryOffsets() {
    if (entry_offsets.array) {
      return duckdb::FlatVector::GetData<uint32_t>(entry_offsets.array->data);
    }
    const uint32_t count = entries.header.entry_count - kFirstEntry;
    const auto& offsets = CachedArray(
      entry_offsets, [&] { return OffsetsKey(cache_slot); },
      duckdb::LogicalType::UINTEGER, uint64_t{count} + 1,
      (uint64_t{count} + 1) * sizeof(uint32_t),
      [&](duckdb::Vector& data) -> uint64_t {
        auto* starts = duckdb::FlatVector::GetDataMutable<uint32_t>(data);
        uint32_t end = 0;
        for (uint32_t i = 0; i < count; ++i) {
          starts[i] = end;
          end += entries.values[kFirstEntry + i].GetSize();
        }
        starts[count] = end;
        SDB_ASSERT(end == decoded_heap.size());
        return 0;
      });
    return duckdb::FlatVector::GetData<uint32_t>(offsets->data);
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
    if (full || !(kStored || walk)) {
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

  bool ResolveLengths(const duckdb::Expression& expr, Measure measure,
                      bool walk) {
    const auto cmp = LengthComparisonOf(expr);
    if (cmp.output == ColumnOutput::Invalid) {
      return false;
    }
    if (cmp.emptiness && !LengthsHeld<ColumnOutput::OctetLength>()) {
      ResolveEmptiness(cmp.comparison == duckdb::ExpressionType::COMPARE_EQUAL);
      return true;
    }
    return irs::Resolve(
      ForSegment(cmp.output, ascii), [&]<ColumnOutput O>() IRS_FORCE_INLINE {
        if constexpr (IsLength(O)) {
          const uint32_t n = entries.header.entry_count;
          if (measure == Measure::IfReady && !LengthsReady<O>()) {
            return false;
          }
          const auto* lengths =
            duckdb::FlatVector::GetData<int64_t>(EntryLengths<O>(walk)->data);
          cmp.Resolve([&](auto pass) IRS_FORCE_INLINE {
            verdicts.AcceptWhere(
              n, nullable ? kFirstEntry : kNullEntry,
              [&](uint32_t e) IRS_FORCE_INLINE { return pass(lengths[e]); });
          });
          return true;
        } else {
          return false;
        }
      });
  }

  void ResolveEmptiness(bool empty) {
    const uint32_t n = entries.header.entry_count;
    uint32_t found = n;
    for (uint32_t first = kFirstEntry; first < n && found == n;) {
      const uint32_t end = first + std::min(n - first, kEmptyProbe);
      entries.Empties(first, end,
                      [&](uint32_t e, bool entry_empty)
                        IRS_FORCE_INLINE { found = entry_empty ? e : found; });
      first = end;
    }
    AcceptRanges(empty ? EntryRanges{{found, std::min(found + 1, n)}}
                       : EntryRanges{{kFirstEntry, found}, {found + 1, n}});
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

  bool ResolveIn(
    std::span<const duckdb::unique_ptr<duckdb::Expression>> children,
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
                    duckdb::shared_ptr<duckdb::DynamicFilterData> data,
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
      const std::lock_guard lock{data->lock};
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
        ++s->sized_entries[LengthSlot<O>()];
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
      if (s.entry_lengths[LengthSlot<O>()].array) {
        return;
      }
      if (!Sized(s)) {
        s.EnsureEntries(count, span, entry_at);
        return;
      }
      s.OpenOrAdopt();
      if (auto& slots = s.size_slots[LengthSlot<O>()]; slots.empty()) {
        slots.resize(kSizeSlots);
      }
      if (!s.full && SizeEveryEntry(s.sized_entries[LengthSlot<O>()],
                                    s.entries.header.entry_count)) {
        Whole(s);
      }
    }
    template<typename F>
    IRS_FORCE_INLINE static void Source(DictionaryScan& s, bool whole,
                                        F&& write) {
      if (const auto& lengths = s.entry_lengths[LengthSlot<O>()].array;
          whole || lengths) {
        write(
          Array<int64_t>{duckdb::FlatVector::GetData<int64_t>(lengths->data)});
        return;
      }
      if (Sized(s)) {
        write(SizesOfEntries<O>{&s, s.size_slots[LengthSlot<O>()].data()});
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
      return SliceOf(values[code], args, ascii);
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
        ReferenceOnce(s.slice_reference, s.slices.array->data, result);
        write(Array<string_t>{
          duckdb::FlatVector::GetData<string_t>(s.slices.array->data)});
        return;
      }
      s.entries.ReferenceHeap(result);
      write(SlicesOfEntries{s.entries.values, s.args, s.ascii});
    }
  };

  template<ColumnOutput O>
  using Entries = std::conditional_t<
    O == ColumnOutput::Values, AsStrings,
    std::conditional_t<O == ColumnOutput::Substring, AsSlices, AsLengths<O>>>;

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
              const duckdb::TableFilter& filter,
              duckdb::TableFilterState& filter_state) {
    const auto dict_count = entries.header.entry_count;
    const bool dense = sel_count * 4 >= vector_count;
    constexpr bool kWalk =
      O != ColumnOutput::Values &&
      (O != ColumnOutput::Substring || Leaf::kDecodesPrefixes);
    const auto& expr = *filter.Cast<duckdb::ExpressionFilter>().expr;
    if (verdicts.Empty() || BoundMoved()) {
      if (EntryRanges ranges; Resolve(expr, ranges)) {
        AcceptRanges(std::move(ranges));
      } else {
        bound = nullptr;
        if (dict_count < kLazyFilterEntries || dense) {
          FilterEveryEntry(expr, filter_state, kWalk);
        } else if (!ResolveLengths(expr, Measure::IfReady, kWalk)) {
          verdicts.Defer(dict_count);
        }
      }
    } else if (verdicts.Lazy() && dense) {
      FilterEveryEntry(expr, filter_state, kWalk);
    }
    if (!verdicts.Lazy() && verdicts.Matches() == 0) {
      sel_count = 0;
      return;
    }
    const auto& codes = Codes(start, vector_count);
    if (verdicts.Lazy()) {
      FilterTouchedEntries(expr, codes, vector_count, sel, sel_count,
                           filter_state, kWalk);
    } else if (verdicts.Matches() != dict_count) {
      sel_count = verdicts.KeepAccepted(codes, sel, sel_count);
    }
    if constexpr (O != ColumnOutput::RowsOnly) {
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
                        duckdb::TableFilterState& filter_state, bool walk) {
    if (ResolveLengths(expr, Measure::Every, walk)) {
      return;
    }
    const auto dict_count = entries.header.entry_count;
    EnsureDictionary();
    if (FilterContaining(expr)) {
      return;
    }
    duckdb::SelectionVector dict_sel;
    idx_t filter_count = dict_count;
    duckdb::ColumnSegment::FilterSelection(dict_sel, entries.dictionary->data,
                                           filter_state, dict_count,
                                           filter_count);
    verdicts.Accept(dict_sel, filter_count, dict_count);
  }

  bool FilterContaining(const duckdb::Expression& expr) {
    duckdb::vector<duckdb::RawPredicate> predicates;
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

  bool FilterPendingLengths(const duckdb::Expression& expr,
                            std::span<const uint32_t> pending, idx_t span) {
    const auto cmp = LengthComparisonOf(expr);
    if (cmp.output == ColumnOutput::Invalid) {
      return false;
    }
    return irs::Resolve(
      ForSegment(cmp.output, ascii), [&]<ColumnOutput O>() IRS_FORCE_INLINE {
        if constexpr (IsLength(O)) {
          AsLengths<O>::Prepare(*this, pending.size(), span,
                                [&](idx_t i) { return pending[i]; });
          AsLengths<O>::Source(
            *this, false, [&](auto lengths) IRS_FORCE_INLINE {
              cmp.Resolve([&](auto pass) IRS_FORCE_INLINE {
                verdicts.AcceptPendingWhere(
                  [&](uint32_t code) IRS_FORCE_INLINE {
                    return code != kNullEntry && pass(lengths(code));
                  });
              });
            });
          return true;
        } else {
          return false;
        }
      });
  }

  void FilterTouchedEntries(const duckdb::Expression& expr,
                            const duckdb::SelectionVector& codes, idx_t span,
                            duckdb::SelectionVector& rows, idx_t& count,
                            duckdb::TableFilterState& filter_state, bool walk) {
    if (const auto pending = verdicts.Unfiltered(codes, rows, count);
        !pending.empty() && !FilterPendingLengths(expr, pending, span)) {
      EnsureEntries(pending.size(), span, [&](idx_t i) { return pending[i]; });
      duckdb::Vector candidates{entries.type, pending.size()};
      duckdb::StringVector::AddHeapReference(candidates,
                                             entries.dictionary->data);
      {
        auto writer =
          duckdb::FlatVector::Writer<string_t>(candidates, pending.size());
        for (const auto code : pending) {
          if (code == 0) {
            writer.WriteNull();
          } else {
            writer.WriteStringRef(entries.values[code]);
          }
        }
      }
      duckdb::SelectionVector kept;
      idx_t kept_count = pending.size();
      duckdb::ColumnSegment::FilterSelection(kept, candidates, filter_state,
                                             pending.size(), kept_count);
      verdicts.AcceptPending(kept, kept_count);
    }
    count = verdicts.KeepAccepted(codes, rows, count);
    if (verdicts.MostlyFiltered(entries.header.entry_count)) {
      FilterEveryEntry(expr, filter_state, walk);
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
  std::array<EntryArraySlot, kLengthOutputCount> entry_lengths;
  EntryArraySlot slices;
  std::array<std::vector<SizeSlot>, kLengthOutputCount> size_slots;
  std::array<uint64_t, kLengthOutputCount> sized_entries{};
  HeapReference slice_reference;
  duckdb::buffer_ptr<duckdb::SelectionVector> code_sel;
  idx_t code_sel_size = 0;
  RowCodes code_frames;
  FilterVerdicts verdicts;
  EntryArraySlot entry_offsets;
  ScratchVector<uint32_t> matches;
  duckdb::shared_ptr<duckdb::DynamicFilterData> bound;
  duckdb::idx_t bound_version = 0;
};

}  // namespace irs::codecs::text
