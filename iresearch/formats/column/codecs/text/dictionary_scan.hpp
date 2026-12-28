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
#include <absl/base/optimization.h>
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
#include <iresearch/formats/raw_predicates.hpp>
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
#include <iresearch/utils/down_cast.hpp>
#include <limits>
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
#include "iresearch/formats/column/codecs/text/string_scan_impl.hpp"
#include "iresearch/formats/column/filter_selection.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace irs::codecs::text {

inline constexpr uint64_t kInListProbeCost = 8;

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

template<typename Leaf, ColumnOutput O>
struct Outputs;

template<typename Leaf>
struct DictionaryFetch final : SegmentScanState {
  static constexpr Shape kShape = Shape::Dictionary;

  void Reset(const ColumnSegment& segment) {
    code_frames.reset();
    lengths.reset();
    frames.decoded = CachedDictionary(segment.cache_slot);
    room = duckdb::GlobalObjectCache::Get().CanAdmit(
      segment.cache_slot.cache, DictionaryBytes(frames.header));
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

  bool MeasuresWhole(const_data_ptr_t base) {
    if constexpr (kReadsChains<Leaf>) {
      return LengthsPayWhole<Leaf>(frames.header,
                                   frames.leaf.Walked() + frames.order.size());
    } else {
      return DecodesWhole(*this, base);
    }
  }

  template<ColumnOutput O>
  const int64_t* WholeLengths(const ColumnSegment& segment,
                              const_data_ptr_t base) {
    if (!lengths && MeasuresWhole(base)) {
      lengths = Outputs<Leaf, O>{segment, segment.Pin()}.Whole();
    }
    return lengths ? duckdb::FlatVector::GetData<int64_t>(lengths->data)
                   : nullptr;
  }

  FetchFrames<Leaf> frames;
  std::shared_ptr<duckdb::DictionaryEntry> lengths;
  bool room = false;
  std::optional<RowCodes> code_frames;
};

class FilterVerdicts {
 public:
  bool Empty() const noexcept { return _verdicts.empty() && !_ranged; }
  bool Lazy() const noexcept { return _lazy; }
  idx_t Matches() const noexcept { return _matches; }

  std::optional<uint32_t> OnlyEntry(bool nullable) const noexcept {
    const auto entry = nullable ? _range.lo : std::max(_range.lo, uint32_t{1});
    if (!_ranged || _hole != kNoHole || _range.hi != entry + 1) {
      return std::nullopt;
    }
    return entry;
  }

  uint64_t* Mask(uint32_t entries, bool accept) {
    _mask.assign((uint64_t{entries} + 63) / 64, accept ? ~uint64_t{0} : 0);
    return _mask.data();
  }

  void AcceptMask(uint32_t entries) {
    _ranged = false;
    _lazy = false;
    _matches = duckdb::ValidityMask{_mask.data(), entries}.CountValid(entries);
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

  void Accept(std::span<const EntryRange> ranges, uint32_t entries) {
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

  void Defer(uint32_t entries, bool nullable) {
    _ranged = false;
    _verdicts.assign(entries, kUnfiltered);
    _verdicts.front() = nullable ? kUnfiltered : kRejected;
    _filtered = nullable ? 0 : 1;
    _matches = 0;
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
    _matches += kept_count;
    if (_filtered == _verdicts.size()) {
      _accepted_bits = AcceptedBits();
      _lazy = false;
    }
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

inline void FilterValues(duckdb::Vector& values, uint32_t entries,
                         duckdb::TableFilterState& filter_state,
                         FilterVerdicts& verdicts) {
  const auto& executor =
    utils::downCast<duckdb::ExpressionFilterState>(filter_state).fast_executor;
  if (executor && executor->FiltersMasks()) {
    executor->FilterMask(values, entries, verdicts.Mask(entries, true));
    verdicts.AcceptMask(entries);
    return;
  }
  duckdb::SelectionVector accepted;
  idx_t accepted_count = entries;
  FilterSelection(accepted, values, filter_state, entries, accepted_count);
  verdicts.Accept(accepted, accepted_count, entries);
}

struct RowsAsked {
  idx_t count;
  idx_t span;
  idx_t rest = 0;
  uint64_t seen = 0;
  bool decodes = false;
  bool few = false;

  uint64_t InBlock() const noexcept { return rest * count / span; }
  uint64_t Expected() const noexcept { return std::min(InBlock(), seen); }
  bool Dense() const noexcept {
    return decodes && count * 2 > STANDARD_VECTOR_SIZE;
  }
};

template<bool kSurvivors, typename Entry, typename Row, typename ValueOf>
IRS_FORCE_INLINE void WriteOutputs(idx_t count, idx_t span, bool nullable,
                                   Entry entry_at, Row row_at,
                                   duckdb::Vector& result, ValueOf value_of) {
  using Value = decltype(value_of(idx_t{}));
  constexpr bool kHidesOthers = kSurvivors && std::is_same_v<Value, string_t>;
  auto* out = duckdb::FlatVector::GetDataMutable<Value>(result);
  if constexpr (!kHidesOthers) {
    if (!nullable) {
      for (idx_t i = 0; i < count; ++i) {
        out[row_at(i)] = value_of(entry_at(i));
      }
      return;
    }
  }
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  if constexpr (kHidesOthers) {
    validity.SetAllInvalid(span);
  }
  for (idx_t i = 0; i < count; ++i) {
    const auto row = row_at(i);
    if (const auto code = entry_at(i); code != 0) {
      out[row] = value_of(code);
      if constexpr (kHidesOthers) {
        validity.SetValid(row);
      }
    } else if constexpr (!kHidesOthers) {
      validity.SetInvalid(row);
    }
  }
}

template<typename LeafT>
struct Outputs<LeafT, ColumnOutput::Values> {
  using Leaf = LeafT;
  static constexpr bool kFilters = true;
  static constexpr uint32_t kNullEntry = 0;
  static constexpr uint32_t kFirstEntry =
    EntryFrames<Shape::Dictionary, Leaf>::kFirstEntry;

  Outputs(const ColumnSegment& segment, duckdb::BufferHandle handle)
    : entries{segment, std::move(handle)},
      uncut{segment.column.Args().uncut != 0},
      nullable{segment.stats.CanHaveNull()},
      cache_slot{segment.cache_slot},
      room{duckdb::GlobalObjectCache::Get().CanAdmit(
        segment.cache_slot.cache, DictionaryBytes(entries.header))} {}

  auto& Strings() noexcept { return *this; }

  const duckdb::LogicalType& Type() const noexcept { return entries.type; }

  bool Ready() { return entries.full || (!looked_up && AdoptCached()); }

  const std::shared_ptr<duckdb::DictionaryEntry>& Whole() {
    EnsureDictionary();
    return entries.dictionary;
  }

  bool ServesWhole(const RowsAsked& asked) {
    if (!asked.decodes && !Ready()) {
      return false;
    }
    return !uncut || asked.Dense() ||
           asked.Expected() >= entries.header.entry_count;
  }

  template<typename Entry>
  void CountEntries(const RowsAsked&, Entry) const noexcept {}

  bool FiltersAtOnce() const noexcept { return false; }

  template<bool kSurvivors = false, typename Entry, typename Row>
  void Write(const RowsAsked& asked, Entry entry_at, Row row_at,
             duckdb::Vector& result) {
    EnsureEntries(asked, entry_at);
    entries.ReferenceHeap(result);
    WriteOutputs<kSurvivors>(asked.count, asked.span, nullable, entry_at,
                             row_at, result,
                             [values = entries.values](idx_t code)
                               IRS_FORCE_INLINE { return values[code]; });
  }

  void FilterEveryEntry(const duckdb::Expression& expr,
                        duckdb::TableFilterState& filter_state,
                        FilterVerdicts& verdicts) {
    EnsureDictionary();
    if (!FilterContaining(expr, verdicts)) {
      FilterValues(entries.dictionary->data, entries.header.entry_count,
                   filter_state, verdicts);
    }
  }

  bool AdoptCached() {
    looked_up = true;
    if (const auto cached = CachedDictionary(cache_slot)) {
      AdoptDictionary(*cached);
    }
    return entries.full;
  }

  void Allocate() {
    if (entries.values) {
      return;
    }
    entries.Allocate();
    entries.values[kNullEntry] = string_t{};
    if (nullable) {
      duckdb::FlatVector::ValidityMutable(entries.dictionary->data)
        .SetInvalid(kNullEntry);
    }
    entries.full = entries.frames.empty();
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
      std::make_shared<duckdb::DictionaryEntry>(std::move(view));
    entries.dictionary->id = owner->id;
    entries.values =
      duckdb::FlatVector::GetDataMutable<string_t>(entries.dictionary->data);
    entries.heap = cached.Heap();
    entries.full = true;
  }

  void EnsureDictionary() {
    if (entries.full || AdoptCached()) {
      return;
    }
    Allocate();
    if (entries.full) {
      return;
    }
    entries.DecodeAll();
    Admit();
  }

  void Admit() {
    entries.full = true;
    if (!nullable) {
      entries.values[kNullEntry] = entries.values[kFirstEntry];
    }
    if (!SecondRead()) {
      return;
    }
    const auto bytes = entries.CacheBytes();
    auto& cache = duckdb::GlobalObjectCache::Get();
    if (cache.CanAdmit(cache_slot.cache, bytes)) {
      cache.Put(cache_slot.cache,
                SegmentCacheKey(cache_slot.cache_id, cache_slot.file_offset),
                std::make_shared<DecodedDictionary>(entries.dictionary, bytes,
                                                    entries.heap));
    }
  }

  void EnsureThrough(uint32_t code) {
    if constexpr (Sorted(Leaf::kCodec)) {
      EnsureDictionary();
    } else {
      if (!Ready()) {
        Allocate();
      }
      if (entries.full || code < kFirstEntry) {
        return;
      }
      const auto last = entries.FrameOf(code);
      for (; next_frame <= last; ++next_frame) {
        if (!entries.decoded[next_frame]) {
          entries.DecodeFrame(next_frame);
        }
      }
      if (entries.Complete()) {
        Admit();
      }
    }
  }

  template<typename Entry>
  void EnsureEntries(const RowsAsked& asked, Entry entry_at) {
    if (asked.decodes || (cache_slot.paired_touches && WillBeCached())) {
      EnsureDictionary();
      return;
    }
    if (!Ready()) {
      Allocate();
    }
    if (entries.full || entries.streams) {
      return;
    }
    if constexpr (kReadsChains<Leaf>) {
      if (asked.few || FewChains(asked)) {
        entries.EnsureRows(asked.count, entry_at);
        return;
      }
    }
    entries.EnsureEach(asked.count, entry_at, ReadsSingles(asked));
    if (entries.Complete()) {
      Admit();
    }
  }

  bool FewChains(const RowsAsked& asked) const noexcept {
    const auto& h = entries.header;
    return kReadsChains<Leaf> && !room &&
           asked.count * h.row_count * kMeanChainWalk <=
             asked.span * h.entry_count;
  }

  bool ReadsSingles(const RowsAsked& asked) const noexcept {
    return asked.few || asked.count <= kSparseRows || FewChains(asked);
  }

  template<typename Entry>
  void DecodeForCache(idx_t rows, bool decodes, Entry entry_at) {
    if (WillBeCached()) {
      EnsureEntries({.count = rows, .span = rows, .decodes = decodes},
                    entry_at);
    }
  }

  bool SecondRead() {
    if (!second_read) {
      second_read = SecondTouch(cache_slot);
    }
    return *second_read;
  }

  bool WillBeCached() { return !Ready() && room && SecondRead(); }

  bool ReadsEncoded(bool few = false) {
    return kMeasuresCodes<Leaf> && !Ready() && (few || !WillBeCached());
  }

  template<typename Before>
  uint32_t Bound(Before before) {
    if constexpr (requires { entries.leaf->Bound(entries, before); }) {
      if (!Ready() && entries.header.entry_count > kFirstEntry) {
        entries.Open();
        return entries.leaf->Bound(entries, before);
      }
    } else {
      EnsureDictionary();
    }
    return static_cast<uint32_t>(PartitionIndex(
      1, entries.header.entry_count,
      [&](size_t e) { return before(entries.values[e].AsView()); }));
  }

  uint32_t EmptyEntry() {
    const uint32_t n = entries.header.entry_count;
    const uint32_t last =
      entries.header.sorted != 0 ? std::min(n, kFirstEntry + 1) : n;
    uint32_t found = n;
    for (uint32_t first = kFirstEntry; first < last && found == n;) {
      const EntryRun run{first};
      const auto count = std::min<idx_t>(last - first, kGroup);
      entries.template Lengths<ColumnOutput::NonZeroLength>(
        count, run, [&](idx_t i, uint64_t filled) IRS_FORCE_INLINE {
          found = filled != 0 ? found : run(i);
        });
      first = run(count);
    }
    return found;
  }

  uint32_t Lower(std::string_view key) {
    if (key.empty()) {
      return kFirstEntry;
    }
    return Bound([&](std::string_view v) { return v < key; });
  }

  uint32_t Upper(std::string_view key) {
    return Bound([&](std::string_view v) { return v <= key; });
  }

  EntryRange EqualRange(std::string_view key) {
    if (key.empty()) {
      const auto empty = EmptyEntry();
      return {empty, std::min(empty + 1, entries.header.entry_count)};
    }
    bool found = false;
    const auto entry = Bound([&](std::string_view v) {
      const auto order = v.compare(key);
      found = found || order == 0;
      return order < 0;
    });
    return {entry, entry + found};
  }

  bool Resolve(const duckdb::Expression& expr, FilterVerdicts& verdicts) {
    EntryRanges ranges;
    if (!Resolve(expr, ranges)) {
      bound = nullptr;
      return false;
    }
    Accept(std::move(ranges), verdicts);
    return true;
  }

  void Accept(EntryRanges ranges, FilterVerdicts& verdicts) const {
    if (!nullable && !ranges.empty() && ranges.front().lo == kFirstEntry) {
      ranges.front().lo = kNullEntry;
    }
    verdicts.Accept(ranges, entries.header.entry_count);
  }

  bool Resolve(const duckdb::Expression& expr, EntryRanges& out) {
    const uint32_t n = entries.header.entry_count;
    switch (expr.GetExpressionClass()) {
      case duckdb::ExpressionClass::BOUND_OPERATOR: {
        const auto& op = utils::downCast<duckdb::BoundOperatorExpression>(expr);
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
        return ResolveComparison(
          utils::downCast<duckdb::BoundFunctionExpression>(expr), out);
      case duckdb::ExpressionClass::BOUND_CONJUNCTION: {
        const auto& conjunction =
          utils::downCast<duckdb::BoundConjunctionExpression>(expr);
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
      const auto* value = StringConstant(
        utils::downCast<duckdb::BoundConstantExpression>(*child));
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
    return value &&
           (entries.header.sorted != 0 ||
            (!value->IsNull() && duckdb::StringValue::Get(*value).empty())) &&
           ResolveConstant(comparison, *value, out);
  }

  bool ResolveBound(const duckdb::Expression& expr,
                    std::shared_ptr<duckdb::DynamicFilterData> data,
                    EntryRanges& out) {
    const auto& fn = utils::downCast<duckdb::BoundFunctionExpression>(
      *duckdb::ExpressionFilter::GetOptionalFilterChild(expr));
    if (!duckdb::ExpressionFilter::IsSimpleFilterColumnRef(
          *fn.GetChildren()[0])) {
      return false;
    }
    Published<duckdb::Value>::Reader constant;
    constant.TryRefresh(data->Constant());
    if (!constant) {
      out = Normalize({{0, entries.header.entry_count}});
    } else if (!HoldsString(*constant)) {
      return false;
    } else {
      [[maybe_unused]] const bool resolved =
        ResolveConstant(data->comparison_type, *constant, out);
      SDB_ASSERT(resolved);
    }
    bound = std::move(data);
    bound_constant = constant;
    return true;
  }

  bool BoundMoved() const noexcept {
    return bound && !bound_constant.IsNewest(bound->Constant());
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
    if (key.empty()) {
      if (comparison == duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO) {
        comparison = duckdb::ExpressionType::COMPARE_EQUAL;
      } else if (comparison == duckdb::ExpressionType::COMPARE_GREATERTHAN) {
        comparison = duckdb::ExpressionType::COMPARE_NOTEQUAL;
      }
    }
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

  bool FilterContaining(const duckdb::Expression& expr,
                        FilterVerdicts& verdicts) {
    std::vector<duckdb::RawPredicate> predicates;
    if (!duckdb::CollectRawPredicates(expr, true, predicates) ||
        predicates.size() != 1) {
      return false;
    }
    const bool negated =
      predicates.front().kind == duckdb::RawPredicateKind::NOT_LIKE;
    predicates.front().kind = duckdb::RawPredicateKind::LIKE;
    const auto contains = duckdb::RawContains::TryCreate(predicates);
    const auto dict_count = entries.header.entry_count;
    if (!contains || dict_count == kFirstEntry) {
      return false;
    }
    entries.OpenFrames();
    auto* mask = verdicts.Mask(dict_count, negated);
    entries.ForEachContaining(contains->Needle(), [&](uint32_t e) {
      mask[e / 64] ^= uint64_t{1} << e % 64;
    });
    mask[0] &= ~uint64_t{1};
    if (!nullable) {
      mask[0] |= mask[0] >> kFirstEntry & 1;
    }
    verdicts.AcceptMask(dict_count);
    return true;
  }

  EntryFrames<Shape::Dictionary, Leaf> entries;
  bool uncut;
  bool nullable;
  ReadContext::CacheSlot cache_slot;
  uint32_t next_frame = 0;
  bool room;
  bool looked_up = false;
  std::optional<bool> second_read;
  std::shared_ptr<duckdb::DynamicFilterData> bound;
  Published<duckdb::Value>::Reader bound_constant;
};

template<typename LeafT, ColumnOutput O>
struct Outputs {
  using Leaf = LeafT;
  using Value = OutputValue<O>;
  static constexpr bool kSlices = O == ColumnOutput::Substring;
  static constexpr bool kFilters = !kSlices;
  static constexpr uint8_t kCounted = 1;
  static constexpr uint8_t kMeasured = 2;

  Outputs(const ColumnSegment& segment, duckdb::BufferHandle handle)
    : strings{segment, std::move(handle)},
      column{segment.column},
      type{column.Type(segment.type)},
      segment_bytes{segment.stats.Sum()} {}

  auto& Strings() noexcept { return strings; }

  const duckdb::LogicalType& Type() const noexcept { return type; }

  bool Ready() const noexcept { return static_cast<bool>(derived); }

  const std::shared_ptr<duckdb::DictionaryEntry>& Whole() {
    if (!derived) {
      DeriveAll();
    }
    return derived;
  }

  bool ReadsEncoded(const RowsAsked& asked) {
    return !kFromSizes<Leaf, O> && strings.ReadsEncoded(asked.few);
  }

  bool ServesWhole(const RowsAsked& asked) {
    return Ready() || (!kFromSizes<Leaf, O> && asked.Dense()) ||
           RowsPayWhole(asked);
  }

  bool RowsPayWhole(const RowsAsked& asked) {
    const auto& h = strings.entries.header;
    const uint64_t entries = h.entry_count;
    uint64_t rows = asked.Expected();
    if (kFromSizes<Leaf, O> && (rows * 2 >= entries || !strings.Ready())) {
      return rows * kGroup >= entries;
    }
    if (O == ColumnOutput::CharLength || !ReadsEncoded(asked)) {
      return (asked.decodes || strings.Ready()) &&
             (kReadsText<O> ? rows >= entries : rows * 2 >= entries) &&
             (O != ColumnOutput::CharLength || RowsHoldAllBytes(rows));
    }
    if (strings.WillBeCached() || !HeadsSave()) {
      return false;
    }
    if (h.frame_count == 0) {
      return true;
    }
    rows = Different(rows);
    if constexpr (kSlices) {
      const auto head = HeadBytes(h, column);
      return entries * (head + head / 2 + kSingleRowCost) <=
             ValuesCost(asked, rows);
    } else {
      return asked.decodes || LengthsPayWhole<Leaf>(h, rows);
    }
  }

  uint64_t Different(uint64_t rows) const noexcept {
    return counted != 0 ? rows * distinct / counted : rows;
  }

  uint64_t ValuesCost(const RowsAsked& asked, uint64_t rows) const noexcept {
    const auto& h = strings.entries.header;
    const uint64_t entries = h.entry_count;
    const uint64_t whole = h.raw_bytes + entries * kFrameRowCost;
    uint64_t read = whole;
    if (!asked.decodes) {
      read =
        strings.ReadsSingles(asked)
          ? rows * (h.raw_bytes / entries + kSingleRowCost)
          : std::min<uint64_t>(rows, h.frame_count) * whole / h.frame_count;
    }
    const auto cut = asked.Dense() ? entries : std::min(rows, entries);
    return read + cut * 2 * kFrameRowCost;
  }

  bool RowsHoldAllBytes(uint64_t rows) const noexcept {
    const auto& h = strings.entries.header;
    return !segment_bytes || rows * static_cast<uint64_t>(*segment_bytes) >=
                               h.raw_bytes * h.row_count;
  }

  bool HeadsSave() const noexcept {
    return !kSlices || text::HeadsSave(strings.entries.header, column);
  }

  bool FiltersAtOnce() const noexcept { return kFromSizes<Leaf, O> || Ready(); }

  std::vector<uint8_t>& Marks() {
    if (marks.empty()) {
      marks.assign(strings.entries.header.entry_count, 0);
    }
    return marks;
  }

  template<typename Entry>
  void CountEntries(const RowsAsked& asked, Entry entry_at) {
    if (asked.decodes || Ready() || !ReadsEncoded(asked)) {
      return;
    }
    auto* marked = Marks().data();
    for (idx_t i = 0; i < asked.count; ++i) {
      auto& mark = marked[entry_at(i)];
      distinct += (mark & kCounted) == 0;
      mark |= kCounted;
    }
    counted += asked.count;
  }

  void Measure(uint32_t first, uint32_t end) {
    strings.entries.template Lengths<O>(
      end - first, EntryRun{first},
      [measured = lengths.data() + first, marked = marks.data() + first](
        idx_t i, uint64_t length) IRS_FORCE_INLINE {
        measured[i] = static_cast<Value>(length);
        marked[i] |= kMeasured;
      });
  }

  template<typename Entry>
  void MeasureEntries(const RowsAsked& asked, Entry entry_at) {
    auto& entries = strings.entries;
    const auto* marked = Marks().data();
    lengths.resize(entries.header.entry_count);
    entries.OpenFrames();
    const bool singles =
      strings.ReadsSingles(asked) ||
      !LengthsPayWhole<Leaf>(entries.header, Different(asked.InBlock()));
    uint32_t frame = kNoFrame;
    for (idx_t i = 0; i < asked.count; ++i) {
      const auto entry = static_cast<uint32_t>(entry_at(i));
      if (entry == strings.kNullEntry || (marked[entry] & kMeasured) != 0) {
        continue;
      }
      if (singles) {
        Measure(entry, entry + 1);
      } else {
        entries.LocateFrame(entry, frame);
        Measure(entries.frames[frame].first_entry, entries.FrameEnd(frame));
      }
    }
  }

  void MeasureRest() {
    const auto& entries = strings.entries;
    for (uint32_t f = 0; f < entries.frames.size(); ++f) {
      const auto first = entries.frames[f].first_entry;
      const auto end = entries.FrameEnd(f);
      if (std::any_of(marks.data() + first, marks.data() + end,
                      [](uint8_t mark) { return (mark & kMeasured) == 0; })) {
        Measure(first, end);
      }
    }
  }

  IRS_FORCE_INLINE Value Length(idx_t entry) {
    Value length = 0;
    strings.entries.template Lengths<O>(
      1, EntryRun{static_cast<uint32_t>(entry)},
      [&](idx_t, uint64_t n)
        IRS_FORCE_INLINE { length = static_cast<Value>(n); });
    return length;
  }

  template<typename Entry>
  void DecodeForCache(idx_t rows, bool decodes, Entry entry_at) {
    if constexpr (!kFromSizes<Leaf, O>) {
      strings.DecodeForCache(rows, decodes, entry_at);
    }
  }

  template<bool kSurvivors = false, typename Entry, typename Row>
  void Write(const RowsAsked& asked, Entry entry_at, Row row_at,
             duckdb::Vector& result) {
    const auto write = [&](bool nullable, auto value_of) IRS_FORCE_INLINE {
      WriteOutputs<kSurvivors>(asked.count, asked.span, nullable, entry_at,
                               row_at, result, value_of);
    };
    if (!derived && RowsPayWhole(asked)) {
      DeriveAll(asked.few);
    }
    if (derived) {
      const auto& data = derived->data;
      if constexpr (kSlices) {
        ReferenceOnce(heap_reference, data, result);
      }
      write(strings.nullable,
            [values = duckdb::FlatVector::GetData<Value>(data)](idx_t code)
              IRS_FORCE_INLINE { return values[code]; });
      return;
    }
    if constexpr (kFromSizes<Leaf, O>) {
      if (!strings.Ready()) {
        write(true,
              [this](idx_t code) IRS_FORCE_INLINE { return Length(code); });
        return;
      }
    } else if constexpr (!kReadsText<O>) {
      if (ReadsEncoded(asked)) {
        MeasureEntries(asked, entry_at);
        write(true, [values = lengths.data()](idx_t code)
                      IRS_FORCE_INLINE { return values[code]; });
        return;
      }
    }
    strings.EnsureEntries(asked, entry_at);
    if constexpr (kSlices) {
      strings.entries.ReferenceHeap(result);
    }
    const auto* values = strings.entries.values;
    if constexpr (kReadsText<O>) {
      const auto bytes = column.TextBytes();
      for (idx_t i = 0; i < asked.count; ++i) {
        const auto& value = values[entry_at(i)];
        PrefetchText(value.GetData(),
                     std::min<uint64_t>(value.GetSize(), bytes));
      }
    }
    write(strings.nullable,
          [values, args = column.Args()](idx_t code)
            IRS_FORCE_INLINE { return OutputOf<O>(values[code], args); });
  }

  bool Resolve(const duckdb::Expression& expr, FilterVerdicts& verdicts) {
    auto comparison = expr.GetExpressionType();
    const auto length =
      duckdb::ExpressionFilter::TryGetColumnConstantComparison(
        utils::downCast<duckdb::BoundFunctionExpression>(expr), comparison);
    EntryRanges ranges;
    if (length->GetValue().GetValue<int64_t>() != 0 ||
        !strings.ResolveConstant(comparison, duckdb::Value{""}, ranges)) {
      return false;
    }
    strings.Accept(std::move(ranges), verdicts);
    return true;
  }

  bool BoundMoved() const noexcept { return false; }

  void FilterEveryEntry(const duckdb::Expression&,
                        duckdb::TableFilterState& filter_state,
                        FilterVerdicts& verdicts) {
    FilterValues(Whole()->data, strings.entries.header.entry_count,
                 filter_state, verdicts);
  }

  IRS_NO_INLINE void DeriveAll(bool few = false) {
    if constexpr (!kFromSizes<Leaf, O>) {
      if (!strings.ReadsEncoded(few) || !HeadsSave()) {
        strings.EnsureDictionary();
      }
    }
    const uint32_t n = strings.entries.header.entry_count;
    const auto first = strings.kFirstEntry;
    auto whole = duckdb::DictionaryVector::CreateReusableDictionary(type, n);
    auto* out = duckdb::FlatVector::GetDataMutable<Value>(whole->data);
    bool measured = false;
    if constexpr (!kReadsText<O>) {
      if (!lengths.empty()) {
        MeasureRest();
        std::copy(lengths.data() + first, lengths.data() + n, out + first);
        measured = true;
      }
    }
    if (!measured) {
      strings.entries.template Derive<O>(
        n - first, EntryRun{first}, column.Args(), whole->data, out + first);
    }
    out[strings.kNullEntry] = n > first ? out[first] : Value{};
    if (strings.nullable) {
      duckdb::FlatVector::ValidityMutable(whole->data)
        .SetInvalid(strings.kNullEntry);
    }
    derived = std::move(whole);
  }

  Outputs<Leaf, ColumnOutput::Values> strings;
  ScanColumn column;
  duckdb::LogicalType type;
  std::optional<duckdb::hugeint_t> segment_bytes;
  std::shared_ptr<duckdb::DictionaryEntry> derived;
  HeapReference heap_reference;
  std::vector<uint8_t> marks;
  ScratchVector<Value> lengths;
  uint64_t counted = 0;
  uint64_t distinct = 0;
};

template<typename Dictionary>
struct DictionaryScan final : SegmentScanState {
  using Leaf = typename Dictionary::Leaf;
  using Fetch = DictionaryFetch<Leaf>;
  using Entries = Outputs<Leaf, ColumnOutput::Values>;
  static constexpr Shape kShape = Shape::Dictionary;
  static constexpr ByteCodec kCodec = Leaf::kCodec;
  static constexpr bool kFilters = Dictionary::kFilters;
  static constexpr bool kDecodesWhole = true;
  static constexpr auto kValidity = CompressionValidity::NoValidityRequired;

  DictionaryScan(const ColumnSegment& segment, duckdb::BufferHandle handle)
    : dictionary{segment, std::move(handle)},
      code_frames{dictionary.Strings().entries.base,
                  dictionary.Strings().entries.header},
      dict_count{dictionary.Strings().entries.header.entry_count},
      streams{dictionary.Strings().entries.streams} {}

  const duckdb::SelectionVector& Codes(idx_t start, idx_t count) {
    if (!code_sel || code_sel_size < count) {
      code_sel_size = count;
      code_sel = std::make_shared<duckdb::SelectionVector>(count);
    }
    auto* codes = code_sel->data();
    code_frames.Visit([&](auto& reader) { reader.Read(start, count, codes); });
    duckdb::sel_t max_code = 0;
    for (idx_t i = 0; i < count; ++i) {
      max_code = std::max(max_code, codes[i]);
    }
    if (max_code >= dict_count) [[unlikely]] {
      ThrowCorrupted("text", "dictionary code is out of range");
    }
    batch_max = max_code;
    return *code_sel;
  }

  void ScanFlat(const ColumnScanState& state, duckdb::Vector& result,
                idx_t result_offset, idx_t count) {
    const auto& codes = Codes(state.GetPositionInSegment(), count);
    if (streams) {
      dictionary.Strings().EnsureThrough(batch_max);
    }
    const auto entry_at = [&](idx_t i) { return codes.get_index(i); };
    const auto asked =
      Ask(state, count, count, !streams && count * 2 >= STANDARD_VECTOR_SIZE);
    dictionary.CountEntries(asked, entry_at);
    dictionary.Write(
      asked, entry_at, [result_offset](idx_t i) { return result_offset + i; },
      result);
  }

  void ScanVector(const ColumnScanState& state, duckdb::Vector& result,
                  idx_t count) {
    if (count != STANDARD_VECTOR_SIZE || streams ||
        !dictionary.ServesWhole(Ask(state, count, count, true))) {
      ScanFlat(state, result, 0, count);
      return;
    }
    const auto& whole = dictionary.Whole();
    result.Dictionary(whole, Codes(state.GetPositionInSegment(), count), count);
  }

  void Select(const ColumnScanState& state, duckdb::Vector& result,
              idx_t result_offset, idx_t vector_count,
              const duckdb::SelectionVector& sel, idx_t sel_count,
              duckdb::ScanVectorType scan_type) {
    SDB_ASSERT(!streams);
    const bool flat = scan_type == duckdb::ScanVectorType::SCAN_FLAT_VECTOR;
    const bool decodes = state.across == AcrossBlocks::No
                           ? !flat && sel_count * 4 >= vector_count
                           : state.across == AcrossBlocks::Scanned &&
                               vector_count * 2 >= STANDARD_VECTOR_SIZE;
    const auto& codes = Codes(state.GetPositionInSegment(), vector_count);
    const auto entry_at = [&](idx_t i) { return codes.get_index(i); };
    if (state.across == AcrossBlocks::Scanned) {
      dictionary.DecodeForCache(vector_count, decodes, entry_at);
      if (sel_count == 0) {
        return;
      }
    }
    if (sel_count != vector_count) {
      code_sel->SliceInPlace(sel, sel_count);
    }
    const auto asked = Ask(state, sel_count, vector_count, decodes);
    dictionary.CountEntries(asked, entry_at);
    if (!flat && dictionary.ServesWhole(asked)) {
      result.Dictionary(dictionary.Whole(), codes, sel_count);
      return;
    }
    dictionary.Write(
      asked, entry_at, [result_offset](idx_t i) { return result_offset + i; },
      result);
  }

  void Filter(const ColumnScanState& state, duckdb::Vector& result,
              idx_t vector_count, duckdb::SelectionVector& sel,
              idx_t& sel_count, const duckdb::TableFilter& filter,
              duckdb::TableFilterState& filter_state) {
    SDB_ASSERT(!streams);
    const bool dense = sel_count * 4 >= vector_count;
    const bool every_entry = !filter_state.can_throw;
    const auto& expr = *utils::downCast<duckdb::ExpressionFilter>(filter).expr;
    if (verdicts.Empty() || dictionary.BoundMoved()) {
      if (!dictionary.Resolve(expr, verdicts)) {
        if (every_entry && (dict_count < kLazyFilterEntries || dense ||
                            dictionary.FiltersAtOnce())) {
          dictionary.FilterEveryEntry(expr, filter_state, verdicts);
        } else {
          verdicts.Defer(dict_count, dictionary.Strings().nullable);
        }
      }
    } else if (every_entry && verdicts.Lazy() && dense) {
      dictionary.FilterEveryEntry(expr, filter_state, verdicts);
    }
    const bool lazy = verdicts.Lazy();
    if (!lazy && verdicts.Matches() == 0) {
      sel_count = 0;
      return;
    }
    auto& strings = dictionary.Strings();
    if (state.strings_follow && strings.WillBeCached()) {
      strings.EnsureDictionary();
    }
    const bool every_row = !lazy && verdicts.Matches() == dict_count;
    if (every_row && state.filter_only) {
      return;
    }
    const auto& codes = Codes(state.GetPositionInSegment(), vector_count);
    if (lazy) {
      FilterTouchedEntries(state, expr, codes, vector_count, sel, sel_count,
                           filter_state);
    } else if (!every_row) {
      sel_count = verdicts.KeepAccepted(codes, sel, sel_count, vector_count);
    }
    if (state.filter_only) {
      return;
    }
    const auto asked =
      Ask(state, sel_count, vector_count,
          (strings.room || dense) && verdicts.Matches() * 4 >= dict_count);
    const auto entry_at = [&](idx_t i) {
      return codes.get_index(sel.get_index(i));
    };
    dictionary.CountEntries(asked, entry_at);
    if (dictionary.ServesWhole(asked)) {
      result.Dictionary(dictionary.Whole(), codes, vector_count);
      return;
    }
    if (const auto entry = verdicts.OnlyEntry(strings.nullable)) {
      dictionary.Write(
        {.count = 1, .span = vector_count}, [&](idx_t) { return *entry; },
        [](idx_t i) { return i; }, result);
      result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
      duckdb::FlatVector::SetSize(result, duckdb::count_t(vector_count));
      return;
    }
    dictionary.template Write<true>(
      asked, entry_at, [&](idx_t i) { return sel.get_index(i); }, result);
  }

  void FilterTouchedEntries(const ColumnScanState& state,
                            const duckdb::Expression& expr,
                            const duckdb::SelectionVector& codes, idx_t span,
                            duckdb::SelectionVector& rows, idx_t& count,
                            duckdb::TableFilterState& filter_state) {
    const duckdb::SelectionVector every_row;
    const auto& listed = count == span ? every_row : rows;
    if (const auto pending = verdicts.Unfiltered(codes, listed, count);
        !pending.empty()) {
      duckdb::Vector candidates{dictionary.Type(), pending.size()};
      dictionary.Write(
        Ask(state, pending.size(), span, false),
        [&](idx_t i) { return pending[i]; }, [](idx_t i) { return i; },
        candidates);
      duckdb::FlatVector::SetSize(candidates, pending.size());
      duckdb::SelectionVector kept;
      idx_t kept_count = pending.size();
      FilterSelection(kept, candidates, filter_state, pending.size(),
                      kept_count);
      verdicts.AcceptPending(kept, kept_count);
    }
    count = verdicts.KeepAccepted(codes, rows, count, span);
    if (!filter_state.can_throw && verdicts.MostlyFiltered(dict_count)) {
      dictionary.FilterEveryEntry(expr, filter_state, verdicts);
    }
  }

  RowsAsked Ask(const ColumnScanState& state, idx_t count, idx_t span,
                bool decodes) noexcept {
    return {
      .count = count,
      .span = span,
      .rest = dictionary.Strings().entries.header.row_count -
              state.GetPositionInSegment(),
      .seen = std::max(state.rows_expected, state.rows_read + count),
      .decodes = decodes,
      .few = state.across == AcrossBlocks::Gathered,
    };
  }

  Dictionary dictionary;
  RowCodes code_frames;
  uint32_t dict_count;
  bool streams;
  duckdb::sel_t batch_max = 0;
  std::shared_ptr<duckdb::SelectionVector> code_sel;
  idx_t code_sel_size = 0;
  FilterVerdicts verdicts;
};

template<typename Leaf, ColumnOutput O>
inline constexpr DecompressionFunction kDictionaryOutput = [] consteval {
  using Scan = DictionaryScan<Outputs<Leaf, O>>;
  auto f =
    kCommonOutput<DictionaryScan<Outputs<Leaf, ColumnOutput::Values>>, O>;
  f.init_scan = InitScan<Scan>;
  f.scan = ScanVector<Scan>;
  f.select = Select<Scan>;
  if constexpr (Scan::kFilters) {
    f.filter = Filter<Scan>;
  }
  return f;
}();

template<typename Leaf>
inline constexpr OutputFunctions
  kStringOutputs<DictionaryScan<Outputs<Leaf, ColumnOutput::Values>>> =
    TablesOf([]<ColumnOutput O>() { return &kDictionaryOutput<Leaf, O>; });

}  // namespace irs::codecs::text
