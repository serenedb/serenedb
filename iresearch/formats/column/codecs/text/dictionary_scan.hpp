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
#include <atomic>
#include <bit>
#include <bitset>
#include <cstring>
#include <iresearch/common/bit_utils.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/vector/dictionary_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/dictionary_block.hpp"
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

  numeric::RunsReader<uint32_t>* Runs() noexcept {
    return _runs ? &*_runs : nullptr;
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

  FetchFrames<Leaf> frames;
  bool room = false;
  std::optional<RowCodes> code_frames;
};

class FilterVerdicts {
 public:
  bool Empty() const noexcept { return _verdicts.empty() && !_ranged; }
  bool Lazy() const noexcept { return _lazy; }
  idx_t Matches() const noexcept { return _matches; }

  void Accept(std::span<const EntryRange> ranges, uint32_t entries) {
    _lazy = false;
    _ranged = ranges.size() <= 1;
    if (_ranged) {
      _range = ranges.empty() ? EntryRange{} : ranges.front();
      _matches = _range.hi - _range.lo;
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

  idx_t DropRejected(std::span<uint32_t> counts) const {
    idx_t dropped = 0;
    if (_ranged) {
      for (const auto part :
           {counts.first(_range.lo), counts.subspan(_range.hi)}) {
        dropped += absl::c_accumulate(part, idx_t{0});
        absl::c_fill(part, 0);
      }
      return dropped;
    }
    for (size_t e = 0; e < counts.size(); ++e) {
      const uint32_t rejected = _verdicts[e] == kAccepted ? 0 : counts[e];
      dropped += rejected;
      counts[e] -= rejected;
    }
    return dropped;
  }

  idx_t KeepAccepted(const duckdb::SelectionVector& codes,
                     duckdb::SelectionVector& rows, idx_t count,
                     idx_t span) const {
    if (_ranged) {
      SDB_ASSERT(_matches != 0);
      return KeepIf(
        codes, rows, count, span,
        InRange{.lo = _range.lo, .span = _range.hi - _range.lo - 1});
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
  static constexpr uint8_t kPending = 3;

  std::vector<uint8_t> _verdicts;
  std::vector<uint32_t> _pending;
  EntryRange _range{};
  idx_t _matches = 0;
  uint64_t _filtered = 0;
  uint64_t _accepted_bits = 0;
  bool _lazy = false;
  bool _ranged = false;
};

template<typename Leaf>
struct DictionaryScan final : DictionaryBlock {
  using Fetch = DictionaryFetch<Leaf>;
  static constexpr Shape kShape = Shape::Dictionary;
  static constexpr ByteCodec kCodec = Leaf::kCodec;
  static constexpr bool kDecodesWhole = true;
  static constexpr auto kValidity = CompressionValidity::NoValidityRequired;
  static constexpr uint32_t kNullEntry = 0;
  static constexpr uint32_t kFirstEntry =
    EntryFrames<Shape::Dictionary, Leaf>::kFirstEntry;
  static constexpr bool kReadsRows =
    requires(Leaf& leaf, EntryFrames<Shape::Dictionary, Leaf>& entries) {
      leaf.EnsureRow(entries, uint32_t{}, uint32_t{});
    };

  DictionaryScan(const ColumnSegment& segment, duckdb::BufferHandle handle)
    : DictionaryScan{segment, std::move(handle),
                     CachedDictionary(segment.cache_slot)} {}

  DictionaryScan(const ColumnSegment& segment, duckdb::BufferHandle handle,
                 const std::shared_ptr<DecodedDictionary>& cached)
    : entries{segment, std::move(handle), !cached},
      nullable{segment.stats.CanHaveNull()},
      cache_slot{segment.cache_slot},
      room{duckdb::GlobalObjectCache::Get().CanAdmit(
        segment.cache_slot.cache, DictionaryBytes(entries.header))},
      code_frames{entries.base, entries.header} {
    if (cached) {
      AdoptDictionary(*cached);
      return;
    }
    entries.values[kNullEntry] = string_t{};
    if (nullable) {
      duckdb::FlatVector::ValidityMutable(entries.dictionary->data)
        .SetInvalid(kNullEntry);
    }
    full = entries.frames.empty();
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
    full = true;
  }

  void EnsureDictionary() {
    if (full) {
      return;
    }
    if (const auto cached = CachedDictionary(cache_slot)) {
      AdoptDictionary(*cached);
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
    auto& cache = duckdb::GlobalObjectCache::Get();
    if (cache.CanAdmit(cache_slot.cache, bytes)) {
      cache.Put(cache_slot.cache,
                SegmentCacheKey(cache_slot.cache_id, cache_slot.file_offset),
                std::make_shared<DecodedDictionary>(entries.dictionary, bytes));
    }
  }

  template<typename Entry>
  void EnsureEach(idx_t count, Entry entry_at) {
    if (full) {
      return;
    }
    entries.EnsureEach(count, entry_at);
    if (entries.Complete()) {
      Admit();
    }
  }

  template<typename Entry>
  void EnsureEntries(idx_t count, idx_t span, Entry entry_at) {
    if constexpr (kReadsRows) {
      const auto& h = entries.header;
      if (!full && !room &&
          uint64_t{count} * h.row_count * kMeanChainWalk <=
            uint64_t{span} * h.entry_count) {
        entries.EnsureRows(count, entry_at);
        return;
      }
    }
    EnsureEach(count, entry_at);
  }

  void EnsureCodes(const duckdb::SelectionVector& codes, idx_t count,
                   idx_t span) {
    EnsureEntries(count, span, [&](idx_t i) { return codes.get_index(i); });
  }

  FoundEntry Find(std::string_view key) {
    return Find(key, kFirstEntry, entries.header.entry_count);
  }

  FoundEntry Find(std::string_view key, uint32_t first, uint32_t end) {
    if constexpr (requires { entries.leaf->Find(entries, key, first, end); }) {
      if (!full) {
        return entries.leaf->Find(entries, key, first, end);
      }
    } else {
      EnsureDictionary();
    }
    const auto lower = static_cast<uint32_t>(PartitionIndex(
      first, end, [&](size_t e) { return entries.values[e].AsView() < key; }));
    return {.lower = lower,
            .equal = lower < end && entries.values[lower].AsView() == key};
  }

  void FindSorted(std::span<const string_t> keys, uint32_t first, uint32_t end,
                  uint32_t* found) {
    if (keys.empty()) {
      return;
    }
    const auto middle = keys.size() / 2;
    const auto entry = first == end ? FoundEntry{.lower = end}
                                    : Find(keys[middle].AsView(), first, end);
    found[middle] = entry.equal ? entry.lower : 0;
    FindSorted(keys.first(middle), first, entry.lower, found);
    FindSorted(keys.subspan(middle + 1), entry.Upper(), end,
               found + middle + 1);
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
        return entries.header.sorted != 0 &&
               ResolveComparison(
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
        const auto found = Find(duckdb::StringValue::Get(*value));
        ranges.push_back({found.lower, found.Upper()});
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
    } else if (constant->type().id() != duckdb::LogicalTypeId::VARCHAR) {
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
    const auto found = Find(duckdb::StringValue::Get(value));
    const auto lower = found.lower;
    const auto upper = found.Upper();
    switch (comparison) {
      case duckdb::ExpressionType::COMPARE_EQUAL:
        out = Normalize({{lower, upper}});
        break;
      case duckdb::ExpressionType::COMPARE_NOTEQUAL:
        out = Normalize({{1, lower}, {upper, n}});
        break;
      case duckdb::ExpressionType::COMPARE_LESSTHAN:
        out = Normalize({{1, lower}});
        break;
      case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
        out = Normalize({{1, upper}});
        break;
      case duckdb::ExpressionType::COMPARE_GREATERTHAN:
        out = Normalize({{upper, n}});
        break;
      default:
        out = Normalize({{lower, n}});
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

  void WriteCodes(duckdb::Vector& result, idx_t result_offset,
                  const duckdb::SelectionVector& codes, idx_t count) {
    entries.ReferenceHeap(result);
    auto writer =
      duckdb::FlatVector::Writer<string_t>(result, count, result_offset);
    for (idx_t i = 0; i < count; ++i) {
      const auto code = codes.get_index(i);
      if (code == 0) {
        writer.WriteNull();
      } else {
        writer.WriteStringRef(entries.values[code]);
      }
    }
  }

  void ScanFlat(duckdb::Vector& result, idx_t result_offset, idx_t start,
                idx_t count) {
    const auto& codes = Codes(start, count);
    if (!full) {
      if (entries.streams) {
        if constexpr (Sorted(Leaf::kCodec)) {
          EnsureDictionary();
        } else {
          EnsureThrough(batch_max);
        }
      } else if (count * 2 >= STANDARD_VECTOR_SIZE) {
        EnsureDictionary();
      } else {
        EnsureCodes(codes, count, count);
      }
    }
    WriteCodes(result, result_offset, codes, count);
  }

  void ScanVector(duckdb::Vector& result, idx_t start, idx_t count) {
    if (count != STANDARD_VECTOR_SIZE || entries.streams) {
      ScanFlat(result, 0, start, count);
      return;
    }
    EnsureDictionary();
    result.Dictionary(entries.dictionary, Codes(start, count), count);
  }

  void EnsureThrough(uint32_t code) {
    if (code < entries.kFirstEntry) {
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

  void Select(duckdb::Vector& result, idx_t result_offset, idx_t start,
              idx_t vector_count, const duckdb::SelectionVector& sel,
              idx_t sel_count, duckdb::ScanVectorType scan_type) {
    SDB_ASSERT(!entries.streams);
    if (scan_type == duckdb::ScanVectorType::SCAN_FLAT_VECTOR ||
        (!full && sel_count * 4 < vector_count)) {
      const auto& codes = Codes(start, vector_count, sel, sel_count);
      EnsureCodes(codes, sel_count, vector_count);
      WriteCodes(result, result_offset, codes, sel_count);
      return;
    }
    EnsureDictionary();
    result.Dictionary(entries.dictionary,
                      Codes(start, vector_count, sel, sel_count), sel_count);
  }

  void Judge(const duckdb::TableFilter& filter,
             duckdb::TableFilterState& filter_state, bool dense) {
    const auto dict_count = entries.header.entry_count;
    const bool every_entry = !filter_state.can_throw;
    if (verdicts.Empty() || BoundMoved()) {
      if (EntryRanges ranges; Resolve(
            *utils::downCast<duckdb::ExpressionFilter>(filter).expr, ranges)) {
        verdicts.Accept(ranges, dict_count);
      } else {
        bound = nullptr;
        if (every_entry && (dict_count < kLazyFilterEntries || dense)) {
          FilterEveryEntry(filter_state);
        } else {
          verdicts.Defer(dict_count, nullable);
        }
      }
    } else if (every_entry && verdicts.Lazy() && dense) {
      FilterEveryEntry(filter_state);
    }
  }

  void Filter(duckdb::Vector& result, idx_t start, idx_t vector_count,
              duckdb::SelectionVector& sel, idx_t& sel_count,
              const duckdb::TableFilter& filter,
              duckdb::TableFilterState& filter_state) {
    SDB_ASSERT(!entries.streams);
    const auto dict_count = entries.header.entry_count;
    const bool dense = sel_count * 4 >= vector_count;
    Judge(filter, filter_state, dense);
    if (!verdicts.Lazy() && verdicts.Matches() == 0) {
      sel_count = 0;
      return;
    }
    const auto& codes = Codes(start, vector_count);
    if (verdicts.Lazy()) {
      FilterTouchedEntries(codes, vector_count, sel, sel_count, filter_state);
    } else if (verdicts.Matches() != dict_count) {
      sel_count = verdicts.KeepAccepted(codes, sel, sel_count, vector_count);
    }
    if (!full && (room || dense) && verdicts.Matches() * 4 >= dict_count) {
      EnsureDictionary();
    }
    if (full) {
      result.Dictionary(entries.dictionary, codes, vector_count);
      return;
    }
    ScanFiltered(result, codes, vector_count, sel, sel_count);
  }

  void ScanFiltered(duckdb::Vector& result,
                    const duckdb::SelectionVector& codes, idx_t count,
                    const duckdb::SelectionVector& rows, idx_t row_count) {
    EnsureEntries(row_count, count,
                  [&](idx_t i) { return codes.get_index(rows.get_index(i)); });
    entries.ReferenceHeap(result);
    auto* out = duckdb::FlatVector::GetDataMutable<string_t>(result);
    auto& validity = duckdb::FlatVector::ValidityMutable(result);
    validity.SetAllInvalid(count);
    for (idx_t i = 0; i < row_count; ++i) {
      const auto row = rows.get_index(i);
      if (const auto code = codes.get_index(row); code != 0) {
        out[row] = entries.values[code];
        validity.SetValid(row);
      }
    }
  }

  void FilterEveryEntry(duckdb::TableFilterState& filter_state) {
    const auto dict_count = entries.header.entry_count;
    EnsureDictionary();
    duckdb::SelectionVector dict_sel;
    idx_t filter_count = dict_count;
    FilterSelection(dict_sel, entries.dictionary->data, filter_state,
                    dict_count, filter_count);
    verdicts.Accept(dict_sel, filter_count, dict_count);
  }

  void FilterTouchedEntries(const duckdb::SelectionVector& codes, idx_t span,
                            duckdb::SelectionVector& rows, idx_t& count,
                            duckdb::TableFilterState& filter_state) {
    const duckdb::SelectionVector every_row;
    const auto& listed = count == span ? every_row : rows;
    if (const auto pending = verdicts.Unfiltered(codes, listed, count);
        !pending.empty()) {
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
      FilterSelection(kept, candidates, filter_state, pending.size(),
                      kept_count);
      verdicts.AcceptPending(kept, kept_count);
    }
    count = verdicts.KeepAccepted(codes, rows, count, span);
    if (!filter_state.can_throw &&
        verdicts.MostlyFiltered(entries.header.entry_count)) {
      FilterEveryEntry(filter_state);
    }
  }

  uint32_t EntryCount() const noexcept final {
    return entries.header.entry_count;
  }

  void CountRows(idx_t start, idx_t count, const duckdb::SelectionVector* rows,
                 idx_t row_count, uint32_t* counts) final {
    const auto add = [&](uint32_t code, uint32_t length) {
      if (code >= EntryCount()) [[unlikely]] {
        ThrowCorrupted("text", "dictionary code is out of range");
      }
      counts[code] += length;
    };
    if (rows && row_count * (STANDARD_VECTOR_SIZE / kSparseRows) <= count) {
      code_frames.Visit([&](auto& codes) {
        for (idx_t i = 0; i < row_count; ++i) {
          const auto next =
            i + 1 < row_count ? start + rows->get_index(i + 1) : kNoRow;
          add(codes.Fetch(start + rows->get_index(i), next), 1);
        }
      });
      return;
    }
    if (auto* runs = rows ? nullptr : code_frames.Runs()) {
      runs->VisitRuns(start, count, add);
      return;
    }
    UnpackCodes(start, count);
    const auto* codes = code_sel->data();
    if (rows) {
      for (idx_t i = 0; i < row_count; ++i) {
        ++counts[codes[rows->get_index(i)]];
      }
    } else {
#pragma clang loop unroll_count(8)
      for (idx_t i = 0; i < count; ++i) {
        ++counts[codes[i]];
      }
    }
  }

  idx_t FilterEntries(const duckdb::TableFilter& filter,
                      duckdb::TableFilterState& filter_state) final {
    Judge(filter, filter_state, true);
    return verdicts.Matches();
  }

  idx_t DropRejected(std::span<uint32_t> counts) const final {
    return verdicts.DropRejected(counts.first(EntryCount()));
  }

  template<typename Entry>
  bool TouchesHalf(idx_t count, Entry entry_at) const {
    uint64_t bytes = 0;
    uint32_t end = kFirstEntry;
    for (idx_t i = 0; i < count; ++i) {
      const auto e = static_cast<uint32_t>(entry_at(i));
      if (e >= end) {
        const auto f = entries.FrameOf(e);
        end = entries.FrameEnd(f);
        bytes += entries.frames[f].raw_len;
      }
    }
    return 2 * bytes >= entries.header.raw_bytes;
  }

  void ReadEntries(const duckdb::SelectionVector& codes, idx_t count,
                   duckdb::Vector& result) final {
    const auto entry_at = [&](idx_t i) { return codes.get_index(i); };
    const uint64_t span = entry_at(count - 1) - entry_at(0) + 1;
    const bool sparse =
      entries.decoded_count == 0 && count * kChainRestart <= span;
    const bool singly = sparse && Sorted(Leaf::kCodec);
    if (!full && room && !singly && TouchesHalf(count, entry_at)) {
      EnsureDictionary();
    }
    if (full || !sparse) {
      EnsureEach(count, entry_at);
      WriteCodes(result, 0, codes, count);
      return;
    }
    const idx_t nulls = entry_at(0) == kNullEntry;
    if (nulls != 0) {
      duckdb::FlatVector::SetNull(result, 0, true);
    }
    entries.sparse_frame = kNoFrame;
    entries.leaf->Select(
      entries, result, nulls, count - nulls,
      [&](idx_t i) { return entry_at(nulls + i); }, kFirstEntry, EntryCount());
  }

  void FindEntries(std::span<const string_t> keys,
                   std::span<const uint8_t> counts, uint8_t most,
                   uint32_t* found) final {
    if (entries.header.sorted != 0) {
      FindSorted(keys, kFirstEntry, EntryCount(), found);
      return;
    }
    EnsureDictionary();
    std::fill_n(found, keys.size(), 0);
    std::bitset<256> sizes;
    for (const auto& key : keys) {
      sizes.set(key.GetSize() % sizes.size());
    }
    for (uint32_t e = kFirstEntry; e < EntryCount(); ++e) {
      const auto& value = entries.values[e];
      if (counts[e] == 0 || counts[e] > most ||
          !sizes.test(value.GetSize() % sizes.size())) {
        continue;
      }
      const auto at = PartitionIndex(0, keys.size(),
                                     [&](size_t i) { return keys[i] < value; });
      if (at < keys.size() && keys[at] == value) {
        found[at] = e;
      }
    }
  }

  void UnpackCodes(idx_t start, idx_t count) {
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
    if (max_code >= entries.header.entry_count) [[unlikely]] {
      ThrowCorrupted("text", "dictionary code is out of range");
    }
    batch_max = max_code;
  }

  EntryFrames<Shape::Dictionary, Leaf> entries;
  bool nullable;
  ReadContext::CacheSlot cache_slot;
  duckdb::sel_t batch_max = 0;
  uint32_t next_frame = 0;
  bool room;
  bool full = false;
  std::shared_ptr<duckdb::SelectionVector> code_sel;
  idx_t code_sel_size = 0;
  RowCodes code_frames;
  FilterVerdicts verdicts;
  std::shared_ptr<duckdb::DynamicFilterData> bound;
  Published<duckdb::Value>::Reader bound_constant;
};

}  // namespace irs::codecs::text
