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

#include <absl/algorithm/container.h>
#include <absl/numeric/int128.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/distinct_rows.hpp"
#include "iresearch/formats/column/codecs/number_config.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/statistics/numeric_sum.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/encoding/kept_entries.hpp"
#include "iresearch/utils/encoding/number_estimate.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
#include "iresearch/utils/encoding/sampling.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace irs::codecs {
namespace {

using duckdb::idx_t;
using duckdb::ScanVectorType;
using encoding::kBlockRows;

using Wide = unsigned __int128;

template<typename T>
struct WideFields {
  static constexpr size_t kFields = 2;
  static constexpr Wide kBias =
    std::is_same_v<T, duckdb::hugeint_t> ? Wide{1} << 127 : Wide{0};

  static Wide Ordered(const T& value) noexcept {
    return (Wide{static_cast<uint64_t>(value.upper)} << 64 | value.lower) ^
           kBias;
  }

  static WideFields Of(std::span<const T> values) noexcept {
    WideFields fields{std::numeric_limits<Wide>::max()};
    for (const auto& value : values) {
      fields.base = std::min(fields.base, Ordered(value));
    }
    return fields;
  }

  static WideFields Take(encoding::PartCursor& in) {
    return {encoding::ReadAs<Wide>(in.Take(sizeof(Wide)))};
  }

  void Put(encoding::Buffer& out) const { encoding::PutAs(out, base); }

  uint64_t Field(const T& value, size_t field) const noexcept {
    return static_cast<uint64_t>((Ordered(value) - base) >> 64 * field);
  }

  T Join(const std::array<const uint64_t*, kFields>& fields,
         size_t at) const noexcept {
    const Wide value =
      ((Wide{fields[1][at]} << 64 | fields[0][at]) + base) ^ kBias;
    T out;
    out.lower = static_cast<uint64_t>(value);
    out.upper =
      static_cast<decltype(out.upper)>(static_cast<uint64_t>(value >> 64));
    return out;
  }

  Wide base = 0;
};

template<>
struct WideFields<duckdb::interval_t> {
  static constexpr size_t kFields = 3;
  static constexpr uint64_t kSign = uint64_t{1} << 63;

  static WideFields Of(std::span<const duckdb::interval_t>) noexcept {
    return {};
  }

  static WideFields Take(encoding::PartCursor&) noexcept { return {}; }

  void Put(encoding::Buffer&) const noexcept {}

  uint64_t Field(const duckdb::interval_t& value, size_t field) const noexcept {
    const int64_t part = field == 0   ? int64_t{value.months}
                         : field == 1 ? int64_t{value.days}
                                      : value.micros;
    return static_cast<uint64_t>(part) ^ kSign;
  }

  duckdb::interval_t Join(const std::array<const uint64_t*, kFields>& fields,
                          size_t at) const noexcept {
    const auto part = [&](size_t field) {
      return static_cast<int64_t>(fields[field][at] ^ kSign);
    };
    duckdb::interval_t out;
    out.months = static_cast<int32_t>(part(0));
    out.days = static_cast<int32_t>(part(1));
    out.micros = part(2);
    return out;
  }
};

template<typename T>
class WideValues {
 public:
  WideValues(encoding::PartCursor in, const ColumnSegment& segment)
    : WideValues{in, segment.list.size} {}

  WideValues(encoding::PartCursor& in, size_t size)
    : _fields{WideFields<T>::Take(in)} {
    for (auto& numbers : _numbers) {
      numbers.emplace(encoding::OpenNumbers<uint64_t>(in, size));
    }
  }

  encoding::Numbers<uint64_t>& First() noexcept { return **_numbers.front(); }

  size_t Size() const noexcept { return (*_numbers.front())->Size(); }

  size_t SameUntil(size_t index) {
    size_t end = Size();
    for (const auto& numbers : _numbers) {
      end = std::min(end, (*numbers)->SameUntil(index));
    }
    return end;
  }

  void Runs(size_t block, uint64_t* starts, T* values) {
    using encoding::kMaskWords;
    using Words = std::array<uint64_t, kMaskWords + 1>;
    std::array<Words, kFields> changes;
    std::array<std::array<uint64_t, kBlockRows + encoding::kRunsRoom>, kFields>
      stored;
    std::array<const uint64_t*, kFields> fields;
    std::fill_n(starts, kMaskWords, 0);
    for (size_t field = 0; field != kFields; ++field) {
      (*_numbers[field])
        ->Runs(block, changes[field].data(), stored[field].data());
      fields[field] = stored[field].data();
      for (size_t word = 0; word != kMaskWords; ++word) {
        starts[word] |= changes[field][word];
      }
    }
    *values++ = _fields.Join(fields, 0);
    for (size_t word = 0; word != kMaskWords; ++word) {
      ForEachSetBit(starts[word], [&](uint32_t row) {
        for (size_t field = 0; field != kFields; ++field) {
          fields[field] += changes[field][word] >> row & 1;
        }
        *values++ = _fields.Join(fields, 0);
      });
    }
  }

  void Copy(uint64_t first, idx_t count, T* out) {
    ForEachPiece(first, count, [&](const Piece& piece) {
      const auto fields = Block(piece.block);
      for (idx_t i = 0; i < piece.rows; ++i) {
        out[piece.done + i] = _fields.Join(fields, piece.at + i);
      }
    });
  }

  T At(size_t at) {
    std::array<uint64_t, kFields> values;
    std::array<const uint64_t*, kFields> fields;
    for (size_t field = 0; field != kFields; ++field) {
      values[field] = (*_numbers[field])->At(at);
      fields[field] = &values[field];
    }
    return _fields.Join(fields, 0);
  }

  template<typename At, typename To>
  void Pick(uint64_t block, idx_t count, At at, To to) {
    const auto fields = Block(block);
    for (idx_t i = 0; i != count; ++i) {
      to(i, _fields.Join(fields, at(i)));
    }
  }

  void Describe(std::string& out) const {
    for (size_t field = 0; field != kFields; ++field) {
      out += field == 0 ? "" : ", ";
      (*_numbers[field])->Describe(out);
    }
  }

 private:
  static constexpr size_t kFields = WideFields<T>::kFields;

  std::array<const uint64_t*, kFields> Block(uint64_t block) {
    std::array<const uint64_t*, kFields> fields;
    for (size_t field = 0; field != kFields; ++field) {
      fields[field] = _numbers[field]->Block(block);
    }
    return fields;
  }

  WideFields<T> _fields;
  std::array<std::optional<encoding::NumberCursor<uint64_t>>, kFields> _numbers;
};

template<typename T>
class WideScan final : public SegmentScanState {
 public:
  explicit WideScan(const ColumnSegment& segment) : _bytes{segment.PinPart()} {
    auto in = _bytes.Cursor();
    const auto head = PartHead::Take(in);
    if (head.dictionary) {
      _entries = in.ReadVarint();
      encoding::CheckPart(_entries != 0 && _entries <= segment.count);
      _codes.emplace(encoding::OpenNumbers<uint32_t>(in, segment.count));
      _nulls.Open(head.nulls, &**_codes, in, segment.count);
      _values.emplace(in, _entries);
    } else {
      _values.emplace(in, segment.count);
      _nulls.Open(head.nulls, &_values->First(), in, segment.count);
    }
    in.CheckEnd();
  }

  void Read(uint64_t first, idx_t count, duckdb::Vector& result, idx_t offset) {
    auto* const out =
      duckdb::FlatVector::GetDataMutableUnsafe<T>(result) + offset;
    if (_codes) {
      const auto* const table = Table();
      ForEachPiece(first, count, [&](const Piece& piece) {
        const auto* const codes = _codes->Block(piece.block) + piece.at;
        for (idx_t i = 0; i < piece.rows; ++i) {
          out[piece.done + i] = table[codes[i]];
        }
      });
    } else {
      _values->Copy(first, count, out);
    }
    _nulls.ReadValidity(first, count, result, offset);
  }

  void ReadNulls(uint64_t first, idx_t count, duckdb::Vector& result) {
    _nulls.ReadValidity(first, count, result, 0);
  }

  template<RowOrder Order, typename RowOf, typename ToOf>
  void Pick(idx_t count, duckdb::Vector& result, RowOf row_of, ToOf to_of) {
    auto* const out = duckdb::FlatVector::GetDataMutableUnsafe<T>(result);
    auto& validity = duckdb::FlatVector::ValidityMutable(result);
    const auto pick = [&](uint64_t block, idx_t from, idx_t end) {
      const auto at = [&](idx_t i) IRS_FORCE_INLINE {
        return row_of(from + i) % kBlockRows;
      };
      if (_codes) {
        _codes->Pick(block, end - from, at, [&](idx_t i, uint32_t code) {
          out[to_of(from + i)] = Entry(code);
        });
      } else {
        _values->Pick(block, end - from, at, [&](idx_t i, const T& value) {
          out[to_of(from + i)] = value;
        });
      }
      if (const auto* const valid = _nulls.Valid(block)) {
        PickNulls(valid, from, end, row_of, to_of, validity);
      }
    };
    if constexpr (Order == RowOrder::Ascending) {
      ForEachBlockInOrder(count, row_of, pick);
    } else {
      ForEachBlockOf(count, row_of, pick);
    }
  }

  void Filter(const ColumnSegment& segment, uint64_t first, idx_t count,
              duckdb::Vector& result, duckdb::SelectionVector& sel,
              idx_t& sel_count, duckdb::TableFilterState& state,
              uint64_t candidates, bool bound_moves, bool filter_only) {
    result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
    const auto pick = [&] {
      const auto* const rows = sel.data();
      Pick<RowOrder::Ascending>(
        sel_count, result,
        [first, rows](idx_t i) IRS_FORCE_INLINE { return first + rows[i]; },
        [rows](idx_t i) IRS_FORCE_INLINE { return idx_t{rows[i]}; });
    };
    if (bound_moves || !Judge(segment, *state.executor, candidates)) {
      if (sel_count * 2 < count) {
        pick();
      } else {
        Read(first, count, result, 0);
      }
      FilterRows(sel, result, state, count, sel_count);
      return;
    }
    KeepRows(first, count, sel, sel_count);
    if (filter_only || sel_count == 0) {
      return;
    }
    if (sel_count == count) {
      Read(first, count, result, 0);
    } else {
      pick();
    }
  }

  uint64_t MarkChanges(uint64_t first, uint32_t rows, uint64_t* changes) {
    return _codes ? _runs_of_codes.Mark(**_codes, first, rows, changes)
                  : _runs.Mark(*_values, first, rows, changes);
  }

  uint64_t RepeatRuns(const uint64_t* changes, idx_t count,
                      duckdb::Vector& result, idx_t offset) {
    const auto rows = static_cast<uint32_t>(count);
    auto* const out =
      duckdb::FlatVector::GetDataMutableUnsafe<T>(result) + offset;
    if (!_codes) {
      return _runs.Repeat(changes, rows, out);
    }
    std::array<uint32_t, STANDARD_VECTOR_SIZE> codes;
    const auto run_end = _runs_of_codes.Repeat(changes, rows, codes.data());
    const auto* const table = Table();
    for (idx_t i = 0; i != count; ++i) {
      out[i] = table[codes[i]];
    }
    return run_end;
  }

  void Describe(std::string& out) const {
    out += _nulls.Apart() ? "nulls+" : "";
    if (_codes) {
      absl::StrAppend(&out, "dict", _entries, "(");
      (*_codes)->Describe(out);
      out += ", ";
    }
    out += "wide(";
    _values->Describe(out);
    out += _codes ? "))" : ")";
  }

 private:
  const T* Table() {
    if (_table.empty()) {
      _table.resize(_entries);
      _values->Copy(0, _entries, _table.data());
    }
    return _table.data();
  }

  T Entry(uint32_t code) {
    constexpr size_t kPrice = 32;
    return _table.empty() && (_taken += kPrice) < _entries ? _values->At(code)
                                                           : Table()[code];
  }

  bool Judge(const ColumnSegment& segment, duckdb::FilterExecutor& executor,
             uint64_t candidates) {
    if (!_codes) {
      return false;
    }
    if (_kept.Known()) {
      return true;
    }
    if (candidates * 2 < _entries) {
      return false;
    }
    const auto* const table = Table();
    std::vector<uint64_t> kept(_entries / 64 + 1);
    duckdb::Vector batch{segment.type, STANDARD_VECTOR_SIZE};
    for (size_t first = 0; first < _entries; first += STANDARD_VECTOR_SIZE) {
      const auto some = std::min<idx_t>(STANDARD_VECTOR_SIZE, _entries - first);
      std::copy_n(table + first, some,
                  duckdb::FlatVector::GetDataMutableUnsafe<T>(batch));
      duckdb::FlatVector::SetSize(batch, some);
      KeepValues(executor, batch, some, kept.data() + first / 64);
    }
    _keeps_null = _nulls.Any() && KeepsNull(executor, segment.type);
    _kept.Set(std::move(kept), _entries);
    return true;
  }

  void KeepRows(uint64_t first, idx_t count, duckdb::SelectionVector& sel,
                idx_t& sel_count) {
    RowKeeper keeper{count, sel, sel_count};
    ForEachPiece(first, count, [&](const Piece& piece) {
      if (!keeper.Wants(piece)) {
        return;
      }
      std::array<uint64_t, encoding::kMaskWords + 1> mask;
      _kept.Mask(_codes->Block(piece.block), kBlockRows, mask.data());
      if (const auto* const valid = _nulls.Valid(piece.block)) {
        KeepNulls(valid, _keeps_null,
                  std::span{mask}.template first<encoding::kMaskWords>());
      }
      keeper.Keep(piece, mask.data());
    });
    keeper.Finish();
  }

  PinnedPart _bytes;
  std::optional<WideValues<T>> _values;
  std::optional<encoding::NumberCursor<uint32_t>> _codes;
  RowNulls _nulls;
  size_t _entries = 0;
  size_t _taken = 0;
  ScratchVector<T> _table;
  encoding::KeptEntries _kept;
  bool _keeps_null = false;
  MarkedRuns<uint32_t> _runs_of_codes;
  MarkedRuns<T> _runs;
};

template<typename T>
std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment) {
  return std::make_unique<WideScan<T>>(segment);
}

template<typename T>
void Scan(const ColumnSegment&, ColumnScanState& state, idx_t count,
          duckdb::Vector& result, idx_t offset, ScanVectorType) {
  utils::downCast<WideScan<T>>(*state.scan_state)
    .Read(state.GetPositionInSegment(), count, result, offset);
}

template<typename T>
void Select(const ColumnSegment&, ColumnScanState& state, idx_t,
            duckdb::Vector& result, idx_t offset,
            const duckdb::SelectionVector& sel, idx_t sel_count,
            ScanVectorType) {
  const uint64_t first = state.GetPositionInSegment();
  utils::downCast<WideScan<T>>(*state.scan_state)
    .template Pick<RowOrder::Ascending>(
      sel_count, result,
      [first, rows = sel.data()](idx_t i)
        IRS_FORCE_INLINE { return first + rows[i]; },
      [offset](idx_t i) IRS_FORCE_INLINE { return offset + i; });
}

template<typename T>
void Filter(const ColumnSegment& segment, ColumnScanState& state, idx_t count,
            duckdb::Vector& result, duckdb::SelectionVector& sel,
            idx_t& sel_count, duckdb::TableFilterState& filter_state) {
  utils::downCast<WideScan<T>>(*state.scan_state)
    .Filter(segment, state.GetPositionInSegment(), count, result, sel,
            sel_count, filter_state,
            RowsAtThisRate(segment, state, sel_count, count),
            state.dynamic_filter, state.filter_only);
}

template<typename T>
void ScanNulls(const ColumnSegment&, ColumnScanState& state, idx_t count,
               duckdb::Vector& result) {
  utils::downCast<WideScan<T>>(*state.scan_state)
    .ReadNulls(state.GetPositionInSegment(), count, result);
}

template<typename T>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t offset) {
  state
    .GetOrCreateSegmentState<WideScan<T>>(
      [&] { return std::make_unique<WideScan<T>>(segment); })
    .template Pick<RowOrder::Any>(
      count, result,
      [rows](idx_t i) IRS_FORCE_INLINE { return uint64_t{rows[i]}; },
      [&](idx_t i) { return offset + result_sel.get_index(i); });
}

template<typename T>
std::unique_ptr<SegmentScanState> OpenList(const ColumnSegment& segment) {
  return std::make_unique<ListedValues<T, WideValues<T>>>(segment);
}

template<typename T>
DistinctScan ListValues(const ColumnSegment& segment, SegmentScanState& list,
                        idx_t most, duckdb::TableFilterState*,
                        duckdb::Vector& result) {
  return utils::downCast<ListedValues<T, WideValues<T>>>(list).Take(
    segment, most, result);
}

template<typename T>
uint64_t MarkChanges(const ColumnSegment&, ColumnScanState& state,
                     uint32_t rows, uint64_t* changes) {
  return utils::downCast<WideScan<T>>(*state.scan_state)
    .MarkChanges(state.GetPositionInSegment(), rows, changes);
}

template<typename T>
uint64_t RepeatRuns(const ColumnSegment&, ColumnScanState& state,
                    const uint64_t* changes, idx_t count,
                    duckdb::Vector& result, idx_t offset) {
  return utils::downCast<WideScan<T>>(*state.scan_state)
    .RepeatRuns(changes, count, result, offset);
}

template<typename T>
void Describe(const ColumnSegment& segment, std::string& out) {
  WideScan<T>{segment}.Describe(out);
}

template<typename T>
struct WideDictionary {
  std::vector<T> entries;
  std::vector<uint32_t> codes;
};

template<typename T>
absl::uint128 KeyOf(const T& value) noexcept {
  if constexpr (std::is_same_v<T, duckdb::interval_t>) {
    return std::bit_cast<absl::uint128>(value);
  } else {
    return WideFields<T>::Ordered(value);
  }
}

template<typename T>
bool Repeats(std::span<const T> values) {
  constexpr size_t kLooked = 4096;
  if (values.size() <= 4 * kLooked) {
    return true;
  }
  containers::FlatHashSet<absl::uint128> seen;
  seen.reserve(kLooked);
  const size_t step = values.size() / kLooked;
  for (size_t i = 0; i != kLooked; ++i) {
    seen.insert(KeyOf(values[encoding::ScatteredAt(i, step)]));
  }
  return (kLooked - seen.size()) * 2 * values.size() > kLooked * kLooked;
}

template<typename T>
std::optional<WideDictionary<T>> FindDictionary(std::span<const T> values) {
  if (!Repeats(values)) {
    return std::nullopt;
  }
  WideDictionary<T> dictionary;
  auto& [entries, codes] = dictionary;
  containers::FlatHashMap<absl::uint128, uint32_t> known;
  codes.reserve(values.size());
  for (const auto& value : values) {
    const auto [place, is_new] =
      known.try_emplace(KeyOf(value), static_cast<uint32_t>(entries.size()));
    if (is_new) {
      entries.push_back(value);
      if (entries.size() * 2 > values.size()) {
        return std::nullopt;
      }
    }
    codes.push_back(place->second);
  }
  std::vector<uint32_t> order(entries.size());
  absl::c_iota(order, 0);
  absl::c_sort(order, [&](uint32_t a, uint32_t b) {
    return KeyOf(entries[a]) < KeyOf(entries[b]);
  });
  std::vector<T> sorted;
  sorted.reserve(entries.size());
  std::vector<uint32_t> ranks(entries.size());
  for (const auto entry : order) {
    ranks[entry] = static_cast<uint32_t>(sorted.size());
    sorted.push_back(entries[entry]);
  }
  for (auto& code : codes) {
    code = ranks[code];
  }
  entries = std::move(sorted);
  return dictionary;
}

template<typename T>
class WideCollector final : public RowCollector {
 public:
  WideCollector(const duckdb::LogicalType& type, bool has_sum)
    : _type{type}, _stats{has_sum} {}

  void Add(const duckdb::Vector& rows, idx_t from, idx_t count) final {
    duckdb::UnifiedVectorFormat format;
    rows.ToUnifiedFormat(format);
    const auto* const values =
      duckdb::UnifiedVectorFormat::GetDataUnsafe<T>(format);
    const size_t nulls = _nulls.size();
    for (idx_t i = 0; i < count; ++i) {
      const auto at = format.sel->get_index(from + i);
      if (!format.validity.RowIsValid(at)) {
        _nulls.push_back(static_cast<uint32_t>(_values.size()));
        _values.push_back(_values.empty() ? T{} : _values.back());
        continue;
      }
      _values.push_back(values[at]);
      _stats.UpdateMinMax(values[at]);
      _sum.Add(values[at]);
    }
    _stats.AddNulls(_nulls.size() - nulls);
    _stats.AddValues(count - (_nulls.size() - nulls));
    if constexpr (kSummed) {
      _stats.AddSum(std::exchange(_sum, {}).Total());
    }
  }

  size_t Bytes() const noexcept final {
    return _values.size() * sizeof(T) + _nulls.size() * sizeof(uint32_t);
  }

  WrittenPart Write(const PartTarget& target) final;

  void Clear() final {
    _values.clear();
    _nulls.clear();
    _stats.Clear();
  }

 private:
  static constexpr bool kEqualIsSame = !std::is_same_v<T, duckdb::interval_t>;
  static constexpr bool kSummed = duckdb::SUMMABLE<T>;

  struct NoSum {
    void Add(const T&) noexcept {}
  };

  duckdb::LogicalType _type;
  std::vector<T> _values;
  std::vector<uint32_t> _nulls;
  duckdb::StatsWriter<T> _stats;
  [[no_unique_address]] std::conditional_t<kSummed, duckdb::ValueSum<T>, NoSum>
    _sum;
};

template<typename T>
WrittenPart WideCollector<T>::Write(const PartTarget& target) {
  const size_t count = _values.size();
  auto stats = duckdb::BaseStatistics::CreateEmpty(_type);
  _stats.Merge(stats);
  bool constant = _nulls.size() == count;
  if constexpr (kEqualIsSame) {
    constant = constant || (_nulls.empty() && _stats.IsConstant());
  }
  if (constant) {
    return {Kind::Constant, std::move(stats)};
  }
  size_t leading = 0;
  while (leading != _nulls.size() && _nulls[leading] == leading) {
    ++leading;
  }
  std::fill_n(_values.begin(), leading, _values[leading]);
  std::vector<uint8_t> any(_nulls.empty() ? 0 : count);
  for (const uint32_t row : _nulls) {
    any[row] = 1;
  }
  auto& bytes = target.encoder.bytes;
  auto& writer = target.encoder.numbers;
  const auto config = NumberConfigFor(target.compression);
  writer.Configure(config);
  constexpr size_t kFields = WideFields<T>::kFields;
  using Columns = std::array<ScratchVector<uint64_t>, kFields>;
  const auto fields = WideFields<T>::Of(_values);
  const auto columns_of = [&](std::span<const T> values) {
    Columns columns;
    for (size_t field = 0; field != kFields; ++field) {
      auto& column = columns[field];
      column.resize(values.size());
      for (size_t i = 0; i != values.size(); ++i) {
        column[i] = fields.Field(values[i], field);
      }
    }
    return columns;
  };
  const auto cost_of = [&](const Columns& columns, double nanos) {
    return absl::c_accumulate(
      columns, nanos * static_cast<double>(count) / config.bit_price,
      [&](double cost, const ScratchVector<uint64_t>& column) {
        return cost + writer.BitsAndReading<uint64_t>({.values = column});
      });
  };
  const double any_bits =
    _nulls.empty()
      ? 0
      : 8 * static_cast<double>(encoding::RowSetBytes(_nulls, count));
  auto head =
    PartHead{.nulls = _nulls.empty() ? NullsIn::Nowhere : NullsIn::RowSet};
  const auto put_nulls = [&](const encoding::Written& written) {
    if (written.holds_any) {
      head.nulls = NullsIn::Values;
    }
    if (head.nulls == NullsIn::RowSet) {
      encoding::WriteRowSet(_nulls, count, bytes);
    }
  };
  bytes.push_back(byte_type{0});
  auto columns = columns_of(_values);
  encoding::ValueList list;
  auto dictionary = FindDictionary<T>(_values);
  if (dictionary) {
    auto listed = columns_of(dictionary->entries);
    if (writer.BitsAndReading<uint32_t>(
          {.values = dictionary->codes, .dense = true}) +
          cost_of(listed, encoding::ReadNanos::kDictionary) <=
        cost_of(columns, encoding::ReadNanos::kCut)) {
      columns = std::move(listed);
      head.dictionary = true;
    }
  }
  if (head.dictionary) {
    list.size = dictionary->entries.size();
    WriteVarint(list.size, [&](byte_type byte) { bytes.push_back(byte); });
    put_nulls(writer.Write<uint32_t>(
      {
        .values = dictionary->codes,
        .any = any,
        .any_bits = any_bits,
        .dense = true,
      },
      bytes));
    list.begin = bytes.size();
  }
  fields.Put(bytes);
  encoding::Written first;
  for (size_t field = 0; field != kFields; ++field) {
    const bool holds_nulls = field == 0 && !head.dictionary;
    const auto written = writer.Write<uint64_t>(
      {
        .values = columns[field],
        .any = head.dictionary ? encoding::AnyRows{} : encoding::AnyRows{any},
        .any_bits = holds_nulls ? any_bits : 0,
      },
      bytes);
    first = field == 0 ? written : first;
  }
  if (head.dictionary) {
    list.end = bytes.size();
  } else {
    put_nulls(first);
  }
  bytes.front() = head.Byte();
  return {
    .kind = Kind::Numbers,
    .stats = std::move(stats),
    .list = list,
    .runs = CountRuns<T>(_values, any),
  };
}

template<typename T>
constexpr ReadFunctions kRead{
  .init_scan = InitScan<T>,
  .scan = Scan<T>,
  .select = Select<T>,
  .filter = Filter<T>,
  .scan_nulls = ScanNulls<T>,
  .fetch_rows = FetchRows<T>,
  .describe = Describe<T>,
  .open_list = OpenList<T>,
  .list_values = ListValues<T>,
  .mark_changes = MarkChanges<T>,
  .repeat_runs = RepeatRuns<T>,
};

template<typename T>
constexpr Codec kCodec{
  .kind = Kind::Numbers,
  .tables = OnlyValues<kRead<T>>(),
};

}  // namespace

const Codec* WideNumbersCodec(duckdb::PhysicalType physical) noexcept {
  switch (physical) {
    case duckdb::PhysicalType::INT128:
      return &kCodec<duckdb::hugeint_t>;
    case duckdb::PhysicalType::UINT128:
      return &kCodec<duckdb::uhugeint_t>;
    case duckdb::PhysicalType::INTERVAL:
      return &kCodec<duckdb::interval_t>;
    default:
      return nullptr;
  }
}

std::unique_ptr<RowCollector> CollectWideNumbers(
  const duckdb::LogicalType& type, bool has_sum) {
  switch (type.InternalType()) {
    case duckdb::PhysicalType::INT128:
      return std::make_unique<WideCollector<duckdb::hugeint_t>>(type, has_sum);
    case duckdb::PhysicalType::UINT128:
      return std::make_unique<WideCollector<duckdb::uhugeint_t>>(type, has_sum);
    case duckdb::PhysicalType::INTERVAL:
      return std::make_unique<WideCollector<duckdb::interval_t>>(type, has_sum);
    default:
      SDB_UNREACHABLE();
  }
}

}  // namespace irs::codecs
