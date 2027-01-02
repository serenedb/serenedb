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

#include "iresearch/utils/encoding/numbers.hpp"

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
#include "iresearch/formats/column/codecs/encoder_pool.hpp"
#include "iresearch/formats/column/codecs/narrow_rows.hpp"
#include "iresearch/formats/column/codecs/number_bounds.hpp"
#include "iresearch/formats/column/codecs/number_config.hpp"
#include "iresearch/formats/column/codecs/number_types.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/formats/column/filter/masks.hpp"
#include "iresearch/formats/column/filter/zonemap_checker.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/numeric_sum.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/expand_runs.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/range_mask.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace irs::codecs {
namespace {

using duckdb::FilterPropagateResult;
using duckdb::idx_t;
using duckdb::ScanVectorType;
using encoding::kBlockRows;
using encoding::kMaskWords;
using encoding::ValueRange;

template<typename U>
class NumberPart {
 public:
  NumberPart(PinnedPart bytes, uint64_t rows, U bias)
    : _bytes{std::move(bytes)}, _bias{bias}, _numbers{Open(rows, bias)} {}

  encoding::Numbers<U>& Stored() noexcept { return *_numbers; }

  bool Bounds(uint64_t block, ValueRange<U>& range) {
    if (_bounds) {
      range = _bounds->At(block, _bias);
      return true;
    }
    return _numbers->Bounds(block, range);
  }

  void Read(uint64_t first, idx_t count, U* out) {
    _numbers.Copy(first, count, out);
  }

  const U* Block(uint64_t block) { return _numbers.Block(block); }

  RowNulls& Nulls() noexcept { return _nulls; }

  template<RowOrder Order, typename RowOf, typename ToOf>
  void Pick(idx_t count, RowOf row_of, ToOf to_of, duckdb::Vector& result) {
    auto* const out = duckdb::FlatVector::GetDataMutableUnsafe<U>(result);
    auto& validity = duckdb::FlatVector::ValidityMutable(result);
    const auto ahead = [&](uint64_t block, uint64_t row) {
      _numbers->Prefetch(block, row);
    };
    const auto pick = [&](uint64_t block, idx_t from, idx_t end) {
      _numbers.Pick(
        block, end - from,
        [&](idx_t i) IRS_FORCE_INLINE { return row_of(from + i) % kBlockRows; },
        [&](idx_t i, U value)
          IRS_FORCE_INLINE { out[to_of(from + i)] = value; });
      if (const auto* const valid = _nulls.Valid(block)) {
        PickNulls(valid, from, end, row_of, to_of, validity);
      }
    };
    if constexpr (Order == RowOrder::Ascending) {
      ForEachBlockInOrder(count, row_of, pick);
    } else {
      ForEachBlockAhead(count, row_of, ahead, pick);
    }
  }

  void PickInPlace(uint64_t first, const duckdb::SelectionVector& sel,
                   idx_t count, duckdb::Vector& result) {
    const auto* const rows = sel.data();
    Pick<RowOrder::Ascending>(
      count,
      [first, rows](idx_t i) IRS_FORCE_INLINE { return first + rows[i]; },
      [rows](idx_t i) IRS_FORCE_INLINE { return idx_t{rows[i]}; }, result);
  }

  void Describe(std::string& out) const {
    if (_nulls.Apart()) {
      out += "nulls+";
    }
    if (_bounds) {
      out += "bounds+";
    }
    _numbers->Describe(out);
  }

 private:
  encoding::NumbersPtr<U> Open(uint64_t rows, U bias) {
    auto in = _bytes.Cursor();
    const auto head = PartHead::Take(in);
    auto numbers = encoding::OpenNumbers<U>(in, rows, bias);
    _nulls.Open(head.nulls, numbers.get(), in, rows);
    if (head.bounds) {
      _bounds.emplace().Open(in, rows);
    }
    in.CheckEnd();
    return numbers;
  }

  PinnedPart _bytes;
  U _bias;
  RowNulls _nulls;
  std::optional<encoding::BlockBounds> _bounds;
  encoding::NumberCursor<U> _numbers;
};

template<typename U>
using SetBoundsFn = void (*)(duckdb::BaseStatistics& stats,
                             const ValueRange<U>& range);

template<typename T>
void SetBounds(duckdb::BaseStatistics& stats,
               const ValueRange<StoredOf<T>>& range) {
  duckdb::NumericStats::SetMin<T>(stats, std::bit_cast<T>(range.least));
  duckdb::NumericStats::SetMax<T>(stats, std::bit_cast<T>(range.most));
}

enum class Passing : uint8_t {
  Nothing,
  Everything,
  Range,
  Other,
};

template<typename U>
using FindRangeFn = Passing (*)(duckdb::FilterExecutor& executor,
                                ValueRange<U>& range);

template<typename T>
Passing FindRange(duckdb::FilterExecutor& executor,
                  ValueRange<StoredOf<T>>& range) {
  using duckdb::ExpressionType;
  constexpr T kLeast = std::numeric_limits<T>::min();
  constexpr T kMost = std::numeric_limits<T>::max();
  T least = kLeast;
  T most = kMost;
  bool others = false;
  bool nothing = false;
  const auto take = [&](ExpressionType type, const duckdb::Value& constant) {
    if (constant.IsNull() ||
        constant.type().InternalType() != duckdb::GetTypeId<T>()) {
      others = true;
      return;
    }
    const auto value = constant.GetValueUnsafe<T>();
    switch (type) {
      case ExpressionType::COMPARE_EQUAL:
        least = std::max(least, value);
        most = std::min(most, value);
        break;
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        least = std::max(least, value);
        break;
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        most = std::min(most, value);
        break;
      case ExpressionType::COMPARE_GREATERTHAN:
        nothing = nothing || value == kMost;
        least = value == kMost ? value
                               : std::max(least, static_cast<T>(value + T{1}));
        break;
      case ExpressionType::COMPARE_LESSTHAN:
        nothing = nothing || value == kLeast;
        most = value == kLeast ? value
                               : std::min(most, static_cast<T>(value - T{1}));
        break;
      default:
        others = true;
    }
  };
  if (!executor.FindComparisons(take) || others) {
    return Passing::Other;
  }
  range = {std::bit_cast<StoredOf<T>>(least), std::bit_cast<StoredOf<T>>(most)};
  return nothing || least > most            ? Passing::Nothing
         : least == kLeast && most == kMost ? Passing::Everything
                                            : Passing::Range;
}

template<typename U>
struct ValueOrder {
  SetBoundsFn<U> set_bounds = nullptr;
  FindRangeFn<U> find_range = nullptr;
  U bias = 0;
};

enum class Found : uint8_t {
  None,
  Every,
  Some,
  Unread,
};

template<typename U>
class ValueFilter {
 public:
  ValueFilter(const duckdb::LogicalType& type, duckdb::TableFilterState& state,
              const ValueOrder<U>& order, bool dynamic)
    : _state{state},
      _order{order},
      _batch{type},
      _bounds{duckdb::BaseStatistics::CreateEmpty(type)},
      _checks{state.zonemap_checker->IsFullyCompiled()},
      _stays{state.executor->ComparisonsStay()},
      _dynamic{dynamic} {
    _bounds.SetHasNoNullFast();
    if (_stays) {
      FindPassing();
    }
    if (_checks && !_dynamic) {
      _any = Check();
    }
  }

  void Begin() {
    if (_dynamic) {
      _null = Verdict::Unknown;
      _range_known = false;
    }
    if (!_stays) {
      FindPassing();
    }
  }

  bool TakesResult(idx_t kept, idx_t judged) {
    return _passing != Passing::Range || _stays ||
           _state.executor->TakesResult(kept, judged);
  }

  Found FindByBounds(NumberPart<U>& part, uint64_t block) {
    if (const auto found = FoundBy(_any); found != Found::Unread) {
      return found;
    }
    ValueRange<U> range;
    switch (_passing) {
      case Passing::Nothing:
        return Found::None;
      case Passing::Everything:
        return Found::Every;
      case Passing::Range:
        return part.Bounds(block, range) ? FoundIn(range) : Found::Unread;
      case Passing::Other:
        return _checks && _order.set_bounds && part.Bounds(block, range)
                 ? FoundBy(CheckRange(range))
                 : Found::Unread;
    }
    SDB_UNREACHABLE();
  }

  Found Find(NumberPart<U>& part, uint64_t block, uint64_t candidates,
             uint64_t* mask) {
    const auto found = FindByBounds(part, block);
    return found == Found::Unread ? FindStored(part, block, candidates, mask)
                                  : found;
  }

  Found FindStored(NumberPart<U>& part, uint64_t block, uint64_t candidates,
                   uint64_t* mask) {
    auto& stored = part.Stored();
    if (_passing == Passing::Range && stored.Within(block, _passed, mask)) {
      return Found::Some;
    }
    const auto keep = [&](const U* values, size_t count, uint64_t* kept) {
      Keep(values, count, kept);
    };
    return !_dynamic && stored.Filter(block, candidates, keep, mask)
             ? Found::Some
             : Found::Unread;
  }

  bool FindRuns(NumberPart<U>& part, uint64_t block,
                encoding::KeptRuns<U>& kept) {
    return part.Stored().FilterRuns(
      block,
      [&](const U* values, size_t count, uint64_t* mask) {
        Keep(values, count, mask);
      },
      kept);
  }

  void Keep(const U* values, size_t count, uint64_t* mask) {
    if (_passing == Passing::Range) {
      encoding::MaskWithin(values, count, _passed.least, _passed.most, mask);
      return;
    }
    auto* batch = duckdb::FlatVector::GetDataMutableUnsafe<U>(_batch);
    for (size_t first = 0; first < count; first += STANDARD_VECTOR_SIZE) {
      const auto rows = std::min<idx_t>(STANDARD_VECTOR_SIZE, count - first);
      std::memcpy(batch, values + first, rows * sizeof(U));
      duckdb::FlatVector::SetSize(_batch, rows);
      KeepValues(*_state.executor, _batch, rows, mask + first / 64);
    }
  }

  bool KeepOncePerRepeat(const U* values, idx_t count,
                         duckdb::SelectionVector& sel, idx_t& sel_count) {
    constexpr size_t kWord = 64;
    if (_state.speculative || _state.executor->FiltersMasks() ||
        count != STANDARD_VECTOR_SIZE) {
      return false;
    }
    std::array<uint64_t, duckdb::MASK_WORDS> starts;
    std::array<U, kWord> before;
    before[0] = static_cast<U>(~values[0]);
    std::copy_n(values, kWord - 1, before.begin() + 1);
    size_t repeats = 0;
    for (size_t word = 0; word != starts.size(); ++word) {
      const auto* const here = values + word * kWord;
      starts[word] = encoding::Differences(
        here, word == 0 ? before.data() : here - 1, kWord);
      repeats += static_cast<size_t>(std::popcount(starts[word]));
      if (word % 4 == 3 && repeats * 2 > (word + 1) * kWord) {
        return false;
      }
    }
    std::array<duckdb::sel_t, STANDARD_VECTOR_SIZE + kWord> rows;
    MaterializeWords<duckdb::sel_t>(0, starts.data(), starts.size(),
                                    rows.data());
    rows[repeats] = count;
    auto* const batch = duckdb::FlatVector::GetDataMutableUnsafe<U>(_batch);
    for (size_t i = 0; i != repeats; ++i) {
      batch[i] = values[rows[i]];
    }
    duckdb::FlatVector::SetSize(_batch, repeats);
    duckdb::SelectionVector passed;
    idx_t left = repeats;
    _state.executor->FilterSelection(passed, _batch, repeats, left);
    if (left == repeats) {
      return true;
    }
    auto* const kept = sel.data();
    idx_t size = 0;
    for (idx_t i = 0; i != left; ++i) {
      const auto repeat = passed.get_index(i);
      const auto end = rows[repeat + 1];
      for (auto row = rows[repeat]; row != end; ++row) {
        kept[size++] = row;
      }
    }
    sel_count = size;
    return true;
  }

  bool KeepsNull() {
    if (_null == Verdict::Unknown) {
      _null = codecs::KeepsNull(*_state.executor, _batch.GetType())
                ? Verdict::Kept
                : Verdict::Dropped;
    }
    return _null == Verdict::Kept;
  }

 private:
  enum class Verdict : uint8_t {
    Unknown,
    Kept,
    Dropped,
  };

  static Found FoundBy(FilterPropagateResult result) noexcept {
    switch (result) {
      case FilterPropagateResult::FILTER_ALWAYS_FALSE:
      case FilterPropagateResult::FILTER_FALSE_OR_NULL:
        return Found::None;
      case FilterPropagateResult::FILTER_ALWAYS_TRUE:
        return Found::Every;
      default:
        return Found::Unread;
    }
  }

  void FindPassing() {
    _passing = _order.find_range ? _order.find_range(*_state.executor, _passed)
                                 : Passing::Other;
  }

  Found FoundIn(const ValueRange<U>& range) const noexcept {
    const auto place = [&](U value) {
      return static_cast<U>(value - _order.bias);
    };
    const U from = place(_passed.least);
    const U to = place(_passed.most);
    const U least = place(range.least);
    const U most = place(range.most);
    return most < from || least > to     ? Found::None
           : least >= from && most <= to ? Found::Every
                                         : Found::Unread;
  }

  FilterPropagateResult Check() const {
    return _state.zonemap_checker->Check(_bounds, nullptr);
  }

  FilterPropagateResult CheckRange(const ValueRange<U>& range) {
    if (!_range_known || range.least != _range.least ||
        range.most != _range.most) {
      _order.set_bounds(_bounds, range);
      _range = range;
      _range_known = true;
      _of_range = Check();
    }
    return _of_range;
  }

  duckdb::TableFilterState& _state;
  ValueOrder<U> _order;
  duckdb::Vector _batch;
  duckdb::BaseStatistics _bounds;
  ValueRange<U> _passed{};
  ValueRange<U> _range{};
  FilterPropagateResult _any = FilterPropagateResult::NO_PRUNING_POSSIBLE;
  FilterPropagateResult _of_range = FilterPropagateResult::NO_PRUNING_POSSIBLE;
  Verdict _null = Verdict::Unknown;
  Passing _passing = Passing::Other;
  bool _checks;
  bool _stays;
  bool _dynamic;
  bool _range_known = false;
};

struct FoundPiece {
  Piece piece;
  Found found = Found::None;
  std::array<uint64_t, kMaskWords> mask;
};

template<typename U>
struct NumberScan final : SegmentScanState {
  NumberScan(const ColumnSegment& segment, const ValueOrder<U>& order)
    : part{segment.PinPart(), segment.count, order.bias}, order{order} {}

  NumberPart<U> part;
  ValueOrder<U> order;
  std::unique_ptr<ValueFilter<U>> filter;
  FoundPiece last;
  GivenRuns<U> given;
  MarkedRuns<U> runs;
};

template<typename U>
class ListedNumbers {
 public:
  ListedNumbers(encoding::PartCursor in, const ColumnSegment& segment, U bias) {
    const auto& list = segment.list;
    if (list.begin != 0) {
      _stored.emplace(encoding::OpenNumbers<U>(in, list.size, bias));
      return;
    }
    PartHead::Take(in);
    _values.resize(list.size);
    encoding::OpenNumbers<U>(in, segment.count, bias)->ReadList(_values.data());
  }

  void Copy(size_t first, size_t count, U* out) {
    if (_stored) {
      _stored->Copy(first, count, out);
    } else {
      std::copy_n(_values.data() + first, count, out);
    }
  }

 private:
  std::optional<encoding::NumberCursor<U>> _stored;
  ScratchVector<U> _values;
};

template<typename U>
using NumberList = ListedValues<U, ListedNumbers<U>>;

template<typename T>
std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment) {
  using U = StoredOf<T>;
  ValueOrder<U> order{.bias = kBias<T>};
  if constexpr (std::is_integral_v<T>) {
    order.set_bounds = SetBounds<T>;
  }
  if constexpr (std::is_integral_v<T> && !std::is_same_v<T, bool>) {
    order.find_range = FindRange<T>;
  }
  return std::make_unique<NumberScan<U>>(segment, order);
}

template<typename U>
bool ScanSame(NumberPart<U>& part, uint64_t first, idx_t count,
              ScanVectorType scan_type, duckdb::Vector& result) {
  if (scan_type != ScanVectorType::SCAN_ENTIRE_VECTOR || count == 0) {
    return false;
  }
  const uint64_t from = first / kBlockRows;
  const uint64_t last = (first + count - 1) / kBlockRows;
  ValueRange<U> same{};
  for (uint64_t block = from; block <= last; ++block) {
    ValueRange<U> range;
    if (!part.Bounds(block, range) || range.least != range.most ||
        (block != from && range.least != same.least) ||
        part.Nulls().Valid(block)) {
      return false;
    }
    same = range;
  }
  duckdb::FlatVector::GetDataMutableUnsafe<U>(result)[0] = same.least;
  result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  duckdb::FlatVector::SetSize(result, duckdb::count_t(count));
  return true;
}

template<typename U>
void Scan(const ColumnSegment&, ColumnScanState& state, idx_t count,
          duckdb::Vector& result, idx_t offset, ScanVectorType scan_type) {
  auto& part = utils::downCast<NumberScan<U>>(*state.scan_state).part;
  const uint64_t first = state.GetPositionInSegment();
  if (ScanSame(part, first, count, scan_type, result)) {
    return;
  }
  part.Read(first, count,
            duckdb::FlatVector::GetDataMutableUnsafe<U>(result) + offset);
  part.Nulls().ReadValidity(first, count, result, offset);
}

template<typename U>
void Select(const ColumnSegment&, ColumnScanState& state, idx_t count,
            duckdb::Vector& result, idx_t offset,
            const duckdb::SelectionVector& sel, idx_t sel_count,
            ScanVectorType scan_type) {
  auto& part = utils::downCast<NumberScan<U>>(*state.scan_state).part;
  const uint64_t first = state.GetPositionInSegment();
  if (!ScanSame(part, first, count, scan_type, result)) {
    part.template Pick<RowOrder::Ascending>(
      sel_count,
      [first, rows = sel.data()](idx_t i)
        IRS_FORCE_INLINE { return first + rows[i]; },
      [offset](idx_t i) IRS_FORCE_INLINE { return offset + i; }, result);
  }
}

template<typename U>
void ScanNulls(const ColumnSegment&, ColumnScanState& state, idx_t count,
               duckdb::Vector& result) {
  utils::downCast<NumberScan<U>>(*state.scan_state)
    .part.Nulls()
    .ReadValidity(state.GetPositionInSegment(), count, result, 0);
}

template<typename T>
std::unique_ptr<SegmentScanState> OpenList(const ColumnSegment& segment) {
  return std::make_unique<NumberList<StoredOf<T>>>(segment, kBias<T>);
}

template<typename U>
DistinctScan ListValues(const ColumnSegment& segment, SegmentScanState& list,
                        idx_t most, duckdb::TableFilterState*,
                        duckdb::Vector& result) {
  return utils::downCast<NumberList<U>>(list).Take(segment, most, result);
}

template<typename U>
uint64_t MarkChanges(const ColumnSegment&, ColumnScanState& state,
                     uint32_t rows, uint64_t* changes) {
  auto& scan = utils::downCast<NumberScan<U>>(*state.scan_state);
  return scan.runs.Mark(scan.part.Stored(), state.GetPositionInSegment(), rows,
                        changes);
}

template<typename U>
uint64_t RepeatRuns(const ColumnSegment&, ColumnScanState& state,
                    const uint64_t* changes, idx_t count,
                    duckdb::Vector& result, idx_t offset) {
  return utils::downCast<NumberScan<U>>(*state.scan_state)
    .runs.Repeat(changes, static_cast<uint32_t>(count),
                 duckdb::FlatVector::GetDataMutableUnsafe<U>(result) + offset);
}

template<typename T>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t offset) {
  auto& scan = state.GetOrCreateSegmentState<NumberScan<StoredOf<T>>>(
    [&] { return InitScan<T>(segment); });
  scan.part.template Pick<RowOrder::Any>(
    count, [rows](idx_t i) IRS_FORCE_INLINE { return uint64_t{rows[i]}; },
    [&](idx_t i) { return offset + result_sel.get_index(i); }, result);
}

template<typename U>
void FinishMask(NumberPart<U>& part, ValueFilter<U>& filter,
                FoundPiece& found) {
  auto& mask = found.mask;
  const uint64_t block = found.piece.block;
  switch (found.found) {
    case Found::None:
      mask.fill(0);
      break;
    case Found::Every:
      mask.fill(~uint64_t{0});
      break;
    case Found::Some:
      break;
    case Found::Unread:
      filter.Keep(part.Block(block),
                  encoding::RowsOf(block, part.Stored().Size()), mask.data());
      break;
  }
  if (const auto* valid = part.Nulls().Valid(block)) {
    KeepNulls(valid, filter.KeepsNull(), mask);
  }
}

template<typename U>
ValueFilter<U>& FilterOf(const ColumnSegment& segment, ColumnScanState& state,
                         duckdb::TableFilterState& filter_state) {
  auto& scan = utils::downCast<NumberScan<U>>(*state.scan_state);
  if (!scan.filter) [[unlikely]] {
    scan.filter = std::make_unique<ValueFilter<U>>(
      segment.stats.GetType(), filter_state, scan.order, state.dynamic_filter);
  }
  scan.filter->Begin();
  return *scan.filter;
}

template<typename U>
bool Count(const ColumnSegment& segment, ColumnScanState& state, uint64_t rows,
           duckdb::TableFilterState& filter_state, uint64_t& passing) {
  auto& scan = utils::downCast<NumberScan<U>>(*state.scan_state);
  auto& part = scan.part;
  auto& filter = FilterOf<U>(segment, state, filter_state);
  const uint64_t first = state.GetPositionInSegment();
  const uint64_t candidates = segment.count - first;
  const bool nulls = part.Nulls().Any();
  ForEachPiece(first, rows, [&](const Piece& piece) {
    FoundPiece found;
    found.piece = piece;
    found.found = filter.Find(part, piece.block, candidates, found.mask.data());
    if (!nulls && found.found == Found::None) {
      return;
    }
    if (!nulls && found.found == Found::Every) {
      passing += piece.rows;
      return;
    }
    FinishMask(part, filter, found);
    passing += CountIn(found.mask.data(), piece);
  });
  return true;
}

template<typename U>
uint64_t NextLive(const ColumnSegment& segment, ColumnScanState& state,
                  duckdb::TableFilterState& filter_state) {
  auto& scan = utils::downCast<NumberScan<U>>(*state.scan_state);
  auto& part = scan.part;
  auto& filter = FilterOf<U>(segment, state, filter_state);
  uint64_t at = state.GetPositionInSegment();
  const uint64_t candidates = segment.count - at;
  auto& last = scan.last;
  auto& given = scan.given;
  const bool by_runs =
    !state.filter_only && !state.dynamic_filter && !part.Nulls().Any();
  while (at < segment.count) {
    const uint64_t block = at / kBlockRows;
    if ((last.found == Found::Some && last.piece.block == block) ||
        given.block == block) {
      return at;
    }
    const Piece left{.block = block,
                     .at = at % kBlockRows,
                     .rows = std::min<uint64_t>(kBlockRows - at % kBlockRows,
                                                segment.count - at)};
    const auto by_bounds = filter.FindByBounds(part, block);
    if (by_runs && by_bounds == Found::Unread) {
      given.block = GivenRuns<U>::kNone;
      if (filter.FindRuns(part, block, given.kept)) {
        const auto& kept = given.kept;
        if (kept.size != 0 && kept.end[kept.size - 1] > left.at) {
          given.block = block;
          return at;
        }
        at += left.rows;
        continue;
      }
    }
    FoundPiece found;
    found.piece.block = block;
    found.found =
      by_bounds == Found::Unread
        ? filter.FindStored(part, block, candidates, found.mask.data())
        : by_bounds;
    if (found.found == Found::Unread || found.found == Found::Every) {
      return at;
    }
    FinishMask(part, filter, found);
    if (CountIn(found.mask.data(), left) != 0) {
      if (!state.dynamic_filter) {
        last = found;
        last.found = Found::Some;
      }
      return at;
    }
    at += left.rows;
  }
  return segment.count;
}

template<typename U>
void FilterFew(NumberPart<U>& part, ValueFilter<U>& filter, uint64_t first,
               idx_t count, duckdb::Vector& result,
               duckdb::SelectionVector& sel, idx_t& sel_count,
               duckdb::TableFilterState& filter_state, bool filter_only) {
  auto* const rows = sel.data();
  const bool nulls = part.Nulls().Any();
  const bool keeps_null = nulls && filter.KeepsNull();
  bool every = !nulls || keeps_null;
  idx_t left = 0;
  ForEachBlockInOrder(
    sel_count,
    [first, rows](idx_t i) IRS_FORCE_INLINE { return first + rows[i]; },
    [&](uint64_t block, idx_t from, idx_t end) {
      const auto found = filter.FindByBounds(part, block);
      if (found == Found::None && !keeps_null) {
        return;
      }
      every = every && found == Found::Every;
      std::copy(rows + from, rows + end, rows + left);
      left += end - from;
    });
  sel_count = left;
  if (left == 0 || (every && filter_only)) {
    return;
  }
  part.PickInPlace(first, sel, left, result);
  if (!every) {
    FilterRows(sel, result, filter_state, count, sel_count);
  }
}

template<typename U>
bool FilterByRuns(NumberScan<U>& scan, ValueFilter<U>& filter, uint64_t first,
                  idx_t count, duckdb::Vector& result,
                  duckdb::SelectionVector& sel, idx_t& sel_count, bool stays) {
  auto& part = scan.part;
  auto& given = scan.given;
  auto* const out = duckdb::FlatVector::GetDataMutableUnsafe<U>(result);
  idx_t kept = 0;
  bool in_runs = true;
  bool judged = false;
  ForEachPiece(first, count, [&](const Piece& piece) {
    if (!in_runs) {
      return;
    }
    if (given.block != piece.block) {
      const auto found = filter.FindByBounds(part, piece.block);
      if (found == Found::None) {
        return;
      }
      given.block = GivenRuns<U>::kNone;
      in_runs = found == Found::Unread &&
                filter.FindRuns(part, piece.block, given.kept);
      if (!in_runs) {
        return;
      }
      given.block = stays ? piece.block : GivenRuns<U>::kNone;
    }
    judged = true;
    kept = GiveRuns(given.kept, piece, count, sel.data(), kept, out);
  });
  if (!in_runs) {
    return false;
  }
  sel_count = kept;
  if (judged && !filter.TakesResult(kept, count)) {
    sel_count = count;
    part.Read(first, count, out);
  }
  return true;
}

template<typename U>
void Filter(const ColumnSegment& segment, ColumnScanState& state, idx_t count,
            duckdb::Vector& result, duckdb::SelectionVector& sel,
            idx_t& sel_count, duckdb::TableFilterState& filter_state) {
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  auto& scan = utils::downCast<NumberScan<U>>(*state.scan_state);
  auto& part = scan.part;
  auto& filter = FilterOf<U>(segment, state, filter_state);
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  const uint64_t first = state.GetPositionInSegment();
  if (AreFew(sel_count, count)) {
    FilterFew(part, filter, first, count, result, sel, sel_count, filter_state,
              state.filter_only);
    return;
  }
  if (sel_count == count && !state.filter_only && !part.Nulls().Any() &&
      FilterByRuns(scan, filter, first, count, result, sel, sel_count,
                   !state.dynamic_filter)) {
    return;
  }
  const uint64_t candidates = RowsAtThisRate(segment, state, sel_count, count);
  std::array<FoundPiece, kMostPieces> pieces;
  size_t size = 0;
  size_t unread = 0;
  size_t tested = 0;
  idx_t next = 0;
  ForEachPiece(first, count, [&](const Piece& piece) {
    if (sel_count != count && !AnySelected(sel, sel_count, next, piece)) {
      return;
    }
    auto& found = pieces[size++];
    found.piece = piece;
    if (scan.last.found == Found::Some &&
        scan.last.piece.block == piece.block) {
      found.found = Found::Some;
      found.mask = scan.last.mask;
    } else {
      found.found =
        filter.Find(part, piece.block, candidates, found.mask.data());
    }
    unread += found.found == Found::Unread ? 1 : 0;
    tested += found.found == Found::Some ? 1 : 0;
  });
  auto* out = duckdb::FlatVector::GetDataMutableUnsafe<U>(result);
  const auto read = [&](const Piece& piece) {
    part.Read(first + piece.done, piece.rows, out + piece.done);
    part.Nulls().ReadValidity(first + piece.done, piece.rows, result,
                              piece.done);
  };
  if (unread == size) {
    for (const auto& found : std::span{pieces}.first(size)) {
      read(found.piece);
    }
    if (sel_count != count || part.Nulls().Any() ||
        !filter.KeepOncePerRepeat(out, count, sel, sel_count)) {
      FilterRows(sel, result, filter_state, count, sel_count);
    }
    return;
  }
  RowKeeper keeper{count, sel, sel_count};
  const bool reads = !state.filter_only;
  const bool reads_later = reads && unread == 0;
  std::array<Piece, kMostPieces> later;
  size_t left = 0;
  for (auto& found : std::span{pieces}.first(size)) {
    FinishMask(part, filter, found);
    if (keeper.Keep(found.piece, found.mask.data()) && reads) {
      if (reads_later) {
        later[left++] = found.piece;
      } else {
        read(found.piece);
      }
    }
    const auto [block, at, rows, done] = found.piece;
    if (!state.dynamic_filter && at + rows != kBlockRows) {
      scan.last = found;
      scan.last.found = Found::Some;
    }
  }
  const auto judged = sel_count;
  keeper.Finish();
  if (unread == 0 && tested != 0 && judged == count &&
      !filter.TakesResult(sel_count, judged)) {
    sel_count = count;
    if (reads) {
      for (const auto& found : std::span{pieces}.first(size)) {
        read(found.piece);
      }
    }
    return;
  }
  if (left != 0 && AreFew(sel_count, count)) {
    part.PickInPlace(first, sel, sel_count, result);
    return;
  }
  for (const auto& piece : std::span{later}.first(left)) {
    read(piece);
  }
}

template<typename U>
void Describe(const ColumnSegment& segment, std::string& out) {
  NumberPart<U>{segment.PinPart(), segment.count, U{0}}.Describe(out);
}

template<typename T>
class NumberCollector final : public RowCollector {
 public:
  using U = StoredOf<T>;

  NumberCollector(const duckdb::LogicalType& type, bool has_sum)
    : _type{type}, _stats{has_sum} {}

  void Add(const duckdb::Vector& rows, idx_t from, idx_t count) final {
    duckdb::UnifiedVectorFormat format;
    rows.ToUnifiedFormat(format);
    while (count != 0) {
      const auto take = std::min<idx_t>(count, STANDARD_VECTOR_SIZE);
      AddFew(format, from, take);
      from += take;
      count -= take;
    }
  }

  size_t Bytes() const noexcept final {
    return _rows.Bytes() + _nulls.size() * sizeof(uint32_t);
  }

  WrittenPart Write(const PartTarget& target) final;

  void Clear() final {
    _rows.Clear();
    _nulls.clear();
    _leading = 0;
    _last = 0;
    _stats.Clear();
  }

 private:
  static IRS_FORCE_INLINE U Stored(T value) noexcept {
    return static_cast<U>(std::bit_cast<U>(value) - kBias<T>);
  }

  static IRS_FORCE_INLINE T Value(U stored) noexcept {
    return std::bit_cast<T>(static_cast<U>(stored + kBias<T>));
  }

  void AddFew(const duckdb::UnifiedVectorFormat& format, idx_t from,
              idx_t count) {
    const auto* const values =
      duckdb::UnifiedVectorFormat::GetDataUnsafe<T>(format);
    const size_t done = _rows.Size();
    const size_t known_nulls = _nulls.size();
    U rows[STANDARD_VECTOR_SIZE];
    uint8_t any[STANDARD_VECTOR_SIZE];
    if (format.validity.CannotHaveNull()) {
      if (format.sel->IsSet()) {
        const auto* const at = format.sel->data() + from;
        for (idx_t i = 0; i < count; ++i) {
          rows[i] = Stored(values[at[i]]);
        }
      } else {
        for (idx_t i = 0; i < count; ++i) {
          rows[i] = Stored(values[from + i]);
        }
      }
    } else {
      auto last = _last;
      for (idx_t i = 0; i < count; ++i) {
        const auto at = format.sel->get_index(from + i);
        const bool valid = format.validity.RowIsValidUnsafe(at);
        any[i] = valid ? 0 : 1;
        last = valid ? Stored(values[at]) : last;
        rows[i] = last;
        if (!valid) {
          _nulls.push_back(static_cast<uint32_t>(done + i));
        }
      }
    }
    _last = rows[count - 1];
    _rows.Add(rows, count);
    while (_leading != _nulls.size() && _nulls[_leading] == _leading) {
      ++_leading;
    }
    const auto known = std::clamp<size_t>(_leading, done, done + count) - done;
    _stats.UpdateMinMax(count - known, [&](idx_t i) IRS_FORCE_INLINE {
      return Value(rows[known + i]);
    });
    const size_t nulls = _nulls.size() - known_nulls;
    _stats.AddValues(count - nulls);
    _stats.AddNulls(nulls);
    if constexpr (duckdb::SUMMABLE<T>) {
      if (_stats.HasSum()) {
        _stats.AddSum(SumOf(rows, nulls == 0 ? nullptr : any, count));
      }
    }
  }

  static std::optional<duckdb::hugeint_t> SumOf(const U* rows,
                                                const uint8_t* any,
                                                idx_t count) {
    using Sum = std::optional<duckdb::hugeint_t>;
    return WithAvx512([&] IRS_FORCE_INLINE -> Sum {
      duckdb::ValueSum<T> sum;
      if (any) {
        for (idx_t i = 0; i < count; ++i) {
          sum.Add(any[i] != 0 ? T{0} : Value(rows[i]));
        }
      } else {
        for (idx_t i = 0; i < count; ++i) {
          sum.Add(Value(rows[i]));
        }
      }
      return sum.Total();
    });
  }

  WrittenPart Plain(std::span<const U> values, duckdb::BaseStatistics stats,
                    encoding::Buffer& bytes) const {
    bytes.clear();
    auto* const out = encoding::Grow(bytes, values.size() * sizeof(U));
    for (size_t i = 0; i != values.size(); ++i) {
      encoding::WriteAs(out + i * sizeof(U),
                        static_cast<U>(values[i] + kBias<T>));
    }
    if (!_nulls.empty()) {
      encoding::WriteRowSet(_nulls, values.size(), bytes);
    }
    return {Kind::Plain, std::move(stats)};
  }

  duckdb::LogicalType _type;
  NarrowRows<U> _rows;
  std::vector<uint32_t> _nulls;
  size_t _leading = 0;
  U _last = 0;
  duckdb::StatsWriter<T> _stats;
};

template<typename T>
WrittenPart NumberCollector<T>::Write(const PartTarget& target) {
  constexpr size_t kLeastSaved = 64;
  const size_t count = _rows.Size();
  auto stats = duckdb::BaseStatistics::CreateEmpty(_type);
  bool one_value = false;
  if (stats.GetStatsType() == duckdb::StatisticsType::NUMERIC_STATS) {
    _stats.Merge(stats);
    one_value = _stats.IsConstant();
  } else {
    stats.AddCounts(_nulls.size(), count - _nulls.size());
  }
  const bool all_valid = _nulls.empty();
  if (_nulls.size() == count || (all_valid && one_value)) {
    return {Kind::Constant, std::move(stats)};
  }
  auto& bytes = target.encoder.bytes;
  const auto values = target.encoder.Values<U>(count);
  _rows.Read(values.data());
  if (target.compression.kind == CompressionKind::None) {
    return Plain(values, std::move(stats), bytes);
  }
  std::fill_n(values.begin(), _leading, values[_leading]);
  std::vector<uint8_t> any(all_valid ? 0 : count);
  for (const uint32_t row : _nulls) {
    any[row] = 1;
  }
  auto& numbers = target.encoder.numbers;
  numbers.Configure(NumberConfigFor(target.compression));
  bytes.push_back(byte_type{0});
  const size_t null_bytes =
    all_valid ? 0 : encoding::RowSetBytes(_nulls, count);
  const auto written = numbers.Write<U>(
    {
      .values = values,
      .any = any,
      .any_bits = 8 * static_cast<double>(null_bytes),
      .floats = std::is_floating_point_v<T>,
    },
    bytes);
  if (all_valid &&
      bytes.size() * kLeastSaved >= count * sizeof(U) * (kLeastSaved - 1)) {
    return Plain(values, std::move(stats), bytes);
  }
  auto nulls_in = NullsIn::Nowhere;
  if (written.holds_any) {
    nulls_in = NullsIn::Values;
  } else if (!all_valid) {
    nulls_in = NullsIn::RowSet;
    encoding::WriteRowSet(_nulls, count, bytes);
  }
  const bool bounds =
    std::is_integral_v<T> && AppendBounds<U>(numbers, count, 1, bytes);
  bytes.front() = PartHead{.nulls = nulls_in, .bounds = bounds}.Byte();
  return {
    .kind = Kind::Numbers,
    .stats = std::move(stats),
    .list = FindList<U>(count, bytes),
    .runs = CountRuns<U>(values, any),
  };
}

template<typename T>
constexpr ReadFunctions kRead{
  .init_scan = InitScan<T>,
  .scan = Scan<StoredOf<T>>,
  .select = Select<StoredOf<T>>,
  .filter = Filter<StoredOf<T>>,
  .scan_nulls = ScanNulls<StoredOf<T>>,
  .fetch_rows = FetchRows<T>,
  .describe = Describe<StoredOf<T>>,
  .open_list = OpenList<T>,
  .list_values = ListValues<StoredOf<T>>,
  .mark_changes = MarkChanges<StoredOf<T>>,
  .repeat_runs = RepeatRuns<StoredOf<T>>,
  .count = Count<StoredOf<T>>,
  .next_live = NextLive<StoredOf<T>>,
};

template<typename T>
constexpr Codec kCodec{
  .kind = Kind::Numbers,
  .tables = OnlyValues<kRead<T>>(),
};

}  // namespace

const Codec* NumbersCodec(duckdb::PhysicalType physical) noexcept {
  if (physical == duckdb::PhysicalType::INTERVAL) {
    return WideNumbersCodec(physical);
  }
  return Resolve<NumericAxis>(physical, [&]<typename T> -> const Codec* {
    if constexpr (kOneNumber<T>) {
      return &kCodec<T>;
    } else {
      return WideNumbersCodec(physical);
    }
  });
}

std::unique_ptr<RowCollector> CollectNumbers(const duckdb::LogicalType& type,
                                             bool has_sum) {
  return Resolve<NumericAxis>(
    type.InternalType(), [&]<typename T> -> std::unique_ptr<RowCollector> {
      if constexpr (kOneNumber<T>) {
        return std::make_unique<NumberCollector<T>>(type, has_sum);
      } else {
        return nullptr;
      }
    });
}

}  // namespace irs::codecs
