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

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/encoder_pool.hpp"
#include "iresearch/formats/column/codecs/number_config.hpp"
#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/formats/column/filter/zonemap_checker.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs::codecs {
namespace {

using duckdb::FilterPropagateResult;
using duckdb::idx_t;
using duckdb::ScanVectorType;
using duckdb::ValidityMask;
using encoding::kBlockRows;
using encoding::kMaskWords;
using encoding::ValueRange;

template<typename T>
using StoredOf = std::conditional_t<
  sizeof(T) == 1, uint8_t,
  std::conditional_t<sizeof(T) == 2, uint16_t,
                     std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>>>;

template<typename T>
inline constexpr StoredOf<T> kBias =
  std::is_integral_v<T> && std::is_signed_v<T>
    ? static_cast<StoredOf<T>>(StoredOf<T>{1} << (8 * sizeof(T) - 1))
    : StoredOf<T>{0};

template<typename U>
class NumberPart {
 public:
  NumberPart(duckdb::BufferHandle bytes, uint64_t rows, U bias)
    : _bytes{std::move(bytes)}, _numbers{Open(rows, bias)} {}

  encoding::Numbers<U>& Stored() noexcept { return *_numbers; }

  void Read(uint64_t first, idx_t count, U* out) {
    _numbers.Copy(first, count, out);
  }

  const U* Block(uint64_t block) { return _numbers.Block(block); }

  RowNulls& Nulls() noexcept { return _nulls; }

  template<typename RowOf, typename Put>
  IRS_FORCE_INLINE void Pick(idx_t count, RowOf&& row_of, Put&& put) {
    auto& numbers = *_numbers;
    const size_t alone = numbers.AloneRows();
    for (idx_t i = 0; i < count;) {
      const uint64_t block = row_of(i) / kBlockRows;
      auto end = i + 1;
      while (end < count && row_of(end) / kBlockRows == block) {
        ++end;
      }
      const auto* valid = _nulls.Valid(block);
      const auto* values = end - i > alone ? Block(block) : nullptr;
      for (; i != end; ++i) {
        const uint64_t row = row_of(i);
        const auto at = row % kBlockRows;
        put(i, values ? values[at] : numbers.At(row),
            !valid || (valid[at / 64] >> at % 64 & 1) != 0);
      }
    }
  }

  void Describe(std::string& out) const {
    if (_nulls.Apart()) {
      out += "nulls+";
    }
    _numbers->Describe(out);
  }

 private:
  encoding::NumbersPtr<U> Open(uint64_t rows, U bias) {
    encoding::PartCursor in{_bytes.Ptr()};
    const auto nulls_in = static_cast<NullsIn>(*in.at++);
    auto numbers = encoding::OpenNumbers<U>(in, rows, bias);
    _nulls.Open(nulls_in, numbers.get(), in, rows);
    return numbers;
  }

  duckdb::BufferHandle _bytes;
  RowNulls _nulls;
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

enum class Found : uint8_t { None, Every, Some, Unread };

template<typename U>
class ValueFilter {
 public:
  ValueFilter(const duckdb::LogicalType& type, duckdb::TableFilterState& state,
              SetBoundsFn<U> set_bounds, bool dynamic)
    : _state{state},
      _set_bounds{set_bounds},
      _batch{type},
      _bounds{duckdb::BaseStatistics::CreateEmpty(type)},
      _checks{state.zonemap_checker->IsFullyCompiled()},
      _dynamic{dynamic} {
    _bounds.SetHasNoNullFast();
    if (_checks && !_dynamic) {
      _any = Check();
    }
  }

  void Begin() noexcept {
    if (_dynamic) {
      _null = Verdict::Unknown;
      _range_known = false;
    }
  }

  Found Find(encoding::Numbers<U>& numbers, uint64_t block, uint64_t* mask) {
    if (const auto found = FoundBy(_any); found != Found::Unread) {
      return found;
    }
    ValueRange<U> range;
    if (_checks && _set_bounds && numbers.Bounds(block, range)) {
      if (const auto found = FoundBy(CheckRange(range));
          found != Found::Unread) {
        return found;
      }
    }
    const auto keep = [&](const U* values, size_t count, uint64_t* kept) {
      Keep(values, count, kept);
    };
    return !_dynamic && numbers.Filter(block, keep, mask) ? Found::Some
                                                          : Found::Unread;
  }

  void Keep(const U* values, size_t count, uint64_t* mask) {
    auto* batch = duckdb::FlatVector::GetDataMutableUnsafe<U>(_batch);
    for (size_t first = 0; first < count; first += STANDARD_VECTOR_SIZE) {
      const auto rows = std::min<idx_t>(STANDARD_VECTOR_SIZE, count - first);
      std::memcpy(batch, values + first, rows * sizeof(U));
      duckdb::FlatVector::SetSize(_batch, rows);
      KeepValues(*_state.executor, _batch, rows, mask + first / 64);
    }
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
  enum class Verdict : uint8_t { Unknown, Kept, Dropped };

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

  FilterPropagateResult Check() const {
    return _state.zonemap_checker->Check(_bounds, nullptr);
  }

  FilterPropagateResult CheckRange(const ValueRange<U>& range) {
    if (!_range_known || range.least != _range.least ||
        range.most != _range.most) {
      _set_bounds(_bounds, range);
      _range = range;
      _range_known = true;
      _of_range = Check();
    }
    return _of_range;
  }

  duckdb::TableFilterState& _state;
  SetBoundsFn<U> _set_bounds;
  duckdb::Vector _batch;
  duckdb::BaseStatistics _bounds;
  ValueRange<U> _range{};
  FilterPropagateResult _any = FilterPropagateResult::NO_PRUNING_POSSIBLE;
  FilterPropagateResult _of_range = FilterPropagateResult::NO_PRUNING_POSSIBLE;
  Verdict _null = Verdict::Unknown;
  bool _checks;
  bool _dynamic;
  bool _range_known = false;
};

template<typename U>
struct NumberScan final : SegmentScanState {
  NumberScan(const ColumnSegment& segment, U bias, SetBoundsFn<U> set_bounds)
    : part{segment.Pin(), segment.count, bias}, set_bounds{set_bounds} {}

  NumberPart<U> part;
  SetBoundsFn<U> set_bounds;
  std::unique_ptr<ValueFilter<U>> filter;
};

template<typename T>
std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment) {
  using U = StoredOf<T>;
  SetBoundsFn<U> set_bounds = nullptr;
  if constexpr (std::is_integral_v<T>) {
    set_bounds = SetBounds<T>;
  }
  return std::make_unique<NumberScan<U>>(segment, kBias<T>, set_bounds);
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
    if (!part.Stored().Bounds(block, range) || range.least != range.most ||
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

template<typename U, typename RowOf>
void PickInto(NumberPart<U>& part, idx_t count, RowOf&& row_of,
              duckdb::Vector& result, const duckdb::SelectionVector& result_sel,
              idx_t offset) {
  auto* out = duckdb::FlatVector::GetDataMutableUnsafe<U>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  part.Pick(count, row_of, [&](idx_t i, U value, bool valid) IRS_FORCE_INLINE {
    const auto at = offset + result_sel.get_index(i);
    out[at] = value;
    if (!valid) {
      validity.SetInvalid(at);
    }
  });
}

template<typename U>
void Select(const ColumnSegment&, ColumnScanState& state, idx_t count,
            duckdb::Vector& result, idx_t offset,
            const duckdb::SelectionVector& sel, idx_t sel_count,
            ScanVectorType scan_type) {
  auto& part = utils::downCast<NumberScan<U>>(*state.scan_state).part;
  const uint64_t first = state.GetPositionInSegment();
  if (!ScanSame(part, first, count, scan_type, result)) {
    PickInto(
      part, sel_count, [&](idx_t i) { return first + sel.get_index(i); },
      result, duckdb::SelectionVector{}, offset);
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
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t offset) {
  auto& scan = state.GetOrCreateSegmentState<NumberScan<StoredOf<T>>>(
    [&] { return InitScan<T>(segment); });
  PickInto(
    scan.part, count, [&](idx_t i) { return uint64_t{rows[i]}; }, result,
    result_sel, offset);
}

struct FoundPiece {
  Piece piece;
  Found found = Found::None;
  std::array<uint64_t, kMaskWords> mask;
};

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
void Filter(const ColumnSegment& segment, ColumnScanState& state, idx_t count,
            duckdb::Vector& result, duckdb::SelectionVector& sel,
            idx_t& sel_count, duckdb::TableFilterState& filter_state) {
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  auto& scan = utils::downCast<NumberScan<U>>(*state.scan_state);
  auto& part = scan.part;
  if (!scan.filter) [[unlikely]] {
    scan.filter = std::make_unique<ValueFilter<U>>(
      segment.stats.GetType(), filter_state, scan.set_bounds,
      state.dynamic_filter);
  }
  auto& filter = *scan.filter;
  filter.Begin();
  const uint64_t first = state.GetPositionInSegment();
  std::array<FoundPiece, kMostPieces> pieces;
  size_t size = 0;
  size_t unread = 0;
  idx_t next = 0;
  ForEachPiece(first, count, [&](const Piece& piece) {
    auto& found = pieces[size++];
    found.piece = piece;
    if (sel_count == count || AnySelected(sel, sel_count, next, piece)) {
      found.found =
        filter.Find(part.Stored(), piece.block, found.mask.data());
    }
    unread += found.found == Found::Unread ? 1 : 0;
  });
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* out = duckdb::FlatVector::GetDataMutableUnsafe<U>(result);
  if (unread == size) {
    part.Read(first, count, out);
    part.Nulls().ReadValidity(first, count, result, 0);
    FilterRows(sel, result, filter_state, count, sel_count);
    return;
  }
  std::array<uint64_t, duckdb::MASK_WORDS> words{};
  ValidityMask kept{words.data(), STANDARD_VECTOR_SIZE};
  for (auto& found : std::span{pieces}.first(size)) {
    const auto [block, at, rows, done] = found.piece;
    FinishMask(part, filter, found);
    const ValidityMask here{found.mask.data(), kBlockRows};
    if (here.CountValid(at, at + rows) == 0) {
      continue;
    }
    kept.SliceInPlace(here, done, at, rows);
    if (!state.filter_only) {
      part.Read(first + done, rows, out + done);
      part.Nulls().ReadValidity(first + done, rows, result, done);
    }
  }
  KeepSelected(kept, count, sel, sel_count);
}

template<typename U>
void Describe(const ColumnSegment& segment, std::string& out) {
  NumberPart<U>{segment.Pin(), segment.count, U{0}}.Describe(out);
}

template<typename T>
struct GatheredRows {
  explicit GatheredRows(const PartRows& part);

  ScratchVector<StoredOf<T>> values;
  std::vector<uint8_t> any;
  std::vector<uint32_t> nulls;
  duckdb::BaseStatistics stats;
};

template<typename T>
GatheredRows<T>::GatheredRows(const PartRows& part)
  : stats{duckdb::BaseStatistics::CreateEmpty(part.type)} {
  using U = StoredOf<T>;
  SDB_ASSERT(part.rows.count <= std::numeric_limits<uint32_t>::max());
  values.resize(part.rows.count);
  duckdb::StatsWriter<T> writer{part.has_sum};
  size_t done = 0;
  U last = 0;
  for (const auto& chunk : part.rows.chunks) {
    SDB_ASSERT(chunk.data.GetVectorType() == duckdb::VectorType::FLAT_VECTOR);
    const auto rows = chunk.data.size();
    if (rows == 0) {
      continue;
    }
    const auto* from = duckdb::FlatVector::GetDataUnsafe<T>(chunk.data);
    const auto& validity = duckdb::FlatVector::Validity(chunk.data);
    auto* to = values.data() + done;
    if (validity.CheckAllValid(rows)) {
      std::memcpy(to, from, rows * sizeof(T));
      for (idx_t i = 0; i < rows; ++i) {
        writer.UpdateMinMax(from[i]);
      }
    } else {
      any.resize(values.size());
      for (idx_t i = 0; i < rows; ++i) {
        if (validity.RowIsValidUnsafe(i)) {
          writer.UpdateMinMax(from[i]);
          last = std::bit_cast<U>(from[i]);
        } else {
          any[done + i] = 1;
          nulls.push_back(static_cast<uint32_t>(done + i));
        }
        to[i] = last;
      }
    }
    writer.AddRows(from, validity, 0, rows);
    last = to[rows - 1];
    done += rows;
  }
  size_t leading = 0;
  while (leading != nulls.size() && nulls[leading] == leading) {
    ++leading;
  }
  if (leading != values.size()) {
    std::fill_n(values.begin(), leading, values[leading]);
  }
  for (auto& value : values) {
    value = static_cast<U>(value - kBias<T>);
  }
  if (stats.GetStatsType() == duckdb::StatisticsType::NUMERIC_STATS) {
    writer.Merge(stats);
  } else {
    stats.AddCounts(nulls.size(), values.size() - nulls.size());
  }
}

template<typename T>
WrittenPart WritePlain(GatheredRows<T>& rows, encoding::Buffer& bytes) {
  using U = StoredOf<T>;
  bytes.clear();
  auto* const out = encoding::Grow(bytes, rows.values.size() * sizeof(U));
  for (size_t i = 0; i != rows.values.size(); ++i) {
    encoding::WriteAs(out + i * sizeof(U),
                      static_cast<U>(rows.values[i] + kBias<T>));
  }
  return {Kind::Plain, std::move(rows.stats)};
}

template<typename T>
WrittenPart Write(const PartRows& part, Encoder& encoder) {
  using U = StoredOf<T>;
  constexpr size_t kLeastSaved = 64;
  GatheredRows<T> rows{part};
  auto& bytes = encoder.bytes;
  const bool all_valid = rows.nulls.empty();
  if (all_valid && part.compression == Compression::None) {
    return WritePlain<T>(rows, bytes);
  }
  encoder.numbers.Configure(NumberConfigFor(part.compression));
  bytes.push_back(byte_type{0});
  const size_t count = rows.values.size();
  const size_t null_bytes =
    all_valid ? 0 : encoding::RowSetBytes(rows.nulls, count);
  const auto written = encoder.numbers.Write<U>(
    {
      .values = rows.values,
      .any = rows.any,
      .any_bits = 8 * static_cast<double>(null_bytes),
      .floats = std::is_floating_point_v<T>,
    },
    bytes);
  if (all_valid &&
      bytes.size() * kLeastSaved >= count * sizeof(U) * (kLeastSaved - 1)) {
    return WritePlain<T>(rows, bytes);
  }
  auto nulls_in = NullsIn::Nowhere;
  if (written.holds_any) {
    nulls_in = NullsIn::Values;
  } else if (!all_valid) {
    nulls_in = NullsIn::RowSet;
    encoding::WriteRowSet(rows.nulls, count, bytes);
  }
  bytes.front() = static_cast<byte_type>(nulls_in);
  return {Kind::Numbers, std::move(rows.stats)};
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
};

template<typename T>
constexpr Codec kCodec{
  .kind = Kind::Numbers,
  .tables = OnlyValues<kRead<T>>(),
};

}  // namespace

const Codec* NumbersCodec(duckdb::PhysicalType physical) noexcept {
  if (const auto* const wide = WideNumbersCodec(physical)) {
    return wide;
  }
  return Resolve<NumericAxis>(physical, []<typename T> -> const Codec* {
    if constexpr (sizeof(T) <= sizeof(uint64_t)) {
      return &kCodec<T>;
    } else {
      return nullptr;
    }
  });
}

WrittenPart WriteNumbers(const PartRows& part, Encoder& encoder) {
  using WriteFn = WrittenPart (*)(const PartRows&, Encoder&);
  const auto write = Resolve<NumericAxis>(
    part.type.InternalType(), []<typename T> -> WriteFn {
      if constexpr (sizeof(T) <= sizeof(uint64_t)) {
        return &Write<T>;
      } else {
        return nullptr;
      }
    });
  return write ? write(part, encoder) : WriteWideNumbers(part, encoder);
}

}  // namespace irs::codecs
