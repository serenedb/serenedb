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
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/number_config.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/statistics/numeric_sum.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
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
class WideScan final : public SegmentScanState {
 public:
  explicit WideScan(const ColumnSegment& segment) : _bytes{segment.PinPart()} {
    auto in = _bytes.Cursor();
    const auto nulls_in = TakeNullsIn(in);
    _fields = WideFields<T>::Take(in);
    for (auto& numbers : _numbers) {
      numbers.emplace(encoding::OpenNumbers<uint64_t>(in, segment.count));
    }
    _nulls.Open(nulls_in, &**_numbers.front(), in, segment.count);
    in.CheckEnd();
  }

  void Read(uint64_t first, idx_t count, duckdb::Vector& result, idx_t offset) {
    auto* const out =
      duckdb::FlatVector::GetDataMutableUnsafe<T>(result) + offset;
    ForEachPiece(first, count, [&](const Piece& piece) {
      const auto fields = Block(piece.block);
      for (idx_t i = 0; i < piece.rows; ++i) {
        out[piece.done + i] = _fields.Join(fields, piece.at + i);
      }
    });
    _nulls.ReadValidity(first, count, result, offset);
  }

  void ReadNulls(uint64_t first, idx_t count, duckdb::Vector& result) {
    _nulls.ReadValidity(first, count, result, 0);
  }

  template<typename RowOf, typename ToOf>
  void Pick(idx_t count, duckdb::Vector& result, RowOf row_of, ToOf to_of) {
    auto* const out = duckdb::FlatVector::GetDataMutableUnsafe<T>(result);
    auto& validity = duckdb::FlatVector::ValidityMutable(result);
    ForEachBlockOf(count, row_of, [&](uint64_t block, idx_t from, idx_t end) {
      const auto fields = Block(block);
      for (auto i = from; i != end; ++i) {
        out[to_of(i)] = _fields.Join(fields, row_of(i) % kBlockRows);
      }
      if (const auto* const valid = _nulls.Valid(block)) {
        PickNulls(valid, from, end, row_of, to_of, validity);
      }
    });
  }

  void Describe(std::string& out) const {
    out += _nulls.Apart() ? "nulls+wide(" : "wide(";
    for (size_t field = 0; field != _numbers.size(); ++field) {
      out += field == 0 ? "" : ", ";
      (*_numbers[field])->Describe(out);
    }
    out += ")";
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

  PinnedPart _bytes;
  WideFields<T> _fields;
  std::array<std::optional<encoding::NumberCursor<uint64_t>>, kFields> _numbers;
  RowNulls _nulls;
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
    .Pick(
      sel_count, result,
      [first, rows = sel.data()](idx_t i) IRS_FORCE_INLINE {
        return first + rows[i];
      },
      [offset](idx_t i) IRS_FORCE_INLINE { return offset + i; });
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
    .Pick(
      count, result,
      [rows](idx_t i) IRS_FORCE_INLINE { return uint64_t{rows[i]}; },
      [&](idx_t i) { return offset + result_sel.get_index(i); });
}

template<typename T>
void Describe(const ColumnSegment& segment, std::string& out) {
  WideScan<T>{segment}.Describe(out);
}

template<typename T>
class WideCollector final : public RowCollector {
 public:
  WideCollector(const duckdb::LogicalType& type, bool has_sum) : _type{type} {
    if constexpr (kBounded) {
      _stats = Stats{has_sum};
    }
  }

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
      if constexpr (kBounded) {
        _stats.UpdateMinMax(values[at]);
        _sum.Add(values[at]);
      }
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
  static constexpr bool kBounded = !std::is_same_v<T, duckdb::interval_t>;
  static constexpr bool kSummed = duckdb::SUMMABLE<T>;

  struct NoSum {
    void Add(const T&) noexcept {}
  };

  using Stats = duckdb::StatsWriter<std::conditional_t<kBounded, T, void>>;

  duckdb::LogicalType _type;
  std::vector<T> _values;
  std::vector<uint32_t> _nulls;
  Stats _stats;
  [[no_unique_address]] std::conditional_t<kSummed, duckdb::ValueSum<T>, NoSum>
    _sum;
};

template<typename T>
WrittenPart WideCollector<T>::Write(const PartTarget& target) {
  const size_t count = _values.size();
  auto stats = duckdb::BaseStatistics::CreateEmpty(_type);
  _stats.Merge(stats);
  bool constant = _nulls.size() == count;
  if constexpr (kBounded) {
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
  writer.Configure(NumberConfigFor(target.compression));
  bytes.push_back(byte_type{0});
  const auto fields = WideFields<T>::Of(_values);
  fields.Put(bytes);
  const size_t null_bytes =
    _nulls.empty() ? 0 : encoding::RowSetBytes(_nulls, count);
  auto nulls_in = _nulls.empty() ? NullsIn::Nowhere : NullsIn::RowSet;
  std::vector<uint64_t> numbers(count);
  for (size_t field = 0; field != WideFields<T>::kFields; ++field) {
    for (size_t i = 0; i != count; ++i) {
      numbers[i] = fields.Field(_values[i], field);
    }
    const auto written = writer.Write<uint64_t>(
      {
        .values = numbers,
        .any = any,
        .any_bits = field == 0 ? 8 * static_cast<double>(null_bytes) : 0,
      },
      bytes);
    if (field == 0 && written.holds_any) {
      nulls_in = NullsIn::Values;
    }
  }
  if (nulls_in == NullsIn::RowSet) {
    encoding::WriteRowSet(_nulls, count, bytes);
  }
  bytes.front() = static_cast<byte_type>(nulls_in);
  return {Kind::Numbers, std::move(stats)};
}

template<typename T>
constexpr ReadFunctions kRead{
  .init_scan = InitScan<T>,
  .scan = Scan<T>,
  .select = Select<T>,
  .scan_nulls = ScanNulls<T>,
  .fetch_rows = FetchRows<T>,
  .describe = Describe<T>,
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
