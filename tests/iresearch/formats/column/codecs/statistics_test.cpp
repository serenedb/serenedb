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
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/utils/meta/enum_name.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/codecs/column_checks.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;
using duckdb::BaseStatistics;
using duckdb::FilterPropagateResult;
using duckdb::NumericStats;
using duckdb::StringStats;
using irs::codecs::Kind;

bool Less(const Value& l, const Value& r) {
  return duckdb::ValueOperations::LessThan(l, r);
}

class ColumnStatisticsTest : public TestBase {
 protected:
  static void ExpectSum(const BaseStatistics& stats,
                        std::span<const Value> given) {
    if (!BaseStatistics::CanHaveSum(stats.GetType())) {
      return;
    }
    const bool texts =
      stats.GetType().InternalType() == duckdb::PhysicalType::VARCHAR;
    duckdb::hugeint_t sum{0};
    for (const auto& value : given) {
      const auto term = texts ? duckdb::hugeint_t{static_cast<int64_t>(
                                  duckdb::StringValue::Get(value).size())}
                        : value.type().id() == duckdb::LogicalTypeId::DECIMAL
                          ? duckdb::IntegralValue::Get(value)
                          : value.DefaultCastAs(LogicalType::HUGEINT)
                              .GetValue<duckdb::hugeint_t>();
      if (!duckdb::Hugeint::TryAddInPlace(sum, term)) {
        return;
      }
    }
    ASSERT_TRUE(stats.Sum());
    ASSERT_EQ(sum, *stats.Sum());
  }

  static void ExpectTexts(const BaseStatistics& stats,
                          std::span<const Value> given) {
    size_t shortest = std::numeric_limits<size_t>::max();
    size_t longest = 0;
    bool ascii = true;
    std::vector<std::string> texts;
    for (const auto& value : given) {
      const auto& text = texts.emplace_back(duckdb::StringValue::Get(value));
      shortest = std::min(shortest, text.size());
      longest = std::max(longest, text.size());
      ascii = ascii && absl::c_all_of(text, [](char c) {
                return static_cast<uint8_t>(c) < 0x80;
              });
    }
    ASSERT_TRUE(StringStats::HasMaxStringLength(stats));
    EXPECT_EQ(longest, StringStats::MaxStringLength(stats));
    ASSERT_TRUE(StringStats::MinStringLength(stats).IsValid());
    EXPECT_EQ(shortest, StringStats::MinStringLength(stats).GetIndex());
    EXPECT_EQ(!ascii && stats.GetType().id() == duckdb::LogicalTypeId::VARCHAR,
              StringStats::CanContainUnicode(stats));
    ASSERT_TRUE(StringStats::HasMinMax(stats));
    const auto [least, most] = absl::c_minmax_element(texts);
    const auto low = StringStats::Min(stats);
    const auto high = StringStats::Max(stats);
    EXPECT_TRUE(least->starts_with(low)) << *least << " from " << low;
    EXPECT_TRUE(StringStats::GetMinType(stats) ==
                  duckdb::StringStatsType::TRUNCATED_STATS ||
                *least == low);
    EXPECT_TRUE(StringStats::GetMaxType(stats) ==
                  duckdb::StringStatsType::TRUNCATED_STATS ||
                *most == high)
      << *most << " up to " << high;
  }

  static void ExpectVerdicts(const BaseStatistics& stats,
                             std::span<const Value> rows,
                             std::span<const Value> given, const Value& other) {
    const auto [least, most] = absl::c_minmax_element(given, Less);
    const std::vector<std::vector<Value>> keys{
      {*least, *most, given[given.size() / 2]},
      {other, other, other},
    };
    for (const auto& key : keys) {
      for (const auto& form :
           FilterForms(stats.GetType(), key[0], key[1], key[2])) {
        const auto verdict = form.filter.CheckStatistics(stats);
        const auto passing = static_cast<size_t>(absl::c_count_if(
          rows, [&](const Value& v) { return form.passes(v); }));
        SCOPED_TRACE(absl::StrCat(form.name, " ", key[0].ToString(), " ",
                                  key[1].ToString(), " ", key[2].ToString()));
        switch (verdict) {
          case FilterPropagateResult::FILTER_ALWAYS_TRUE:
            ASSERT_EQ(rows.size(), passing);
            break;
          case FilterPropagateResult::FILTER_TRUE_OR_NULL:
            ASSERT_EQ(given.size(), passing);
            break;
          case FilterPropagateResult::FILTER_ALWAYS_FALSE:
          case FilterPropagateResult::FILTER_FALSE_OR_NULL:
            ASSERT_EQ(0, passing);
            break;
          case FilterPropagateResult::NO_PRUNING_POSSIBLE:
            break;
        }
      }
    }
  }

  static void Expect(const BaseStatistics& stats, std::span<const Value> rows,
                     const Value& other) {
    std::vector<Value> given;
    for (const auto& row : rows) {
      if (!row.IsNull()) {
        given.push_back(row);
      }
    }
    EXPECT_EQ(given.size() != rows.size(), stats.CanHaveNull());
    EXPECT_EQ(!given.empty(), stats.CanHaveNoNull());
    ASSERT_TRUE(stats.NullCount().IsValid());
    EXPECT_EQ(rows.size() - given.size(), stats.NullCount().GetIndex());
    ASSERT_TRUE(stats.ValueCount().IsValid());
    EXPECT_EQ(given.size(), stats.ValueCount().GetIndex());
    if (given.empty()) {
      return;
    }
    ASSERT_NO_FATAL_FAILURE(ExpectSum(stats, given));
    switch (stats.GetStatsType()) {
      case duckdb::StatisticsType::STRING_STATS:
        ASSERT_NO_FATAL_FAILURE(ExpectTexts(stats, given));
        break;
      case duckdb::StatisticsType::NUMERIC_STATS: {
        ASSERT_EQ(stats.GetType().id() != duckdb::LogicalTypeId::INTERVAL,
                  NumericStats::HasMinMax(stats));
        if (!NumericStats::HasMinMax(stats)) {
          break;
        }
        const auto [least, most] = absl::c_minmax_element(given, Less);
        EXPECT_TRUE(Value::NotDistinctFrom(*least, NumericStats::Min(stats)))
          << least->ToString() << " != " << NumericStats::Min(stats).ToString();
        EXPECT_TRUE(Value::NotDistinctFrom(*most, NumericStats::Max(stats)))
          << most->ToString() << " != " << NumericStats::Max(stats).ToString();
        break;
      }
      default:
        return;
    }
    ASSERT_NO_FATAL_FAILURE(ExpectVerdicts(stats, rows, given, other));
  }

  static void Check(const Case& c) {
    SCOPED_TRACE(c.name);
    const auto rows = ExpectedRows(c);
    const auto some =
      absl::c_find_if(rows, [](const Value& v) { return !v.IsNull(); });
    const auto other = some == rows.end() ? Value{c.type} : *some;
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(magic_enum::enum_name(compression));
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, rows, compression));
      irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(nullptr, col);
      size_t first = 0;
      for (const auto& block : col->DataBlocks()) {
        SCOPED_TRACE(first);
        ASSERT_NO_FATAL_FAILURE(
          Expect(block.statistics,
                 std::span{rows}.subspan(first, block.tuple_count), other));
        first += block.tuple_count;
      }
      ASSERT_EQ(rows.size(), first);
      ASSERT_NO_FATAL_FAILURE(Expect(col->MergedStatistics(), rows, other));
    }
  }
};

TEST_F(ColumnStatisticsTest, OfIntegers) { IntegerCases(Check); }

TEST_F(ColumnStatisticsTest, OfTheEdgesOfTheIntegerTypes) { EdgeCases(Check); }

TEST_F(ColumnStatisticsTest, OfFloats) { FloatCases(Check); }

TEST_F(ColumnStatisticsTest, OfBooleans) { BooleanCases(Check); }

TEST_F(ColumnStatisticsTest, OfConstants) { ConstantCases(Check); }

TEST_F(ColumnStatisticsTest, OfDatesTimesDecimalsAndIds) {
  OtherTypeCases(Check);
}

TEST_F(ColumnStatisticsTest, OfTexts) {
  TextCases(Check);
  ShapedTextCases(Check);
}

TEST_F(ColumnStatisticsTest, OfRowGroupsThatEndInsideAVector) {
  OddBlockCases(Check);
}

template<typename T>
struct FloatShape {
  std::string name;
  std::function<std::optional<T>(uint64_t)> at;
};

template<typename T>
std::vector<FloatShape<T>> FloatShapes() {
  using Limits = std::numeric_limits<T>;
  static const std::vector<T> kSpecials{
    Limits::quiet_NaN(),
    -Limits::quiet_NaN(),
    T{0},
    -T{0},
    Limits::infinity(),
    -Limits::infinity(),
    Limits::denorm_min(),
    Limits::max(),
    Limits::lowest(),
    T{1.5},
    T{-2.25},
  };
  using Row = std::optional<T>;
  return {
    {"specials with nulls",
     [](uint64_t g) -> Row {
       if (g % 11 == 4) {
         return std::nullopt;
       }
       return kSpecials[Mix(g / 3) % kSpecials.size()];
     }},
    {"runs of specials",
     [](uint64_t g) -> Row { return kSpecials[g / 50 % kSpecials.size()]; }},
    {"nothing in the first vector",
     [](uint64_t g) -> Row {
       return g % 4096 < 2048 ? Row{} : Row{static_cast<T>(g % 77) + T{0.5}};
     }},
    {"both zeros",
     [](uint64_t g) -> Row { return g / 40 % 2 == 0 ? T{0} : -T{0}; }},
    {"a zero of the other sign",
     [](uint64_t g) -> Row { return g % 4096 == 4000 ? -T{0} : T{0}; }},
    {"zeros of one sign per row group",
     [](uint64_t g) -> Row { return g / 4096 % 2 == 0 ? -T{0} : T{0}; }},
    {"negative zeros and less",
     [](uint64_t g) -> Row { return g / 40 % 2 == 0 ? -T{0} : T{-3}; }},
    {"no numbers",
     [](uint64_t g) -> Row {
       return g / 9 % 2 == 0 ? Limits::quiet_NaN() : -Limits::quiet_NaN();
     }},
    {"no numbers but one",
     [](uint64_t g) -> Row { return g == 4321 ? T{7} : Limits::quiet_NaN(); }},
    {"decimals with others",
     [](uint64_t g) -> Row {
       return g % 200 == 3 ? kSpecials[g / 200 % kSpecials.size()]
                           : static_cast<T>(Mix(g) % 10000) / 100;
     }},
    {"numbers with every bit",
     [](uint64_t g) -> Row {
       return g % 300 == 3 ? kSpecials[g / 300 % kSpecials.size()]
                           : static_cast<T>(Mix(g / 5) % 1000) / T{7} - T{60};
     }},
  };
}

template<typename T, typename Bits>
void CheckFloatBits(const LogicalType& type) {
  constexpr uint64_t kFloats = 3 * 4096 + 700;
  for (const auto& shape : FloatShapes<T>()) {
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(absl::StrCat(type.ToString(), " ", shape.name, " ",
                                magic_enum::enum_name(compression)));
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      {
        irs::ColWriter w{dir.Tracker(kSeg)};
        auto& column = w.OpenColumn(
          kField, type, {.row_group_size = 4096, .compression = compression});
        for (uint64_t pos = 0; pos < kFloats; pos += STANDARD_VECTOR_SIZE) {
          const auto take =
            std::min<uint64_t>(kFloats - pos, STANDARD_VECTOR_SIZE);
          duckdb::Vector rows{type, STANDARD_VECTOR_SIZE};
          auto* const values = duckdb::FlatVector::GetDataMutable<T>(rows);
          for (duckdb::idx_t k = 0; k != take; ++k) {
            if (const auto value = shape.at(pos + k)) {
              values[k] = *value;
            } else {
              duckdb::FlatVector::ValidityMutable(rows).SetInvalid(k);
            }
          }
          duckdb::FlatVector::SetSize(rows, take);
          column.Append(rows, take);
        }
        w.Commit(0);
        dir.Seal(kSeg, *w.TakeReader());
      }
      irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(nullptr, col);
      const auto expect = [&](const duckdb::Vector& out, duckdb::idx_t at,
                              uint64_t row) {
        const auto want = shape.at(row);
        ASSERT_EQ(want.has_value(),
                  duckdb::FlatVector::Validity(out).RowIsValid(at))
          << "row " << row;
        if (!want) {
          return;
        }
        const auto got = duckdb::FlatVector::GetData<T>(out)[at];
        const auto kind = col->DataBlocks()[col->Locate(row).block].codec->kind;
        if (kind == Kind::Constant && std::isnan(*want)) {
          ASSERT_TRUE(std::isnan(got)) << "row " << row;
          return;
        }
        ASSERT_EQ(std::bit_cast<Bits>(*want), std::bit_cast<Bits>(got))
          << "row " << row;
      };
      auto state = col->InitScan(r.Ctx());
      for (uint64_t pos = 0; pos < kFloats; pos += STANDARD_VECTOR_SIZE) {
        const auto take =
          std::min<uint64_t>(kFloats - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
        col->Scan(state, out, take);
        out.Flatten();
        for (duckdb::idx_t k = 0; k != take; ++k) {
          ASSERT_NO_FATAL_FAILURE(expect(out, k, pos + k));
        }
      }
      irs::ColumnReader::PointReader points{r, *col};
      duckdb::Vector one{type, 1};
      for (uint64_t row = 0; row < kFloats; row += 13) {
        duckdb::FlatVector::ValidityMutable(one).Reset();
        points.FetchRow(row, one, 0);
        ASSERT_NO_FATAL_FAILURE(expect(one, 0, row));
      }
      std::vector<Value> given;
      for (uint64_t row = 0; row != kFloats; ++row) {
        if (const auto value = shape.at(row)) {
          given.push_back(std::is_same_v<T, float>
                            ? Value::FLOAT(static_cast<float>(*value))
                            : Value::DOUBLE(*value));
        }
      }
      const auto& stats = col->MergedStatistics();
      EXPECT_EQ(given.size(), stats.ValueCount().GetIndex());
      ASSERT_TRUE(NumericStats::HasMinMax(stats));
      const auto [least, most] = absl::c_minmax_element(given, Less);
      EXPECT_TRUE(Value::NotDistinctFrom(*least, NumericStats::Min(stats)))
        << least->ToString() << " != " << NumericStats::Min(stats).ToString();
      EXPECT_TRUE(Value::NotDistinctFrom(*most, NumericStats::Max(stats)))
        << most->ToString() << " != " << NumericStats::Max(stats).ToString();
    }
  }
}

TEST_F(ColumnStatisticsTest, FloatsKeepEveryBitAndTheirBounds) {
  CheckFloatBits<float, uint32_t>(LogicalType::FLOAT);
  CheckFloatBits<double, uint64_t>(LogicalType::DOUBLE);
}

TEST_F(ColumnStatisticsTest, RowGroupsOfOneValueStoreNothingBesideIt) {
  constexpr uint32_t kGroup = 2048;
  const std::vector<Kind> kinds{Kind::Constant, Kind::Constant, Kind::Numbers,
                                Kind::Constant, Kind::Numbers};
  auto types = IntegerTypes();
  types.push_back(LogicalType::DOUBLE);
  types.push_back(LogicalType::DATE);
  types.push_back(LogicalType::DECIMAL(9, 2));
  for (const auto& type : types) {
    SCOPED_TRACE(type.ToString());
    const auto value = [&](int64_t v) {
      return type.id() == duckdb::LogicalTypeId::DATE
               ? Value::DATE(duckdb::date_t{static_cast<int32_t>(v)})
               : Int(type, v);
    };
    const Case c{
      "one value or almost",
      type,
      [](uint64_t g) {
        return g / kGroup != 1 && (g / kGroup != 4 || g % 3 != 0);
      },
      [&](uint64_t g) {
        return value(g / kGroup == 2 && g % kGroup == 2000 ? 12 : 11);
      },
      kinds.size() * kGroup,
      kGroup};
    const auto rows = ExpectedRows(c);
    for (const auto compression :
         {irs::Compression::Default, irs::Compression::Compact}) {
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, rows, compression));
      irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(nullptr, col);
      const auto blocks = col->DataBlocks();
      ASSERT_EQ(kinds.size(), blocks.size());
      for (size_t group = 0; group != blocks.size(); ++group) {
        EXPECT_EQ(kinds[group], blocks[group].codec->kind) << group;
        if (kinds[group] == Kind::Constant) {
          EXPECT_EQ(0, blocks[group].byte_size) << group;
        }
      }
      ASSERT_NO_FATAL_FAILURE(CheckWholeScan({r, r.Ctx(), *col, rows, kGroup}));
    }
  }
}

TEST_F(ColumnStatisticsTest, RowGroupsOfNullsStoreNothing) {
  auto types = IntegerTypes();
  types.insert(types.end(),
               {LogicalType::DOUBLE, LogicalType::BOOLEAN, LogicalType::VARCHAR,
                LogicalType::BLOB, LogicalType::UUID, LogicalType::INTERVAL,
                LogicalType::DECIMAL(38, 2)});
  for (const auto& type : types) {
    const Case c{type.ToString(), type,
                 [](uint64_t g) { return g / kRgSize % 2 == 1; },
                 [&](uint64_t g) { return SomeValue(type, g); }, 4 * kRgSize};
    const auto rows = ExpectedRows(c);
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(
        absl::StrCat(c.name, ", ", magic_enum::enum_name(compression)));
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, rows, compression));
      irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(nullptr, col);
      const auto blocks = col->DataBlocks();
      ASSERT_EQ(4, blocks.size());
      for (size_t group = 0; group != blocks.size(); ++group) {
        EXPECT_EQ(group % 2 == 0, blocks[group].codec->kind == Kind::Constant)
          << group;
        EXPECT_EQ(group % 2 == 0, blocks[group].byte_size == 0) << group;
      }
      ASSERT_NO_FATAL_FAILURE(
        CheckWholeScan({r, r.Ctx(), *col, rows, c.rg_size}));
    }
  }
}

TEST_F(ColumnStatisticsTest, NullsOfNestedColumnsAreCountedPerRowGroup) {
  const auto pair = LogicalType::STRUCT(
    {{"number", LogicalType::INTEGER}, {"text", LogicalType::VARCHAR}});
  const auto list = LogicalType::LIST(LogicalType::INTEGER);
  const auto array = LogicalType::ARRAY(LogicalType::INTEGER, 2);
  const auto map = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER);
  const auto number = [](uint64_t g) {
    return Value::INTEGER(static_cast<int32_t>(g % 1000));
  };
  const auto valid = [](uint64_t g) {
    const auto row = g % kRgSize;
    switch (g / kRgSize) {
      case 0:
        return true;
      case 1:
        return false;
      case 2:
        return Mix(g) % 5 != 0;
      case 3:
        return row != kRgSize - 1;
      case 4:
        return row == 0;
      default:
        return row / 1000 % 2 == 0;
    }
  };
  const std::vector<Case> cases{
    {"a struct", pair, valid,
     [&](uint64_t g) {
       return Value::STRUCT(pair, {number(g), Value{absl::StrCat("t", g)}});
     }},
    {"a list", list, valid,
     [&](uint64_t g) {
       return Value::LIST(LogicalType::INTEGER,
                          std::vector<Value>(g % 3, number(g)));
     }},
    {"an array", array, valid,
     [&](uint64_t g) {
       return Value::ARRAY(LogicalType::INTEGER, {number(g), number(g + 1)});
     }},
    {"a map", map, valid,
     [&](uint64_t g) {
       return Value::MAP(LogicalType::VARCHAR, LogicalType::INTEGER,
                         {Value{"key"}}, {number(g)});
     }},
  };
  for (auto c : cases) {
    c.rows = 5 * kRgSize + 2500;
    const auto rows = ExpectedRows(c);
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(
        absl::StrCat(c.name, ", ", magic_enum::enum_name(compression)));
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, rows, compression));
      irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(nullptr, col);
      ASSERT_TRUE(col->HasValidity());
      const auto blocks = col->Validity()->DataBlocks();
      ASSERT_EQ(6, blocks.size());
      size_t first = 0;
      size_t all_nulls = 0;
      for (const auto& block : blocks) {
        SCOPED_TRACE(first);
        const auto nulls = static_cast<size_t>(
          absl::c_count_if(std::span{rows}.subspan(first, block.tuple_count),
                           [](const Value& v) { return v.IsNull(); }));
        EXPECT_EQ(Kind::Nulls, block.codec->kind);
        EXPECT_EQ(nulls, block.statistics.NullCount().GetIndex());
        EXPECT_EQ(block.tuple_count - nulls,
                  block.statistics.ValueCount().GetIndex());
        EXPECT_EQ(nulls != 0, block.statistics.CanHaveNull());
        EXPECT_EQ(nulls != block.tuple_count, block.statistics.CanHaveNoNull());
        EXPECT_EQ(nulls == 0 || nulls == block.tuple_count,
                  block.byte_size == 0);
        first += block.tuple_count;
        all_nulls += nulls;
      }
      ASSERT_EQ(rows.size(), first);
      EXPECT_EQ(all_nulls, col->MergedStatistics().NullCount().GetIndex());
      ASSERT_NO_FATAL_FAILURE(
        CheckWholeScan({r, r.Ctx(), *col, rows, c.rg_size}));
    }
  }
}

TEST_F(ColumnStatisticsTest, VectorsOfOneValueAreConstantVectors) {
  constexpr uint64_t kRun = 5000;
  constexpr uint64_t kValues = 40000;
  const auto one_run = [&](uint64_t pos) {
    const auto end = std::min<uint64_t>(pos + STANDARD_VECTOR_SIZE, kValues);
    return pos / kRun == (end - 1) / kRun;
  };
  for (const LogicalType type : {LogicalType::BOOLEAN, LogicalType::SMALLINT,
                                 LogicalType::BIGINT, LogicalType::UBIGINT}) {
    SCOPED_TRACE(type.ToString());
    const Case c{
      "long runs",
      type,
      All,
      [&](uint64_t g) { return Int(type, static_cast<int64_t>(g / kRun % 2)); },
      kValues,
      16384};
    const auto rows = ExpectedRows(c);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, rows, irs::Compression::Default));
    irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(nullptr, col);
    const ColumnUnderTest column{r, r.Ctx(), *col, rows, c.rg_size};
    auto state = column.Open();
    size_t constant = 0;
    for (uint64_t pos = 0; pos < kValues; pos += STANDARD_VECTOR_SIZE) {
      const auto take = std::min<uint64_t>(kValues - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, take);
      if (out.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
        EXPECT_TRUE(one_run(pos)) << pos;
        ++constant;
      }
      for (duckdb::idx_t k = 0; k < take; k += 331) {
        ASSERT_NO_FATAL_FAILURE(ExpectRow(column, out, k, pos + k));
      }
    }
    EXPECT_LE(8, constant);
  }
}

}  // namespace
