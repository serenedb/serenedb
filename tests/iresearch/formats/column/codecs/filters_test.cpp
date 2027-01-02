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
#include <absl/container/flat_hash_set.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/filter/dynamic_filter_data.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/utils/meta/enum_name.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/codecs/column_checks.hpp"
#include "tests/iresearch/formats/column/column_filter.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/formats/column/text_values.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;
using irs::codecs::Kind;
using Cmp = duckdb::ExpressionType;

std::vector<Value> InOrder(const std::vector<Value>& rows) {
  std::vector<Value> sorted;
  for (size_t row = 0; row < rows.size(); row += 7) {
    if (!rows[row].IsNull()) {
      sorted.push_back(rows[row]);
    }
  }
  absl::c_sort(sorted, [](const Value& l, const Value& r) {
    return duckdb::ValueOperations::LessThan(l, r);
  });
  return sorted;
}

class ColumnFiltersTest : public TestBase {
 protected:
  template<typename Check>
  static void InEveryConfig(const Case& c, Check&& check) {
    SCOPED_TRACE(c.name);
    const auto rows = ExpectedRows(c);
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(magic_enum::enum_name(compression.kind));
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, rows, compression));
      irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(nullptr, col);
      ASSERT_NO_FATAL_FAILURE(
        check(ColumnUnderTest{r, r.Ctx(), *col, rows, c.rg_size}));
    }
  }

  static void CheckMovingBound(const ColumnUnderTest& c) {
    const auto sorted = InOrder(c.rows);
    if (sorted.empty()) {
      return;
    }
    const auto vectors =
      (c.Rows() + STANDARD_VECTOR_SIZE - 1) / uint64_t{STANDARD_VECTOR_SIZE};
    for (const auto cmp :
         {Cmp::COMPARE_LESSTHANOREQUALTO, Cmp::COMPARE_LESSTHAN,
          Cmp::COMPARE_GREATERTHAN, Cmp::COMPARE_GREATERTHANOREQUALTO}) {
      SCOPED_TRACE(magic_enum::enum_name(cmp));
      const bool falls =
        cmp == Cmp::COMPARE_LESSTHANOREQUALTO || cmp == Cmp::COMPARE_LESSTHAN;
      const auto bound =
        std::make_shared<duckdb::DynamicFilterData>(cmp, c.Type());
      const auto filter = tests::Within(bound, c.Type());
      const auto filter_state = filter.State();
      auto state = c.Open();
      state.st.dynamic_filter = true;
      Value key;
      for (uint64_t anchor = 0; anchor < c.Rows();
           anchor += STANDARD_VECTOR_SIZE) {
        const auto vector = anchor / STANDARD_VECTOR_SIZE;
        if (vector != 0) {
          const auto at = sorted.size() * vector / (vectors + 1);
          key = sorted[falls ? sorted.size() - 1 - at : at];
          bound->SetValue(key);
        }
        const auto span =
          std::min<uint64_t>(c.Rows() - anchor, STANDARD_VECTOR_SIZE);
        const duckdb::idx_t stride = vector % 3 == 1 ? 5 : 1;
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        duckdb::idx_t offered = 0;
        for (duckdb::idx_t i = 0; i < span; i += stride) {
          sel.set_index(offered++, i);
        }
        duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
        const auto kept =
          c.column.GatherFilter(state, anchor, span, sel, offered,
                                *filter_state, irs::NullCheckKind::None, out);
        duckdb::idx_t next = 0;
        for (duckdb::idx_t i = 0; i < span; i += stride) {
          const auto row = anchor + i;
          const auto& value = c.rows[row];
          const bool within = vector == 0 || Holds(cmp, value, key);
          const bool got = next < kept && sel.get_index(next) == i;
          next += got ? 1 : 0;
          const auto block = c.column.Locate(row).block;
          if (c.column.DataBlocks()[block].codec->kind == Kind::Constant) {
            ASSERT_TRUE(got || !within) << "row " << row;
          } else {
            ASSERT_EQ(within, got)
              << "row " << row << " value " << value.ToString() << " bound "
              << key.ToString();
          }
          if (got) {
            ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, i, row));
          }
        }
        ASSERT_EQ(next, kept);
      }
    }
  }

  static void CheckAfterOtherReads(const ColumnUnderTest& c) {
    const auto sorted = InOrder(c.rows);
    if (sorted.empty()) {
      return;
    }
    const auto& key = sorted[sorted.size() / 2];
    for (const auto cmp : {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL,
                           Cmp::COMPARE_LESSTHAN, Cmp::COMPARE_GREATERTHAN}) {
      const auto filter = tests::Compared(cmp, key);
      for (const uint64_t read :
           {uint64_t{40}, uint64_t{700}, uint64_t{STANDARD_VECTOR_SIZE}}) {
        SCOPED_TRACE(
          absl::StrCat(magic_enum::enum_name(cmp), " after ", read, " rows"));
        const auto filter_state = filter.State();
        auto state = c.Open();
        for (uint64_t anchor = 0; anchor < c.Rows();
             anchor += STANDARD_VECTOR_SIZE) {
          const auto span =
            std::min<uint64_t>(c.Rows() - anchor, STANDARD_VECTOR_SIZE);
          if (anchor / STANDARD_VECTOR_SIZE % 2 == 0) {
            duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
            const auto take = std::min(read, span);
            c.column.Skip(state, anchor - c.column.GatherCursor(state));
            c.column.ScanCount(state, out, take, 0);
            for (duckdb::idx_t k = 0; k != take; ++k) {
              ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, k, anchor + k));
            }
            continue;
          }
          duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
          for (duckdb::idx_t i = 0; i != span; ++i) {
            sel.set_index(i, i);
          }
          duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
          const auto kept =
            c.column.GatherFilter(state, anchor, span, sel, span, *filter_state,
                                  irs::NullCheckKind::None, out);
          duckdb::idx_t next = 0;
          for (duckdb::idx_t i = 0; i != span; ++i) {
            const bool got = next < kept && sel.get_index(next) == i;
            next += got ? 1 : 0;
            ASSERT_EQ(Holds(cmp, c.rows[anchor + i], key), got)
              << "row " << anchor + i;
            if (got) {
              ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, i, anchor + i));
            }
          }
          ASSERT_EQ(next, kept);
        }
      }
    }
  }

  static void CheckReusedVector(const ColumnUnderTest& c) {
    const auto filter = tests::NullChecked(false);
    const auto filter_state = filter.State();
    auto state = c.Open();
    irs::ColumnReader::VectorScratch scratch{c.Type()};
    for (uint64_t anchor = 0; anchor < c.Rows();
         anchor += STANDARD_VECTOR_SIZE) {
      auto& out = scratch.Reset();
      duckdb::FlatVector::ValidityMutable(out).SetAllInvalid(
        STANDARD_VECTOR_SIZE);
      const auto span =
        std::min<uint64_t>(c.Rows() - anchor, STANDARD_VECTOR_SIZE);
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t i = 0; i != span; ++i) {
        sel.set_index(i, i);
      }
      const auto kept =
        c.column.GatherFilter(state, anchor, span, sel, span, *filter_state,
                              irs::NullCheckKind::None, out);
      duckdb::idx_t next = 0;
      for (duckdb::idx_t i = 0; i != span; ++i) {
        const bool got = next < kept && sel.get_index(next) == i;
        next += got ? 1 : 0;
        ASSERT_EQ(!c.rows[anchor + i].IsNull(), got) << "row " << anchor + i;
        if (got) {
          ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, i, anchor + i));
        }
      }
    }
  }

  static void Check(const Case& c) {
    InEveryConfig(c, [](const ColumnUnderTest& column) {
      ASSERT_NO_FATAL_FAILURE(CheckMovingBound(column));
      ASSERT_NO_FATAL_FAILURE(CheckAfterOtherReads(column));
      ASSERT_NO_FATAL_FAILURE(CheckReusedVector(column));
    });
  }
};

TEST_F(ColumnFiltersTest, MovingBoundsAndMixedReadsOfIntegers) {
  IntegerCases(Check);
}

TEST_F(ColumnFiltersTest, MovingBoundsAndMixedReadsOfFloats) {
  FloatCases(Check);
}

TEST_F(ColumnFiltersTest, MovingBoundsAndMixedReadsOfTexts) {
  TextCases(Check);
}

TEST_F(ColumnFiltersTest, MovingBoundsAndMixedReadsOfNumbersInAFrame) {
  ShapedTextCases(Check);
}

TEST_F(ColumnFiltersTest, MovingBoundsAndMixedReadsOfConstants) {
  ConstantCases(Check);
}

TEST_F(ColumnFiltersTest, MovingBoundsAndMixedReadsOfDatesDecimalsAndIds) {
  OtherTypeCases(Check);
}

TEST_F(ColumnFiltersTest, MovingBoundsAndMixedReadsAcrossOddRowGroups) {
  OddBlockCases(Check);
}

TEST_F(ColumnFiltersTest, MovingBoundsAndMixedReadsOfLargeRowGroups) {
  LargeGroupCases(Check);
}

TEST_F(ColumnFiltersTest, BlocksKnowTheirRangeWhereTheirEncodingDoesNot) {
  constexpr uint32_t kGroup = 40960;
  const auto bounded = [](const std::function<uint64_t(uint64_t)>& row_of) {
    const Case c{
      "visits",
      LogicalType::BIGINT,
      All,
      [&](uint64_t g) {
        return Value::BIGINT(static_cast<int64_t>(VisitTime(row_of(g))));
      },
      kGroup,
      kGroup};
    size_t parts = 0;
    for (const auto compression :
         {irs::Compression::Default, irs::Compression::Compact}) {
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      WriteCase(dir, c, ExpectedRows(c), compression);
      irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
      for (const auto& part :
           tests::text::DescribedBlocks(r, *r.Column(kField))) {
        parts += absl::StrContains(part, "bounds+") ? 1 : 0;
      }
    }
    return parts;
  };
  EXPECT_EQ(2, bounded([](uint64_t g) { return g; }));
  EXPECT_EQ(0,
            bounded([](uint64_t g) { return Mix(g / 20) % kGroup + g % 20; }));
}

TEST_F(ColumnFiltersTest, ConjunctionsOfRangesKeepTheirOverlap) {
  const auto tenant = [](uint64_t k) {
    return absl::StrCat("tenant-", absl::Dec(k, absl::kZeroPad5), "/item");
  };
  const auto check = [&](const Case& c, const Value& lo, const Value& hi) {
    InEveryConfig(c, [&](const ColumnUnderTest& column) {
      const auto at_least = tests::RowwiseFilter::Passes{[&](const Value& v) {
        return Holds(Cmp::COMPARE_GREATERTHANOREQUALTO, v, lo) &&
               Holds(Cmp::COMPARE_LESSTHAN, v, hi);
      }};
      std::vector<FilterForm> forms;
      forms.push_back(
        {"from the lower bound",
         tests::Both(tests::Compared(Cmp::COMPARE_GREATERTHANOREQUALTO, lo),
                     tests::Compared(Cmp::COMPARE_LESSTHAN, hi)),
         at_least});
      forms.push_back(
        {"from the upper bound",
         tests::Both(tests::Compared(Cmp::COMPARE_LESSTHAN, hi),
                     tests::Compared(Cmp::COMPARE_GREATERTHANOREQUALTO, lo)),
         at_least});
      forms.push_back(
        {"disjoint ranges",
         tests::Both(tests::Compared(Cmp::COMPARE_LESSTHAN, lo),
                     tests::Compared(Cmp::COMPARE_GREATERTHAN, hi)),
         [](const Value&) { return false; }});
      forms.push_back(
        {"either side",
         tests::Either(tests::Compared(Cmp::COMPARE_LESSTHAN, lo),
                       tests::Compared(Cmp::COMPARE_GREATERTHAN, hi)),
         [&](const Value& v) {
           return Holds(Cmp::COMPARE_LESSTHAN, v, lo) ||
                  Holds(Cmp::COMPARE_GREATERTHAN, v, hi);
         }});
      for (const auto& form : forms) {
        SCOPED_TRACE(form.name);
        ASSERT_NO_FATAL_FAILURE(CheckFilter(column, form));
      }
    });
  };
  check({"a dictionary of tenants", LogicalType::VARCHAR, Periodic,
         [&](uint64_t g) { return Value{tenant(Mix(g) % 3000)}; }, 30000, 8192},
        Value{tenant(1000)}, Value{tenant(2000)});
  check({"tenants in order", LogicalType::VARCHAR, Periodic,
         [&](uint64_t g) { return Value{tenant(g)}; }, 30000, 8192},
        Value{tenant(9000)}, Value{tenant(20000)});
  check({"numbers", LogicalType::BIGINT, Periodic,
         [](uint64_t g) {
           return Value::BIGINT(static_cast<int64_t>(Mix(g) % 100000));
         },
         30000, 8192},
        Value::BIGINT(1000), Value::BIGINT(20000));
}

TEST_F(ColumnFiltersTest, BytesThatAreNoTextsCompareAsBytes) {
  const auto bytes = [](uint64_t k) {
    std::string v(13 + k % 4, '\0');
    for (size_t i = 0; i != v.size(); ++i) {
      v[i] = static_cast<char>((k * 37 + i * 101) % 256);
    }
    return v;
  };
  auto bumped = bytes(1);
  bumped.back() = static_cast<char>(bumped.back() + 1);
  const Case c{
    "bytes of every value", LogicalType::BLOB, Periodic,
    [&](uint64_t g) { return Value::BLOB_RAW(bytes((g * 7919) % 300)); }};
  InEveryConfig(c, [&](const ColumnUnderTest& column) {
    for (const auto& key :
         {bytes(1), bumped, std::string(1, '\x80'), std::string{}}) {
      for (const auto cmp :
           {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
            Cmp::COMPARE_GREATERTHANOREQUALTO}) {
        SCOPED_TRACE(
          absl::StrCat(magic_enum::enum_name(cmp), " ", key.size(), " bytes"));
        const auto constant = Value::BLOB_RAW(key);
        ASSERT_NO_FATAL_FAILURE(CheckFilter(
          column, {"", tests::Compared(cmp, constant),
                   [&](const Value& v) { return Holds(cmp, v, constant); }}));
      }
    }
  });
}

TEST_F(ColumnFiltersTest, KeysNoRowHoldsFindTheirNeighbours) {
  const auto check = [&](const Case& c, const std::vector<Value>& keys) {
    InEveryConfig(c, [&](const ColumnUnderTest& column) {
      for (const auto& key : keys) {
        for (const auto cmp :
             {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
              Cmp::COMPARE_LESSTHANOREQUALTO, Cmp::COMPARE_GREATERTHAN,
              Cmp::COMPARE_GREATERTHANOREQUALTO}) {
          SCOPED_TRACE(
            absl::StrCat(magic_enum::enum_name(cmp), " ", key.ToString()));
          ASSERT_NO_FATAL_FAILURE(CheckFilter(
            column, {"", tests::Compared(cmp, key),
                     [&](const Value& v) { return Holds(cmp, v, key); }}));
        }
      }
    });
  };
  const auto item = [](uint64_t k) {
    return absl::StrCat("item-", absl::Dec(3 * k, absl::kZeroPad7), "/x");
  };
  check(
    {"texts of a dictionary", LogicalType::VARCHAR, Periodic,
     [&](uint64_t g) { return Value{item(Mix(g) % 1000)}; }},
    {Value{item(127) + "~"}, Value{item(128)}, Value{item(0)}, Value{item(999)},
     Value{"a"}, Value{"z"}, Value{""}, Value{item(500).substr(0, 9)}});
  const auto blob = [](std::string_view text) {
    return Value::BLOB_RAW(std::string{text});
  };
  const std::string letters(40, 'a');
  const auto some = std::string_view{letters};
  const std::string zeros(3, '\0');
  check({"texts that repeat a beginning", LogicalType::BLOB, Periodic,
         [&](uint64_t g) {
           const auto k = g * 7919 % 600;
           auto text = absl::StrCat(some.substr(0, k % 40),
                                    std::string_view{zeros}.substr(0, k % 3));
           if (k % 5 == 0) {
             absl::StrAppend(&text, "tail-", k % 7);
           }
           return blob(text);
         }},
        {blob(""), blob("a"), blob(some.substr(0, 8)), blob(some.substr(0, 9)),
         blob(some.substr(0, 13)), blob(some),
         blob(absl::StrCat(some.substr(0, 16), zeros.substr(0, 1))),
         blob(absl::StrCat(some.substr(0, 8), zeros.substr(0, 2))), blob(zeros),
         blob("aaaaaaaatail-3"), blob("aaaaaaaatail-9"), blob("b")});
  check({"numbers with gaps", LogicalType::INTEGER, Periodic,
         [](uint64_t g) {
           return Value::INTEGER(static_cast<int32_t>(Mix(g) % 500 * 100));
         }},
        {Value::INTEGER(-1), Value::INTEGER(0), Value::INTEGER(1),
         Value::INTEGER(24999), Value::INTEGER(25000), Value::INTEGER(49900),
         Value::INTEGER(49901), Value::INTEGER(2147483647)});
  check({"counters", LogicalType::BIGINT, Periodic,
         [](uint64_t g) {
           return Value::BIGINT(static_cast<int64_t>(1000000 + 7 * g));
         }},
        {Value::BIGINT(0), Value::BIGINT(1000000), Value::BIGINT(1000003),
         Value::BIGINT(1040000), Value::BIGINT(9000000000)});
}

TEST_F(ColumnFiltersTest, ListsOfKeysOfEverySizeMatchTheValues) {
  const auto check = [&](const Case& c,
                         const std::function<Value(uint64_t)>& absent) {
    InEveryConfig(c, [&](const ColumnUnderTest& column) {
      for (const size_t size : {1, 2, 3, 8, 9, 40, 300}) {
        SCOPED_TRACE(absl::StrCat(size, " keys"));
        std::vector<Value> keys;
        absl::flat_hash_set<std::string> wanted;
        for (uint64_t i = 0; i != size; ++i) {
          const auto& key = keys.emplace_back(
            i % 2 == 0 ? column.rows[Mix(i + size) % column.Rows()]
                       : absent(i));
          if (!key.IsNull()) {
            wanted.insert(key.ToString());
          }
        }
        ASSERT_NO_FATAL_FAILURE(CheckFilter(
          column, {"", tests::AnyOf(c.type, keys), [&](const Value& v) {
                     return !v.IsNull() && wanted.contains(v.ToString());
                   }}));
      }
    });
  };
  const auto number = [](uint64_t v) {
    return Value::BIGINT(static_cast<int64_t>(v));
  };
  check({"texts of a dictionary", LogicalType::VARCHAR, Periodic,
         [](uint64_t g) {
           return Value{absl::StrCat("tenant-", Mix(g) % 3000, "/item")};
         }},
        [](uint64_t i) { return Value{absl::StrCat("tenant-", i, "/none")}; });
  check({"texts that differ", LogicalType::VARCHAR, Periodic,
         [](uint64_t g) { return Value{absl::StrCat("row ", g, " of all")}; }},
        [](uint64_t i) { return Value{absl::StrCat("row ", i)}; });
  check({"a few numbers", LogicalType::BIGINT, Periodic,
         [&](uint64_t g) { return number(Mix(g) % 500 * 100); }},
        [&](uint64_t i) { return number(i * 100 + 1); });
  check({"numbers of every bit", LogicalType::BIGINT, All,
         [&](uint64_t g) { return number(Mix(g)); }},
        number);
  check(
    {"runs", LogicalType::SMALLINT, Periodic,
     [](uint64_t g) {
       return Value::SMALLINT(static_cast<int16_t>(g / 50 % 40));
     }},
    [](uint64_t i) { return Value::SMALLINT(static_cast<int16_t>(1000 + i)); });
  check(
    {"prices", LogicalType::DOUBLE, Periodic,
     [](uint64_t g) {
       return Value::DOUBLE(static_cast<double>(1 + Mix(g) % 99999) / 100);
     }},
    [](uint64_t i) { return Value::DOUBLE(static_cast<double>(i) + 0.001); });
  for (const auto& type : std::vector<LogicalType>{
         LogicalType::UUID, LogicalType::DATE, LogicalType::BOOLEAN,
         LogicalType::HUGEINT, LogicalType::DECIMAL(38, 2)}) {
    check({type.ToString(), type, Periodic,
           [&](uint64_t g) { return SomeValue(type, Mix(g) % 90); }},
          [&](uint64_t i) { return SomeValue(type, 90 + i % 10); });
  }
}

TEST_F(ColumnFiltersTest, FiltersOverRowsKeepTheSurvivorsInOrder) {
  constexpr duckdb::idx_t kCount = STANDARD_VECTOR_SIZE;
  duckdb::Vector values{LogicalType::BIGINT, kCount};
  auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(values);
  auto& validity = duckdb::FlatVector::ValidityMutable(values);
  for (duckdb::idx_t i = 0; i != kCount; ++i) {
    data[i] = static_cast<int64_t>(i % 10);
    if (i % 37 == 0) {
      validity.SetInvalid(i);
    }
  }
  duckdb::FlatVector::SetSize(values, kCount);
  const auto compare = [](Cmp cmp, int64_t key) {
    return tests::Compared(cmp, Value::BIGINT(key));
  };
  const auto check = [&](std::string_view name,
                         const tests::ColumnFilter& filter, const auto& holds) {
    const auto state = filter.State();
    for (const duckdb::idx_t count : {kCount, duckdb::idx_t{1000}}) {
      for (const duckdb::idx_t every : {duckdb::idx_t{1}, duckdb::idx_t{3}}) {
        SCOPED_TRACE(absl::StrCat(name, ", ", count, " rows, every ", every));
        duckdb::SelectionVector sel{kCount};
        duckdb::idx_t offered = 0;
        for (duckdb::idx_t row = 0; row < count; row += every) {
          sel.set_index(offered++, row);
        }
        duckdb::idx_t kept = offered;
        ASSERT_EQ(irs::codecs::FilterRows(sel, values, *state, count, kept),
                  kept);
        duckdb::idx_t next = 0;
        for (duckdb::idx_t row = 0; row < count; ++row) {
          if (row % every == 0 && validity.RowIsValid(row) &&
              holds(data[row])) {
            ASSERT_LT(next, kept);
            ASSERT_EQ(sel.get_index(next++), row);
          }
        }
        ASSERT_EQ(next, kept);
      }
    }
  };
  check("= 3", compare(Cmp::COMPARE_EQUAL, 3),
        [](int64_t v) { return v == 3; });
  check(">= 0", compare(Cmp::COMPARE_GREATERTHANOREQUALTO, 0),
        [](int64_t v) { return v >= 0; });
  check("= 99", compare(Cmp::COMPARE_EQUAL, 99),
        [](int64_t v) { return v == 99; });
  check("<> 3", compare(Cmp::COMPARE_NOTEQUAL, 3),
        [](int64_t v) { return v != 3; });
  check(">= 2 and <= 5",
        tests::Both(compare(Cmp::COMPARE_GREATERTHANOREQUALTO, 2),
                    compare(Cmp::COMPARE_LESSTHANOREQUALTO, 5)),
        [](int64_t v) { return v >= 2 && v <= 5; });
  check("= 1 or = 7",
        tests::Either(compare(Cmp::COMPARE_EQUAL, 1),
                      compare(Cmp::COMPARE_EQUAL, 7)),
        [](int64_t v) { return v == 1 || v == 7; });
  check("is not null", tests::NullChecked(false), [](int64_t) { return true; });
}

}  // namespace
