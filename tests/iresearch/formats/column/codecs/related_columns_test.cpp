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

#include <algorithm>
#include <bit>
#include <cstdint>
#include <functional>
#include <iterator>
#include <magic_enum/magic_enum.hpp>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/patch.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment/patches.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/codecs/column_checks.hpp"
#include "tests/iresearch/formats/column/codecs/column_tables.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;
using irs::Compression;
using irs::codecs::Kind;

constexpr uint32_t kGroup = 10240;
constexpr uint64_t kAllRows = 2 * kGroup + 3000;

Value Number(uint64_t value) {
  return Value::BIGINT(static_cast<int64_t>(value));
}

size_t Dependent(const irs::ColumnReader& column) {
  size_t dependent = static_cast<size_t>(
    absl::c_count_if(column.DataBlocks(),
                     [](const auto& block) { return block.source_size != 0; }));
  column.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    dependent += Dependent(sub.column);
  });
  return dependent;
}

size_t DependentOf(const irs::SegmentReader& reader, const Table& table) {
  size_t dependent = 0;
  for (size_t i = 0; i != table.size(); ++i) {
    if (const auto* const column = reader.Column(IdOf(i))) {
      dependent += Dependent(*column);
    }
  }
  return dependent;
}

struct Source {
  std::string name;
  LogicalType type;
  std::function<uint64_t(uint64_t)> key;
  std::function<Value(uint64_t)> value;
};

std::vector<Source> Sources() {
  const auto user = [](uint64_t row) { return Mix(row) % 700; };
  return {
    {"scattered numbers", LogicalType::BIGINT, user,
     [](uint64_t key) { return Number(Mix(key) >> 1); }},
    {"texts", LogicalType::VARCHAR, user,
     [](uint64_t key) {
       return Value{absl::StrCat("customer number ", Mix(key) % 1000000)};
     }},
    {"doubles", LogicalType::DOUBLE, user,
     [](uint64_t key) {
       return Value::DOUBLE(static_cast<double>(Mix(key) % 100000) / 100);
     }},
    {"dense numbers", LogicalType::INTEGER,
     [](uint64_t row) { return Mix(row) % 3000; },
     [](uint64_t key) {
       return Value::INTEGER(static_cast<int32_t>(key) - 700);
     }},
    {"long runs", LogicalType::BIGINT, [](uint64_t row) { return row / 37; },
     [](uint64_t key) { return Number(Mix(key) >> 1); }},
    {"runs of few values", LogicalType::UBIGINT,
     [](uint64_t row) { return Mix(row / 9) % 300; },
     [](uint64_t key) { return Value::UBIGINT(Mix(key)); }},
  };
}

Table FollowersOf(const Source& source, uint64_t rows, bool source_has_nulls) {
  const auto key = [&](uint64_t row) { return source.key(row); };
  Table table;
  table.push_back({source.name, source.type, RowsOf(rows, [&](uint64_t row) {
                     return source_has_nulls && Mix(row + 9) % 10 == 0
                              ? Value{source.type}
                              : source.value(key(row));
                   })});
  table.push_back(
    {"a number", LogicalType::BIGINT, RowsOf(rows, [&](uint64_t row) {
       return Number(Mix(key(row) + 1) >> 1);
     })});
  table.push_back(
    {"a number with exceptions", LogicalType::INTEGER,
     RowsOf(rows, [&](uint64_t row) {
       return Value::INTEGER(static_cast<int32_t>(
         row % 1000 == 7 ? Mix(row) % 100000 : Mix(key(row) + 2) % 90000));
     })});
  table.push_back(
    {"a text", LogicalType::VARCHAR, RowsOf(rows, [&](uint64_t row) {
       return Value{absl::StrCat("city ", Mix(key(row) + 3) % 5000)};
     })});
  table.push_back(
    {"a text with nulls", LogicalType::VARCHAR, RowsOf(rows, [&](uint64_t row) {
       return key(row) % 11 == 0 || row % 97 == 0
                ? Value{LogicalType::VARCHAR}
                : Value{absl::StrCat("street ", Mix(key(row) + 4) % 9000)};
     })});
  table.push_back(
    {"a double", LogicalType::DOUBLE, RowsOf(rows, [&](uint64_t row) {
       return Value::DOUBLE(static_cast<double>(Mix(key(row) + 5) % 1000000) /
                            100);
     })});
  table.push_back({"a number with nulls", LogicalType::SMALLINT,
                   RowsOf(rows, [&](uint64_t row) {
                     return Mix(row + 6) % 13 == 0
                              ? Value{LogicalType::SMALLINT}
                              : Value::SMALLINT(static_cast<int16_t>(
                                  Mix(key(row) + 7) % 30000));
                   })});
  return table;
}

void Compress(Table& table, Compression compression) {
  for (auto& column : table) {
    column.compression = compression;
  }
}

Value DecodedAs(const LogicalType& type, const Value& value) {
  return value.IsNull() ? Value{type} : value.DefaultCastAs(type);
}

class RelatedColumnsTest : public TestBase {};

TEST_F(RelatedColumnsTest, ColumnsThatFollowFromAnotherReadBack) {
  for (const auto& source : Sources()) {
    for (const bool source_has_nulls : {false, true}) {
      auto table = FollowersOf(source, kAllRows, source_has_nulls);
      for (const auto compression : kCompressions) {
        SCOPED_TRACE(absl::StrCat(source.name,
                                  source_has_nulls ? " with nulls, " : ", ",
                                  magic_enum::enum_name(compression.kind)));
        Compress(table, compression);
        tests::IndexDir dir{TestEnv::MemoryRoot()};
        WriteTable(dir, kSeg, table);
        irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
        if (compression == Compression::Compact && source.name != "long runs") {
          EXPECT_NE(0, DependentOf(reader, table));
        }
        ASSERT_NO_FATAL_FAILURE(
          CheckTable(reader, table,
                     compression == Compression::Compact && !source_has_nulls));
      }
    }
  }
}

struct Shape {
  std::string name;
  LogicalType type;
  std::function<Value(uint64_t)> value;
};

void CheckEqualColumns(const std::vector<Shape>& shapes) {
  for (const auto& shape : shapes) {
    for (const bool nulls : {false, true}) {
      const auto rows = RowsOf(kAllRows, [&](uint64_t row) {
        return nulls && Mix(row + 3) % 7 == 0 ? Value{shape.type}
                                              : shape.value(row);
      });
      for (const auto compression : kCompressions) {
        SCOPED_TRACE(absl::StrCat(shape.name, nulls ? " with nulls, " : ", ",
                                  magic_enum::enum_name(compression.kind)));
        const Table table{
          {"first", shape.type, rows, compression},
          {"second", shape.type, rows, compression},
          {"third", shape.type, rows, compression},
        };
        tests::IndexDir dir{TestEnv::MemoryRoot()};
        WriteTable(dir, kSeg, table);
        irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
        ASSERT_NO_FATAL_FAILURE(
          CheckTable(reader, table, compression == Compression::Default));
      }
    }
  }
}

TEST_F(RelatedColumnsTest, EqualColumnsThatDoNotCompressReadBack) {
  CheckEqualColumns({
    {"numbers of every bit", LogicalType::BIGINT,
     [](uint64_t row) { return Number(Mix(row)); }},
    {"doubles of every bit", LogicalType::DOUBLE,
     [](uint64_t row) {
       return Value::DOUBLE(
         std::bit_cast<double>(Mix(row) >> 12 | 0x3FF0000000000000));
     }},
    {"bytes of every bit", LogicalType::UTINYINT,
     [](uint64_t row) {
       return Value::UTINYINT(static_cast<uint8_t>(Mix(row)));
     }},
  });
}

TEST_F(RelatedColumnsTest, EqualWideColumnsReadBack) {
  CheckEqualColumns({
    {"wide numbers", LogicalType::HUGEINT,
     [](uint64_t row) {
       return Value::HUGEINT(
         duckdb::hugeint_t{static_cast<int64_t>(Mix(row) % 50), Mix(row + 1)});
     }},
    {"unsigned wide numbers", LogicalType::UHUGEINT,
     [](uint64_t row) {
       return Value::UHUGEINT(duckdb::uhugeint_t{Mix(row) % 50, Mix(row + 1)});
     }},
    {"wide decimals", LogicalType::DECIMAL(38, 2),
     [](uint64_t row) {
       return Value::DECIMAL(
         duckdb::hugeint_t{static_cast<int64_t>(Mix(row) >> 9)}, 38, 2);
     }},
    {"intervals", LogicalType::INTERVAL,
     [](uint64_t row) {
       return Value::INTERVAL(static_cast<int32_t>(Mix(row) % 12),
                              static_cast<int32_t>(Mix(row + 1) % 28),
                              static_cast<int64_t>(Mix(row + 2) % 1000000));
     }},
  });
}

TEST_F(RelatedColumnsTest, EqualColumnsOfNumbersAndTextsReadBack) {
  CheckEqualColumns({
    {"small numbers", LogicalType::INTEGER,
     [](uint64_t row) {
       return Value::INTEGER(static_cast<int32_t>(Mix(row) % 5000));
     }},
    {"booleans", LogicalType::BOOLEAN,
     [](uint64_t row) { return Value::BOOLEAN(Mix(row) % 2 == 0); }},
    {"repeated texts", LogicalType::VARCHAR,
     [](uint64_t row) {
       return Value{absl::StrCat("category ", Mix(Mix(row) % 900))};
     }},
    {"texts without repeats", LogicalType::VARCHAR,
     [](uint64_t row) {
       return Value{absl::StrCat(Mix(row), " never twice ", Mix(row + 1))};
     }},
    {"random bytes", LogicalType::BLOB,
     [](uint64_t row) {
       std::string bytes(16, 0);
       for (size_t i = 0; i != bytes.size(); ++i) {
         bytes[i] = static_cast<char>(Mix(row * 16 + i));
       }
       return Value::BLOB_RAW(bytes);
     }},
  });
}

TEST_F(RelatedColumnsTest, SourcesAndFollowersReadTheSameBytesInAnyOrder) {
  constexpr uint64_t kGroups = 40;
  const auto user = [](uint64_t row) { return Mix(row) % 700; };
  Table table{
    {"user", LogicalType::BIGINT,
     RowsOf(kGroups * kGroup,
            [&](uint64_t row) { return Number(Mix(user(row)) >> 1); })},
    {"follows", LogicalType::BIGINT,
     RowsOf(kGroups * kGroup,
            [&](uint64_t row) { return Number(Mix(user(row) + 1) >> 1); })},
  };
  Compress(table, Compression::Compact);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteTable(dir, kSeg, table);
  for (const std::vector<size_t>& order :
       {std::vector<size_t>{0, 1}, std::vector<size_t>{1, 0}}) {
    SCOPED_TRACE(absl::StrCat(table[order.front()].name, " first"));
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    ASSERT_FALSE(reader.File()->IsMapped());
    const auto cached = reader.File()->BlockSize();
    ASSERT_TRUE(absl::c_any_of(
      reader.Column(IdOf(1))->DataBlocks(), [&](const auto& block) {
        return block.source_size != 0 &&
               block.source_offset % cached + block.source_size > cached;
      }));
    irs::ReadContext context{reader};
    for (const size_t i : order) {
      SCOPED_TRACE(table[i].name);
      ASSERT_NO_FATAL_FAILURE(CheckReads(
        {reader, context, *reader.Column(IdOf(i)), table[i].rows, kGroup}));
    }
  }
}

TEST_F(RelatedColumnsTest, ColumnsOfDifferentTypesWithTheSameBytesReadBack) {
  const auto wide =
    RowsOf(kAllRows, [](uint64_t row) { return Number(Mix(row) % 3000); });
  const auto random =
    RowsOf(kAllRows, [](uint64_t row) { return Number(Mix(row) >> 2); });
  for (const auto compression : kCompressions) {
    SCOPED_TRACE(magic_enum::enum_name(compression.kind));
    Table table;
    for (const auto& values : {wide, random}) {
      for (const auto& type : std::vector<LogicalType>{
             LogicalType::BIGINT, LogicalType::UBIGINT, LogicalType::TIMESTAMP,
             LogicalType::DECIMAL(18, 0), LogicalType::DOUBLE}) {
        Column column{type.ToString(), type, {}, compression};
        for (const auto& value : values) {
          const auto number = value.GetValue<int64_t>();
          switch (type.id()) {
            case duckdb::LogicalTypeId::DOUBLE:
              column.rows.push_back(
                Value::DOUBLE(std::bit_cast<double>(number)));
              break;
            case duckdb::LogicalTypeId::TIMESTAMP:
              column.rows.push_back(
                Value::TIMESTAMP(duckdb::timestamp_t{number % 1000000000000}));
              break;
            case duckdb::LogicalTypeId::DECIMAL:
              column.rows.push_back(Value::DECIMAL(number % 1000000000, 18, 0));
              break;
            default:
              column.rows.push_back(DecodedAs(type, value));
              break;
          }
        }
        table.push_back(std::move(column));
      }
    }
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteTable(dir, kSeg, table);
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
  }
}

Value NumberOf(const LogicalType& type, int64_t value) {
  return type.id() == duckdb::LogicalTypeId::DECIMAL
           ? Value::DECIMAL(value, 18, 2)
           : Value::BIGINT(value).DefaultCastAs(type);
}

TEST_F(RelatedColumnsTest, NumbersNearAnotherColumnReadBack) {
  struct Kind {
    LogicalType type;
    int64_t least;
    int64_t most;
  };
  const std::vector<Kind> kinds{
    {LogicalType::SMALLINT, -15000, 15000},
    {LogicalType::USMALLINT, 0, 30000},
    {LogicalType::INTEGER, -900000000, 900000000},
    {LogicalType::UINTEGER, 0, 3000000000},
    {LogicalType::BIGINT, -4000000000000000000, 4000000000000000000},
    {LogicalType::UBIGINT, 0, 8000000000000000000},
    {LogicalType::DECIMAL(18, 2), -99999999999999999, 99999999999999999},
  };
  for (const auto& source : kinds) {
    for (const auto& near : kinds) {
      const int64_t least = std::max(source.least, near.least);
      const auto most =
        static_cast<uint64_t>(std::min(source.most, near.most) - least);
      const auto at = [&](uint64_t row) {
        return least + 1000 + static_cast<int64_t>(Mix(row) % (most - 2000));
      };
      const auto apart = [](uint64_t row) {
        return static_cast<int64_t>(Mix(row + 1) % 50);
      };
      Table table{
        {"source", source.type,
         RowsOf(kAllRows,
                [&](uint64_t row) { return NumberOf(source.type, at(row)); })},
        {"above it", near.type,
         RowsOf(kAllRows,
                [&](uint64_t row) {
                  return NumberOf(near.type, at(row) + apart(row));
                })},
        {"around it, with nulls", near.type,
         RowsOf(kAllRows,
                [&](uint64_t row) {
                  return Mix(row + 2) % 9 == 0
                           ? Value{near.type}
                           : NumberOf(near.type, at(row) + apart(row) - 25);
                })},
        {"now and then far from it", near.type,
         RowsOf(kAllRows,
                [&](uint64_t row) {
                  return NumberOf(near.type, Mix(row + 3) % 50 == 0
                                               ? at(row + 7)
                                               : at(row) - apart(row));
                })},
      };
      for (const auto compression : kCompressions) {
        for (const bool source_has_nulls : {false, true}) {
          SCOPED_TRACE(absl::StrCat(near.type.ToString(), " near ",
                                    source.type.ToString(),
                                    source_has_nulls ? " with nulls, " : ", ",
                                    magic_enum::enum_name(compression.kind)));
          auto written = table;
          if (source_has_nulls) {
            for (uint64_t row = 0; row != kAllRows; ++row) {
              if (Mix(row + 4) % 10 == 0) {
                written.front().rows[row] = Value{source.type};
              }
            }
          }
          Compress(written, compression);
          tests::IndexDir dir{TestEnv::MemoryRoot()};
          WriteTable(dir, kSeg, written);
          irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
          if (compression == Compression::Compact && !source_has_nulls) {
            EXPECT_LT(2, DependentOf(reader, written));
          }
          ASSERT_NO_FATAL_FAILURE(CheckTable(
            reader, written,
            compression == Compression::Compact && source.type == near.type));
        }
      }
    }
  }
}

TEST_F(RelatedColumnsTest, NumbersNearThePlacesOfRepeatedListsReadBack) {
  constexpr uint64_t kLists = 900;
  const auto place = [](uint64_t row) {
    const uint64_t in_group = row % kGroup;
    return in_group < kLists ? in_group : Mix(row) % kLists;
  };
  const auto type = LogicalType::LIST(LogicalType::BIGINT);
  Table table{
    {"lists", type,
     RowsOf(kAllRows,
            [&](uint64_t row) {
              return Value::LIST(
                LogicalType::BIGINT,
                {Number(Mix(place(row)) % 1000), Number(place(row))});
            })},
    {"a number near their places", LogicalType::INTEGER,
     RowsOf(kAllRows,
            [&](uint64_t row) {
              return Value::INTEGER(
                static_cast<int32_t>(40000 + place(row) + Mix(row + 1) % 3));
            })},
    {"with nulls", LogicalType::BIGINT,
     RowsOf(kAllRows,
            [&](uint64_t row) {
              return row % 7 == 0
                       ? Value{LogicalType::BIGINT}
                       : Number(90000 + place(row) + Mix(row + 2) % 3);
            })},
  };
  for (const auto compression : kCompressions) {
    SCOPED_TRACE(magic_enum::enum_name(compression.kind));
    Compress(table, compression);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteTable(dir, kSeg, table);
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    if (compression == Compression::Compact) {
      EXPECT_NE(0, DependentOf(reader, table));
    }
    ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
  }
}

TEST_F(RelatedColumnsTest, ColumnsThatChangeTogetherShareOneSource) {
  constexpr uint32_t kRows = 122880;
  std::vector<uint64_t> tickets;
  for (uint64_t ticket = 0; tickets.size() < kRows;) {
    ticket += 1 + Mix(ticket) % 3;
    tickets.insert(tickets.end(), 8 + Mix(ticket + 1) % 9, ticket);
  }
  Table table{{"ticket", LogicalType::BIGINT, RowsOf(kRows, [&](uint64_t row) {
                 return Number(tickets[row]);
               })}};
  const auto add = [&](std::string name, uint64_t values) {
    const uint64_t salt = table.size();
    table.push_back(
      {std::move(name), LogicalType::BIGINT, RowsOf(kRows, [&](uint64_t row) {
         return Mix(row * 31 + salt) % 50 == 0
                  ? Value{LogicalType::BIGINT}
                  : Number(Mix(tickets[row] * 101 + salt) % values);
       })});
  };
  add("day", 120);
  add("household", 72);
  add("hour", 24);
  add("customer", 200);
  add("address", 150);
  add("store", 50);
  Compress(table, Compression::Compact);
  for (auto& column : table) {
    column.group = kRows;
  }
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteTable(dir, kSeg, table);
  irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
  EXPECT_EQ(table.size() - 1, DependentOf(reader, table));
  ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
}

TEST_F(RelatedColumnsTest, ADependencyThatEndsInsideARowGroupLosesNothing) {
  for (const auto& source : Sources()) {
    for (const uint64_t percent : {99, 94, 88, 85, 80, 50, 10}) {
      SCOPED_TRACE(absl::StrCat(source.name, " followed by ", percent, "%"));
      const auto follows = [&](uint64_t row) {
        return row % kGroup * 100 < percent * kGroup;
      };
      const auto key = [&](uint64_t row) {
        return follows(row) ? source.key(row) : row + 1000000;
      };
      const Table table{
        {source.name, source.type,
         RowsOf(kAllRows,
                [&](uint64_t row) { return source.value(source.key(row)); })},
        {"a number", LogicalType::BIGINT,
         RowsOf(kAllRows,
                [&](uint64_t row) { return Number(Mix(key(row) + 1) >> 1); })},
        {"a small number", LogicalType::INTEGER,
         RowsOf(kAllRows,
                [&](uint64_t row) {
                  return Value::INTEGER(
                    static_cast<int32_t>(Mix(key(row) + 2) % 90000));
                })},
        {"a text", LogicalType::VARCHAR,
         RowsOf(kAllRows,
                [&](uint64_t row) {
                  return Value{absl::StrCat("city ", Mix(key(row) + 3) % 5000)};
                })},
      };
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      WriteTable(dir, kSeg, table);
      irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
      ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
    }
  }
}

TEST_F(RelatedColumnsTest, RowsMissingInASkewedSourceKeepTheirValueElsewhere) {
  constexpr uint32_t kRowCount = 20480;
  struct Amounts {
    uint64_t most;
    uint64_t unit;
    uint64_t a_null_of;
  };
  for (const auto& [most, unit, a_null_of] :
       {Amounts{600, 16, 8}, Amounts{600, 16, 16}, Amounts{300, 32, 8},
        Amounts{300, 32, 16}}) {
    const auto missing = [&](uint64_t row) {
      return Mix(row + 9) % a_null_of == 0;
    };
    const auto amount = [&](uint64_t row) {
      const auto m = Mix(row);
      const auto whole =
        m % most * (m >> 20 & 255) / 256 * (m >> 28 & 255) / 256;
      return whole * unit + unit - (whole == 0 || (m >> 40) % 10 >= 3 ? 1 : 5);
    };
    for (const auto compression :
         {Compression::Default, Compression::Compact}) {
      SCOPED_TRACE(absl::StrCat(most, " times ", unit, ", a null of ",
                                a_null_of, ", ",
                                magic_enum::enum_name(compression.kind)));
      const Table table{
        {"an amount", LogicalType::INTEGER,
         RowsOf(kRowCount,
                [&](uint64_t row) {
                  return missing(row)
                           ? Value{LogicalType::INTEGER}
                           : Value::INTEGER(static_cast<int32_t>(amount(row)));
                }),
         compression, kRowCount},
        {"follows", LogicalType::BIGINT,
         RowsOf(kRowCount,
                [&](uint64_t row) {
                  return Number(missing(row) ? 77 : Mix(amount(row)) >> 1);
                }),
         compression, kRowCount},
      };
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      WriteTable(dir, kSeg, table);
      irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
      ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
    }
  }
}

TEST_F(RelatedColumnsTest, ExceptionsInBlocksNoEstimateSawLoseNothing) {
  constexpr uint32_t kBlocks = 40;
  constexpr uint32_t kLarge = kBlocks * 1024;
  const auto user = [](uint64_t row) { return Mix(row) % 700; };
  for (const uint64_t blocks : {1, 3, 6, 20}) {
    SCOPED_TRACE(absl::StrCat(blocks, " of ", kBlocks, " blocks are others"));
    const auto key = [&](uint64_t row) {
      const auto block = row / 1024 % kBlocks;
      return block % 5 != 0 && block % 5 != 4 &&
                 block / 5 * 3 + block % 5 <= blocks
               ? row + 1000000
               : user(row);
    };
    Table table{
      {"user", LogicalType::BIGINT,
       RowsOf(kLarge,
              [&](uint64_t row) { return Number(Mix(user(row)) >> 1); })},
      {"a number", LogicalType::BIGINT,
       RowsOf(kLarge,
              [&](uint64_t row) { return Number(Mix(key(row) + 1) >> 1); })},
      {"a text", LogicalType::VARCHAR,
       RowsOf(kLarge,
              [&](uint64_t row) {
                return Value{absl::StrCat("city ", Mix(key(row) + 3) % 50000)};
              })},
    };
    for (auto& column : table) {
      column.group = kLarge;
    }
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteTable(dir, kSeg, table);
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
  }
}

void CheckStaysPlain(const Table& table) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteTable(dir, kSeg, table);
  irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
  for (size_t i = 0; i != table.size(); ++i) {
    if (table[i].compression != Compression::None) {
      continue;
    }
    SCOPED_TRACE(table[i].name);
    for (const auto& block : reader.Column(IdOf(i))->DataBlocks()) {
      EXPECT_EQ(Kind::Plain, block.codec->kind);
      EXPECT_EQ(block.tuple_count * sizeof(float), block.byte_size);
      EXPECT_EQ(0, block.source_size);
    }
  }
  ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
}

TEST_F(RelatedColumnsTest, AColumnWithoutCompressionFollowsNoOther) {
  const auto user = [](uint64_t row) { return Mix(row) % 700; };
  const Column follower{
    "follows", LogicalType::FLOAT,
    RowsOf(kAllRows,
           [&](uint64_t row) {
             return Value::FLOAT(
               static_cast<float>(Mix(user(row) + 1) % 1000000) / 7);
           }),
    Compression::None};
  CheckStaysPlain({
    {"user", LogicalType::BIGINT,
     RowsOf(kAllRows,
            [&](uint64_t row) { return Number(Mix(user(row)) >> 1); })},
    follower,
  });
}

TEST_F(RelatedColumnsTest, EqualColumnsWithoutCompressionStayPlain) {
  const Column one{"one", LogicalType::FLOAT,
                   RowsOf(kAllRows,
                          [&](uint64_t row) {
                            return Value::FLOAT(static_cast<float>(Mix(row)));
                          }),
                   Compression::None};
  auto other = one;
  other.name = "equal to it";
  CheckStaysPlain({one, other});
}

TEST_F(RelatedColumnsTest, UpdatedRowsLeaveTheOthersReadable) {
  const auto table = FollowersOf(Sources().front(), kAllRows, false);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteTable(dir, kSeg, table);
  irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
  for (size_t i = 0; i != table.size(); ++i) {
    SCOPED_TRACE(table[i].name);
    const auto& type = table[i].type;
    const auto& column = *reader.Column(IdOf(i));
    auto rows = table[i].rows;
    std::vector<uint64_t> updated;
    for (uint64_t row = 5; row < kAllRows; row += 1234) {
      updated.push_back(row);
      rows[row] = table[i].rows[row + 1];
    }
    duckdb::Vector values{type, updated.size()};
    for (size_t at = 0; at != updated.size(); ++at) {
      values.SetValue(at, rows[updated[at]]);
    }
    duckdb::FlatVector::SetSize(values, updated.size());
    const irs::PatchedColumnReader patched{
      column, irs::ColumnPatch::Merge(nullptr, type, updated, values)};
    ASSERT_EQ(Dependent(column), Dependent(patched));
    ASSERT_NO_FATAL_FAILURE(
      CheckEveryRead({reader, reader.Ctx(), patched, rows, kGroup}));
  }
}

TEST_F(RelatedColumnsTest, CopiedRowGroupsKeepReadingTheirSource) {
  for (const auto& source : Sources()) {
    SCOPED_TRACE(source.name);
    const auto table = FollowersOf(source, kAllRows, false);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteTable(dir, "src", table);
    irs::SegmentReader src = tests::OpenColReader(dir, "src");
    std::vector<std::vector<size_t>> kept{{0, 1, 2, 3, 4, 5, 6}, {1, 3}, {0}};
    for (size_t i = 0; i != table.size(); ++i) {
      kept.push_back({i});
    }
    for (size_t copy = 0; copy != kept.size(); ++copy) {
      const auto name = absl::StrCat("dst", copy);
      SCOPED_TRACE(name);
      Table moved;
      {
        irs::ColWriter w{dir.Tracker(name)};
        irs::ReadContext context{src};
        for (const size_t i : kept[copy]) {
          const auto& column = *src.Column(IdOf(i));
          auto& writer = w.OpenColumn(
            IdOf(moved.size()), table[i].type,
            {.row_group_size = kGroup, .compression = table[i].compression});
          irs::ColumnSource from{column, context, kAllRows};
          ASSERT_TRUE(
            writer.CopyRows(0, from, 0, kAllRows, [] { return true; }));
          irs::ColumnSource again{column, context, kAllRows};
          ASSERT_TRUE(writer.CopyRows(kAllRows, again, 100, kAllRows - 100,
                                      [] { return true; }));
          auto rows = table[i].rows;
          rows.insert(rows.end(), table[i].rows.begin() + 100,
                      table[i].rows.end());
          moved.push_back({table[i].name, table[i].type, std::move(rows)});
        }
        w.Commit(0);
        dir.Seal(name, *w.TakeReader());
      }
      irs::SegmentReader dst = tests::OpenColReader(dir, name);
      ASSERT_NO_FATAL_FAILURE(CheckTable(dst, moved));
    }
  }
}

TEST_F(RelatedColumnsTest, MergesKeepTheLiveRowsOfEveryColumn) {
  struct Deletes {
    std::string name;
    std::function<bool(uint64_t)> deleted;
  };
  const std::vector<Deletes> deletes{
    {"nothing", [](uint64_t) { return false; }},
    {"one row", [](uint64_t row) { return row == 17; }},
    {"rows of the second group",
     [](uint64_t row) { return row / kGroup == 1 && Mix(row) % 3 == 0; }},
    {"the whole first group", [](uint64_t row) { return row < kGroup; }},
    {"every second row", [](uint64_t row) { return row % 2 == 0; }},
    {"all but a few rows", [](uint64_t row) { return row % 1000 != 3; }},
  };
  for (const auto compression : {Compression::Default, Compression::Compact}) {
    auto first = FollowersOf(Sources()[0], kAllRows, false);
    auto second = FollowersOf(Sources()[4], kGroup + 77, true);
    Compress(first, compression);
    Compress(second, compression);
    for (size_t i = 0; i != first.size(); ++i) {
      second[i].type = first[i].type;
      for (auto& value : second[i].rows) {
        value = DecodedAs(first[i].type, value);
      }
    }
    for (const auto& [name, is_deleted] : deletes) {
      SCOPED_TRACE(absl::StrCat(magic_enum::enum_name(compression.kind),
                                ", deleted: ", name));
      ASSERT_NO_FATAL_FAILURE(CheckMergedRows({first, second}, is_deleted));
    }
  }
}

TEST_F(RelatedColumnsTest, MergesOnManyThreadsKeepEveryColumn) {
  std::vector<Table> tables(2);
  for (const size_t source : {0, 1, 4}) {
    for (size_t at = 0; at != tables.size(); ++at) {
      absl::c_move(
        FollowersOf(Sources()[source], kAllRows - at * 9000, at != 0),
        std::back_inserter(tables[at]));
    }
  }
  for (int round = 0; round != 3; ++round) {
    SCOPED_TRACE(round);
    ASSERT_NO_FATAL_FAILURE(CheckMergedRows(
      tables, [&](uint64_t row) { return row % 5000 < 100U * round; },
      /*threads=*/16));
  }
}

TEST_F(RelatedColumnsTest, MergesCarryUpdatesOfSourcesAndFollowers) {
  const auto table = FollowersOf(Sources().front(), kAllRows, false);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteTable(dir, "a", table);
  const auto written = OpenSegment(dir, "a", 1000, kAllRows, {});
  for (const std::vector<size_t>& updated :
       {std::vector<size_t>{0}, std::vector<size_t>{1},
        std::vector<size_t>{0, 3}, std::vector<size_t>{2, 4, 5, 6}}) {
    auto expected = table;
    std::vector<irs::FieldPatch> patches;
    for (const size_t i : updated) {
      const auto& type = table[i].type;
      std::vector<uint64_t> rows;
      for (uint64_t row = i; row < kAllRows; row += 777) {
        rows.push_back(row);
        expected[i].rows[row] = table[i].rows[(row * 7 + 1) % kAllRows];
      }
      duckdb::Vector values{type, rows.size()};
      for (size_t at = 0; at != rows.size(); ++at) {
        values.SetValue(at, expected[i].rows[rows[at]]);
      }
      duckdb::FlatVector::SetSize(values, rows.size());
      patches.push_back(
        {.field = IdOf(i),
         .patch = irs::ColumnPatch::Merge(nullptr, type, rows, values)});
    }
    const irs::SegmentPatches patched{std::move(patches)};
    const irs::SegmentView view{*written.segment, nullptr, &patched, 0};
    const irs::SegmentView* const segments[] = {&view};
    ASSERT_NO_FATAL_FAILURE(CheckMerge(dir, expected, segments));
  }
}

TEST_F(RelatedColumnsTest, FieldsOfStructsAndListsFollowOtherColumns) {
  const auto user = [](uint64_t row) { return Mix(row) % 700; };
  const auto pair = LogicalType::STRUCT(
    {{"age", LogicalType::INTEGER}, {"city", LogicalType::VARCHAR}});
  const auto list = LogicalType::LIST(LogicalType::VARCHAR);
  const Table table{
    {"user", LogicalType::BIGINT,
     RowsOf(kAllRows,
            [&](uint64_t row) { return Number(Mix(user(row)) >> 1); })},
    {"a struct", pair,
     RowsOf(
       kAllRows,
       [&](uint64_t row) {
         if (row % 101 == 0) {
           return Value{pair};
         }
         return Value::STRUCT(
           pair,
           {Value::INTEGER(static_cast<int32_t>(Mix(user(row) + 1) % 90000)),
            row % 13 == 0
              ? Value{LogicalType::VARCHAR}
              : Value{absl::StrCat("city ", Mix(user(row) + 2) % 5000)}});
       })},
    {"a list", list,
     RowsOf(kAllRows,
            [&](uint64_t row) {
              if (row % 103 == 0) {
                return Value{list};
              }
              std::vector<Value> elements;
              for (uint64_t i = 0; i != user(row) % 4; ++i) {
                elements.emplace_back(absl::StrCat("tag ", user(row) + i));
              }
              return Value::LIST(LogicalType::VARCHAR, std::move(elements));
            })},
  };
  const auto check = [](const Table& tables) {
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteTable(dir, kSeg, tables);
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    EXPECT_NE(0, Dependent(*reader.Column(IdOf(1))));
    ASSERT_NO_FATAL_FAILURE(CheckTable(reader, tables));
  };
  ASSERT_NO_FATAL_FAILURE(check(table));
  ASSERT_NO_FATAL_FAILURE(check({table[1], table[1]}));
  ASSERT_NO_FATAL_FAILURE(check({table[2], table[2]}));
}

std::vector<Shape> RandomShapes() {
  return {
    {"any numbers", LogicalType::BIGINT,
     [](uint64_t k) { return Number(Mix(k)); }},
    {"small numbers", LogicalType::INTEGER,
     [](uint64_t k) {
       return Value::INTEGER(static_cast<int32_t>(Mix(k) % 4000) - 500);
     }},
    {"short numbers", LogicalType::USMALLINT,
     [](uint64_t k) {
       return Value::USMALLINT(static_cast<uint16_t>(Mix(k) % 65000));
     }},
    {"tiny numbers", LogicalType::TINYINT,
     [](uint64_t k) {
       return Value::TINYINT(static_cast<int8_t>(Mix(k) % 100));
     }},
    {"prices", LogicalType::DOUBLE,
     [](uint64_t k) {
       return Value::DOUBLE(static_cast<double>(Mix(k) % 1000000) / 100);
     }},
    {"eighths", LogicalType::FLOAT,
     [](uint64_t k) {
       return Value::FLOAT(static_cast<float>(Mix(k) % 100000) / 8);
     }},
    {"addresses", LogicalType::VARCHAR,
     [](uint64_t k) {
       return Value{absl::StrCat("https://example.org/", Mix(k) % 100000)};
     }},
    {"wide numbers", LogicalType::HUGEINT,
     [](uint64_t k) {
       return Value::HUGEINT(
         duckdb::hugeint_t{static_cast<int64_t>(k % 7), Mix(k)});
     }},
    {"booleans", LogicalType::BOOLEAN,
     [](uint64_t k) { return Value::BOOLEAN(Mix(k) % 3 == 0); }},
    {"mostly multiples", LogicalType::BIGINT,
     [](uint64_t k) {
       const auto m = Mix(k);
       return Number(m % 600 * 100 + (m / 600 % 10 == 0 ? m / 6000 % 100 : 7));
     }},
    {"skewed amounts", LogicalType::INTEGER,
     [](uint64_t k) {
       const auto m = Mix(k);
       const auto whole =
         m % 600 * (m >> 20 & 255) / 256 * (m >> 28 & 255) / 256;
       return Value::INTEGER(
         static_cast<int32_t>(whole * 16 + (Mix(k + 1) % 10 >= 3 ? 15 : 11)));
     }},
    {"days", LogicalType::DATE,
     [](uint64_t k) {
       return Value::DATE(
         duckdb::date_t{static_cast<int32_t>(9000 + Mix(k) % 1500)});
     }},
    {"decimals", LogicalType::DECIMAL(9, 2),
     [](uint64_t k) {
       return Value::DECIMAL(static_cast<int32_t>(Mix(k) % 100000), 9, 2);
     }},
    {"zeros of both signs", LogicalType::DOUBLE,
     [](uint64_t k) {
       return Value::DOUBLE(k % 5 == 0   ? -0.0
                            : k % 5 == 1 ? 0.0
                                         : static_cast<double>(Mix(k) % 50));
     }},
    {"ids", LogicalType::VARCHAR,
     [](uint64_t k) {
       return Value{absl::StrCat(Hex(Mix(k), 8), "-", Hex(Mix(k + 1), 12))};
     }},
    {"sentences", LogicalType::VARCHAR,
     [](uint64_t k) {
       return Value{absl::StrCat("the text number ", Mix(k) % 100000, " of ",
                                 Mix(k + 1) % 50, " others")};
     }},
    {"empty or not", LogicalType::VARCHAR,
     [](uint64_t k) {
       return Value{k % 3 == 0 ? "" : absl::StrCat("x", Mix(k) % 100)};
     }},
  };
}

Table RandomTable(uint64_t seed) {
  std::mt19937_64 gen{seed};
  const auto shapes = RandomShapes();
  constexpr uint64_t kRowCounts[] = {900, 1024, 3000, 10240, 11111, 20480};
  const uint64_t rows = kRowCounts[gen() % std::size(kRowCounts)];
  Table table;
  std::vector<std::vector<uint64_t>> keys;
  const size_t columns = 2 + gen() % 4;
  for (size_t i = 0; i != columns; ++i) {
    const auto& shape = shapes[gen() % shapes.size()];
    const bool follows = i != 0 && gen() % 4 != 0;
    const auto from = follows ? gen() % i : 0;
    constexpr uint64_t kExceptions[] = {0, 0, 1, 10, 60, 110, 130, 300};
    const auto exceptions = kExceptions[gen() % std::size(kExceptions)];
    constexpr uint64_t kDistinct[] = {1, 3, 200, 700, 5000, 1000000};
    const auto distinct = kDistinct[gen() % std::size(kDistinct)];
    constexpr uint64_t kRuns[] = {1, 1, 1, 4, 40, 1500};
    const auto run = kRuns[gen() % std::size(kRuns)];
    constexpr uint64_t kNulls[] = {0, 0, 1, 60, 120, 500, 990};
    const auto nulls = kNulls[gen() % std::size(kNulls)];
    const uint64_t first_value = gen() % 6 == 0 ? rows / 7 : 0;
    const auto salt = gen();
    std::vector<uint64_t> key(rows);
    Column column{absl::StrCat("column ", i, " of ", shape.name,
                               follows ? " after column " : "",
                               follows ? absl::StrCat(from) : ""),
                  shape.type,
                  {},
                  kCompressions[gen() % 3],
                  static_cast<uint32_t>(rows + seed % 3)};
    for (uint64_t row = 0; row != rows; ++row) {
      key[row] = follows ? keys[from][row] : Mix(row / run + salt) % distinct;
      if (gen() % 1000 < exceptions) {
        key[row] = gen();
      }
      column.rows.push_back(row < first_value || gen() % 1000 < nulls
                              ? Value{shape.type}
                              : shape.value(key[row] + salt % 5));
    }
    keys.push_back(std::move(key));
    table.push_back(std::move(column));
  }
  return table;
}

TEST_F(RelatedColumnsTest, RandomTablesReadBack) {
  for (uint64_t seed = 0; seed != 200; ++seed) {
    SCOPED_TRACE(absl::StrCat("seed ", seed));
    const auto table = RandomTable(seed);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteTable(dir, kSeg, table);
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
  }
}

}  // namespace
