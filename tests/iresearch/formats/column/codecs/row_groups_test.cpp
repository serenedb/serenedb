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
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/merge/memory.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/meta/enum_name.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/codecs/column_checks.hpp"
#include "tests/iresearch/formats/column/codecs/column_tables.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;
using irs::Compression;

struct Shape {
  std::string name;
  LogicalType type;
  std::function<Value(uint64_t)> value;
};

std::string Letters(uint64_t seed, size_t size) {
  constexpr std::string_view kLetters =
    "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_";
  constexpr size_t kPerWord = 10;
  const auto base = Mix(seed);
  std::string out(size, '0');
  for (size_t at = 0; at < size; at += kPerWord) {
    auto bits = Mix(base + at);
    for (auto i = at; i != std::min(at + kPerWord, size); ++i) {
      out[i] = kLetters[bits % kLetters.size()];
      bits /= kLetters.size();
    }
  }
  return out;
}

const std::vector<Shape>& Shapes() {
  static const auto kFields = LogicalType::STRUCT(
    {{"number", LogicalType::INTEGER}, {"text", LogicalType::VARCHAR}});
  static const std::vector<Shape> kShapes{
    {"a counter", LogicalType::BIGINT,
     [](uint64_t g) { return Value::BIGINT(static_cast<int64_t>(g)); }},
    {"numbers of every bit", LogicalType::BIGINT,
     [](uint64_t g) { return Value::BIGINT(static_cast<int64_t>(Mix(g))); }},
    {"few numbers with nulls", LogicalType::INTEGER,
     [](uint64_t g) {
       return g % 7 == 3 ? Value{LogicalType::INTEGER}
                         : Value::INTEGER(static_cast<int32_t>(Mix(g) % 90));
     }},
    {"runs", LogicalType::SMALLINT,
     [](uint64_t g) {
       return Value::SMALLINT(static_cast<int16_t>(g / 37 % 11));
     }},
    {"prices", LogicalType::DOUBLE,
     [](uint64_t g) {
       return Value::DOUBLE(static_cast<double>(Mix(g) % 100000) / 100);
     }},
    {"flags with nulls", LogicalType::BOOLEAN,
     [](uint64_t g) {
       return g % 5 == 1 ? Value{LogicalType::BOOLEAN}
                         : Value::BOOLEAN(Mix(g) % 3 == 0);
     }},
    {"wide numbers", LogicalType::HUGEINT,
     [](uint64_t g) { return Wide(LogicalType::HUGEINT, g); }},
    {"categories with nulls", LogicalType::VARCHAR,
     [](uint64_t g) {
       return g % 9 == 0 ? Value{LogicalType::VARCHAR}
                         : Value{absl::StrCat("category ", Mix(g) % 40)};
     }},
    {"ids", LogicalType::VARCHAR,
     [](uint64_t g) {
       return Value{absl::StrCat(Hex(Mix(g), 8), "-", Hex(Mix(g + 1), 12))};
     }},
    {"sentences", LogicalType::VARCHAR,
     [](uint64_t g) {
       return Value{absl::StrCat("row number ", g, " of a table with ",
                                 Mix(g) % 100, " others")};
     }},
    {"longer texts", LogicalType::VARCHAR,
     [](uint64_t g) { return Value{Letters(g, 500 + g % 300)}; }},
    {"lists", LogicalType::LIST(LogicalType::INTEGER),
     [](uint64_t g) {
       std::vector<Value> elements;
       for (uint64_t i = 0; i != g % 5; ++i) {
         elements.push_back(Value::INTEGER(static_cast<int32_t>(g + i)));
       }
       return g % 11 == 2
                ? Value{LogicalType::LIST(LogicalType::INTEGER)}
                : Value::LIST(LogicalType::INTEGER, std::move(elements));
     }},
    {"structs", kFields,
     [](uint64_t g) {
       return g % 13 == 0
                ? Value{kFields}
                : Value::STRUCT(
                    kFields,
                    {g % 3 == 0 ? Value{LogicalType::INTEGER}
                                : Value::INTEGER(static_cast<int32_t>(g)),
                     Value{absl::StrCat("text ", g % 20)}});
     }},
  };
  return kShapes;
}

Table TableOf(uint64_t rows, uint32_t group, Compression compression) {
  Table table;
  for (const auto& shape : Shapes()) {
    table.push_back(
      {shape.name, shape.type, RowsOf(rows, shape.value), compression, group});
  }
  return table;
}

void CheckWritten(const Table& table, bool every_read,
                  std::vector<uint64_t> starts = {}) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteTable(dir, kSeg, table, std::move(starts));
  irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
  ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table, every_read));
}

class RowGroupsTest : public TestBase {};

TEST_F(RowGroupsTest, RowGroupsOfEverySmallSizeReadBack) {
  for (const uint32_t group : {1, 2, 63, 64, 65, 127, 128, 129, 700}) {
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(absl::StrCat(group, " rows, ",
                                magic_enum::enum_name(compression.kind)));
      ASSERT_NO_FATAL_FAILURE(CheckWritten(
        TableOf(uint64_t{group} * 3 + group / 2 + 1, group, compression),
        /*every_read=*/group <= 129));
    }
  }
}

TEST_F(RowGroupsTest, RowGroupsAroundTheSizeOfABlockReadBack) {
  for (const uint32_t group :
       {1023, 1024, 1025, 1151, 1153, 2047, 2049, 3000}) {
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(absl::StrCat(group, " rows, ",
                                magic_enum::enum_name(compression.kind)));
      ASSERT_NO_FATAL_FAILURE(CheckWritten(
        TableOf(uint64_t{group} * 2 + group / 2 + 1, group, compression),
        /*every_read=*/group == 1025));
    }
  }
}

TEST_F(RowGroupsTest, RowGroupsThatStartAnywhereReadBack) {
  for (const auto compression : kCompressions) {
    SCOPED_TRACE(magic_enum::enum_name(compression.kind));
    auto table = TableOf(19000, 4096, compression);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteTable(dir, kSeg, table, {0, 1, 4, 1031, 1032, 5000, 5129, 12000});
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    std::vector<uint64_t> starts;
    uint64_t start = 0;
    for (const auto& block : reader.Column(IdOf(0))->DataBlocks()) {
      starts.push_back(start);
      start += block.tuple_count;
    }
    EXPECT_EQ((std::vector<uint64_t>{0, 1, 4, 1031, 1032, 5000, 5129, 12000,
                                     12288, 16384}),
              starts);
    ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
  }
}

TEST_F(RowGroupsTest, EqualColumnsInRowGroupsOfOtherSizesReadBack) {
  constexpr uint64_t kRowCount = 9000;
  for (const auto compression : kCompressions) {
    SCOPED_TRACE(magic_enum::enum_name(compression.kind));
    Table table;
    for (const auto& shape : Shapes()) {
      for (const uint32_t group : {4096, 2048, 1000, 4096}) {
        table.push_back({absl::StrCat(shape.name, " by ", group), shape.type,
                         RowsOf(kRowCount, shape.value), compression, group});
      }
    }
    ASSERT_NO_FATAL_FAILURE(CheckWritten(table, /*every_read=*/false));
  }
}

size_t ElementsOf(uint64_t row, uint32_t group, size_t most) {
  switch (row / group % 5) {
    case 1:
      return row % group == group / 2 ? most : 0;
    case 3:
      return 3;
    case 4:
      return Mix(row) % 4;
    default:
      return 0;
  }
}

bool NullOf(uint64_t row, uint32_t group) {
  return row / group % 5 == 2 || (row / group % 5 == 4 && row % 7 == 0);
}

struct NestedShape {
  std::string name;
  LogicalType type;
  std::function<Value(uint64_t row, uint32_t group)> value;
};

std::vector<NestedShape> NestedShapes() {
  const auto list_of = [](const LogicalType& element, size_t count,
                          auto&& element_at) {
    std::vector<Value> elements;
    elements.reserve(count);
    for (uint64_t i = 0; i != count; ++i) {
      elements.push_back(element_at(i));
    }
    return Value::LIST(element, std::move(elements));
  };
  const auto numbers = LogicalType::LIST(LogicalType::BIGINT);
  const auto texts = LogicalType::LIST(LogicalType::VARCHAR);
  const auto deep = LogicalType::LIST(numbers);
  const auto pair = LogicalType::STRUCT(
    {{"number", LogicalType::INTEGER}, {"text", LogicalType::VARCHAR}});
  const auto pairs = LogicalType::LIST(pair);
  const auto inner =
    LogicalType::STRUCT({{"price", LogicalType::DOUBLE}, {"numbers", numbers}});
  const auto fields = LogicalType::STRUCT(
    {{"id", LogicalType::BIGINT}, {"texts", texts}, {"inner", inner}});
  const auto vector = LogicalType::ARRAY(LogicalType::FLOAT, 3);
  const auto vectors = LogicalType::LIST(vector);
  const auto number = [](uint64_t row, uint64_t i) {
    return (row + i) % 6 == 5
             ? Value{LogicalType::BIGINT}
             : Value::BIGINT(static_cast<int64_t>(Mix(row * 31 + i) % 5000));
  };
  const auto text = [](uint64_t row, uint64_t i) {
    return (row + i) % 8 == 7 ? Value{LogicalType::VARCHAR}
                              : Value{absl::StrCat("tag ", Mix(row + i) % 300)};
  };
  const auto numbers_at = [=](uint64_t row, size_t count) {
    return list_of(LogicalType::BIGINT, count,
                   [&](uint64_t i) { return number(row, i); });
  };
  const auto texts_at = [=](uint64_t row, size_t count) {
    return list_of(LogicalType::VARCHAR, count,
                   [&](uint64_t i) { return text(row, i); });
  };
  const auto pair_at = [=](uint64_t row, uint64_t i) {
    return (row + i) % 9 == 4
             ? Value{pair}
             : Value::STRUCT(
                 pair,
                 {Value::INTEGER(static_cast<int32_t>(row + i)), text(row, i)});
  };
  return {
    {"lists of numbers", numbers,
     [=](uint64_t row, uint32_t group) {
       return NullOf(row, group)
                ? Value{numbers}
                : numbers_at(row, ElementsOf(row, group, 30000));
     }},
    {"lists of texts", texts,
     [=](uint64_t row, uint32_t group) {
       return NullOf(row, group) ? Value{texts}
                                 : texts_at(row, ElementsOf(row, group, 5000));
     }},
    {"lists of nulls", numbers,
     [=](uint64_t row, uint32_t group) {
       return list_of(LogicalType::BIGINT, ElementsOf(row, group, 9000),
                      [](uint64_t) { return Value{LogicalType::BIGINT}; });
     }},
    {"lists of lists", deep,
     [=](uint64_t row, uint32_t group) {
       if (NullOf(row, group)) {
         return Value{deep};
       }
       const auto count = ElementsOf(row, group, 2000);
       return list_of(numbers, count, [&](uint64_t i) {
         return i % 5 == 3 ? Value{numbers}
                           : numbers_at(row + i, count == 2000 && i != 77 ? 0
                                                 : count == 2000 ? 12000
                                                                 : i);
       });
     }},
    {"lists of structs", pairs,
     [=](uint64_t row, uint32_t group) {
       return NullOf(row, group)
                ? Value{pairs}
                : list_of(pair, ElementsOf(row, group, 4000),
                          [&](uint64_t i) { return pair_at(row, i); });
     }},
    {"structs with lists", fields,
     [=](uint64_t row, uint32_t group) {
       if (NullOf(row, group)) {
         return Value{fields};
       }
       const auto count = ElementsOf(row, group, 3000);
       return Value::STRUCT(
         fields,
         {number(row, 0), row % 5 == 0 ? Value{texts} : texts_at(row, count),
          row % 6 == 1
            ? Value{inner}
            : Value::STRUCT(inner,
                            {Value::DOUBLE(static_cast<double>(row % 1000) / 4),
                             numbers_at(row, 4 * count)})});
     }},
    {"lists of vectors", vectors,
     [=](uint64_t row, uint32_t group) {
       return list_of(vector, ElementsOf(row, group, 2000), [&](uint64_t i) {
         return i % 10 == 9
                  ? Value{vector}
                  : Value::ARRAY(LogicalType::FLOAT,
                                 {Value::FLOAT(static_cast<float>(row)),
                                  Value::FLOAT(static_cast<float>(i) / 2),
                                  Value::FLOAT(1)});
       });
     }},
  };
}

TEST_F(RowGroupsTest, ListsOfNoneAndOfThousandsOfElementsReadBack) {
  for (const auto& shape : NestedShapes()) {
    for (const uint32_t group : {100, 1000, 2048}) {
      const auto rows = RowsOf(uint64_t{group} * 6 + 17, [&](uint64_t row) {
        return shape.value(row, group);
      });
      for (const auto compression : kCompressions) {
        SCOPED_TRACE(absl::StrCat(shape.name, ", ", group, " rows, ",
                                  magic_enum::enum_name(compression.kind)));
        ASSERT_NO_FATAL_FAILURE(
          CheckWritten({{shape.name, shape.type, rows, compression, group}},
                       /*every_read=*/group == 1000));
      }
    }
  }
}

TEST_F(RowGroupsTest, ListsOfEveryTypeBesideRowGroupsWithoutElementsReadBack) {
  constexpr uint32_t kGroup = 500;
  auto elements = IntegerTypes();
  elements.insert(
    elements.end(),
    {LogicalType::FLOAT, LogicalType::DOUBLE, LogicalType::BOOLEAN,
     LogicalType::DATE, LogicalType::TIMESTAMP, LogicalType::DECIMAL(4, 1),
     LogicalType::DECIMAL(9, 2), LogicalType::DECIMAL(18, 3),
     LogicalType::DECIMAL(38, 4), LogicalType::UUID, LogicalType::INTERVAL,
     LogicalType::VARCHAR, LogicalType::BLOB});
  for (const auto& element : elements) {
    const auto type = LogicalType::LIST(element);
    const auto rows = RowsOf(6 * kGroup + 100, [&](uint64_t row) {
      if (NullOf(row, kGroup)) {
        return Value{type};
      }
      std::vector<Value> values;
      for (uint64_t i = 0; i != ElementsOf(row, kGroup, 700); ++i) {
        values.push_back((row + i) % 10 == 9 ? Value{element}
                                             : SomeValue(element, row + i));
      }
      return Value::LIST(element, std::move(values));
    });
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(absl::StrCat(type.ToString(), ", ",
                                magic_enum::enum_name(compression.kind)));
      ASSERT_NO_FATAL_FAILURE(
        CheckWritten({{type.ToString(), type, rows, compression, kGroup}},
                     /*every_read=*/true));
    }
  }
}

TEST_F(RowGroupsTest, MergedListsOfNoneAndOfThousandsOfElementsReadBack) {
  constexpr uint32_t kGroup = 1000;
  for (const auto compression : kCompressions) {
    SCOPED_TRACE(magic_enum::enum_name(compression.kind));
    std::vector<Table> tables(2);
    for (const auto& shape : NestedShapes()) {
      for (uint64_t at = 0; at != tables.size(); ++at) {
        tables[at].push_back({shape.name, shape.type,
                              RowsOf(5000 + at * 317,
                                     [&](uint64_t row) {
                                       return shape.value(row + at * 2000,
                                                          kGroup);
                                     }),
                              compression, kGroup});
      }
    }
    ASSERT_NO_FATAL_FAILURE(
      CheckMergedRows(tables, [](uint64_t) { return false; }));
    ASSERT_NO_FATAL_FAILURE(CheckMergedRows(tables, [](uint64_t row) {
      return row / kGroup % 2 == 1 && row % 3 == 0;
    }));
  }
}

std::vector<Shape> LongTexts() {
  const auto text = [](std::string value) { return Value{std::move(value)}; };
  return {
    {"every text", LogicalType::VARCHAR,
     [=](uint64_t g) { return text(Letters(g, 4000 + Mix(g) % 5000)); }},
    {"some among short ones", LogicalType::VARCHAR,
     [=](uint64_t g) {
       return g % 3 == 0 ? text(Letters(g, 20000)) : text(absl::StrCat("s", g));
     }},
    {"some among nulls", LogicalType::VARCHAR,
     [=](uint64_t g) {
       return g % 4 == 0 ? text(Letters(g, 9000)) : Value{LogicalType::VARCHAR};
     }},
    {"forty that repeat", LogicalType::VARCHAR,
     [=](uint64_t g) { return text(Letters(Mix(g) % 40, 10000)); }},
    {"sentences of the same words", LogicalType::VARCHAR,
     [=](uint64_t g) {
       std::string out;
       for (uint64_t i = 0; i != 900; ++i) {
         absl::StrAppend(&out, Letters(Mix(g * 1000 + i) % 100, 7), " ");
       }
       return text(std::move(out));
     }},
    {"one letter", LogicalType::VARCHAR,
     [=](uint64_t g) {
       return text(std::string(5000 + g, static_cast<char>('a' + g % 26)));
     }},
    {"one of three megabytes", LogicalType::VARCHAR,
     [=](uint64_t g) {
       return text(g == 123 ? Letters(g, 3'000'000)
                            : absl::StrCat("short ", g));
     }},
    {"bytes", LogicalType::BLOB,
     [](uint64_t g) {
       std::string bytes(6000, '\0');
       for (size_t i = 0; i != bytes.size(); ++i) {
         bytes[i] = static_cast<char>(Mix(g * bytes.size() + i));
       }
       return Value::BLOB_RAW(bytes);
     }},
  };
}

TEST_F(RowGroupsTest, HundredsOfVeryLongTextsInARowGroupReadBack) {
  constexpr uint32_t kGroup = 300;
  for (const auto& shape : LongTexts()) {
    const auto rows = RowsOf(2 * kGroup + 170, shape.value);
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(absl::StrCat(shape.name, ", ",
                                magic_enum::enum_name(compression.kind)));
      ASSERT_NO_FATAL_FAILURE(
        CheckWritten({{shape.name, shape.type, rows, compression, kGroup}},
                     /*every_read=*/compression == Compression::Default));
    }
  }
}

TEST_F(RowGroupsTest, MergedVeryLongTextsReadBack) {
  constexpr uint32_t kGroup = 300;
  for (const auto compression : {Compression::Default, Compression::Compact}) {
    SCOPED_TRACE(magic_enum::enum_name(compression.kind));
    std::vector<Table> tables(2);
    for (const auto& shape : LongTexts()) {
      for (uint64_t at = 0; at != tables.size(); ++at) {
        tables[at].push_back(
          {shape.name, shape.type,
           RowsOf(450 + at * 200,
                  [&](uint64_t row) { return shape.value(row + at * 60); }),
           compression, kGroup});
      }
    }
    ASSERT_NO_FATAL_FAILURE(
      CheckMergedRows(tables, [](uint64_t) { return false; }));
    ASSERT_NO_FATAL_FAILURE(
      CheckMergedRows(tables, [](uint64_t row) { return row % 5 == 1; }));
  }
}

TEST_F(RowGroupsTest, PartsBeyondWhatMayWaitForTheirRowGroupReadBack) {
  constexpr uint32_t kGroup = 160;
  const auto user = [](uint64_t row) { return Mix(row) % 20; };
  const auto follower = [&](uint64_t salt) {
    return RowsOf(2 * kGroup, [&](uint64_t row) {
      return Value{Letters(user(row) + salt, 60)};
    });
  };
  Table table;
  table.push_back(
    {"user", LogicalType::VARCHAR, follower(0), Compression::Compact, kGroup});
  for (uint64_t i = 0; i != 4; ++i) {
    table.push_back({absl::StrCat("large ", i), LogicalType::VARCHAR,
                     RowsOf(2 * kGroup,
                            [&](uint64_t row) {
                              return Value{Letters(row * 10 + i, 115000)};
                            }),
                     Compression::Compact, kGroup});
  }
  table.push_back(
    {"too large to wait", LogicalType::VARCHAR,
     RowsOf(2 * kGroup,
            [&](uint64_t row) { return Value{Letters(row * 10 + 7, 150000)}; }),
     Compression::Compact, kGroup});
  table.push_back({"follows", LogicalType::VARCHAR, follower(1000),
                   Compression::Compact, kGroup});
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteTable(dir, kSeg, table);
  irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
  uint64_t waiting = 0;
  for (size_t i = 1; i != 5; ++i) {
    for (const auto& block : reader.Column(IdOf(i))->DataBlocks()) {
      EXPECT_GT(uint64_t{16} << 20, block.byte_size);
      waiting += block.byte_size;
    }
  }
  EXPECT_LT(uint64_t{96} << 20, waiting);
  for (const auto& block : reader.Column(IdOf(5))->DataBlocks()) {
    EXPECT_LT(uint64_t{16} << 20, block.byte_size);
  }
  ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
}

TEST_F(RowGroupsTest, VeryManyPiecesGoIntoSeveralPools) {
  constexpr uint32_t kGroup = 10240;
  constexpr uint64_t kGroups = 48;
  constexpr uint64_t kWords = 3500;
  const Table table{{"words", LogicalType::VARCHAR,
                     RowsOf(kGroups * kGroup,
                            [&](uint64_t row) {
                              std::string text;
                              for (uint64_t word = 0; word != 6; ++word) {
                                text += Letters(row / kGroup * kWords +
                                                  Mix(row * 6 + word) % kWords,
                                                10);
                              }
                              return Value{text};
                            }),
                     Compression::Default, kGroup}};
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteTable(dir, kSeg, table);
  irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
  absl::flat_hash_set<uint64_t> pools;
  for (const auto& block : reader.Column(IdOf(0))->DataBlocks()) {
    pools.insert(block.shared_offset);
  }
  EXPECT_LT(1, pools.size());
  EXPECT_GT(kGroups, pools.size());
  ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
}

TEST_F(RowGroupsTest, RowGroupsCutShortForMemoryReadBack) {
  constexpr uint32_t kGroup = 20480;
  constexpr uint64_t kCount = 2 * kGroup + 5000;
  const auto user = [](uint64_t row) { return Mix(row) % 700; };
  const auto list = LogicalType::LIST(LogicalType::BIGINT);
  const Table table{
    {"user", LogicalType::BIGINT,
     RowsOf(kCount,
            [&](uint64_t row) {
              return Value::BIGINT(static_cast<int64_t>(Mix(user(row)) >> 1));
            }),
     Compression::Compact, kGroup},
    {"follows", LogicalType::BIGINT,
     RowsOf(kCount,
            [&](uint64_t row) {
              return Value::BIGINT(
                static_cast<int64_t>(Mix(user(row) + 1) >> 1));
            }),
     Compression::Compact, kGroup},
    {"a text that follows", LogicalType::VARCHAR,
     RowsOf(kCount,
            [&](uint64_t row) {
              return row % 11 == 0 ? Value{LogicalType::VARCHAR}
                                   : Value{absl::StrCat(
                                       "city ", Mix(user(row) + 2) % 5000)};
            }),
     Compression::Compact, kGroup},
    {"a list", list,
     RowsOf(kCount,
            [&](uint64_t row) {
              return Value::LIST(
                LogicalType::BIGINT,
                std::vector<Value>(row % 4,
                                   Value::BIGINT(static_cast<int64_t>(row))));
            }),
     Compression::Compact, kGroup},
  };
  for (const std::vector<size_t>& tight :
       {std::vector<size_t>{0}, std::vector<size_t>{1},
        std::vector<size_t>{0, 1, 2, 3}}) {
    SCOPED_TRACE(absl::StrCat(tight.size(), " columns from ", tight.front()));
    irs::MergeMemory memory;
    memory.SetReservation(100'000);
    std::atomic_uint64_t row_bytes{0};
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteTable(dir, kSeg, table, {}, [&](size_t i, irs::ColumnWriter& writer) {
      if (absl::c_linear_search(tight, i)) {
        writer.SetBudget(irs::StagingBudget{memory, row_bytes, 0});
      }
    });
    EXPECT_EQ(0, memory.Held());
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    for (size_t i = 0; i != table.size(); ++i) {
      const auto blocks = reader.Column(IdOf(i))->DataBlocks().size();
      EXPECT_EQ(absl::c_linear_search(tight, i), blocks > 3)
        << table[i].name << " has " << blocks;
    }
    ASSERT_NO_FATAL_FAILURE(CheckTable(reader, table));
  }
}

TEST_F(RowGroupsTest, RowsAppendedThroughASelectionAreTheRowsSelected) {
  constexpr uint32_t kGroup = 500;
  auto shapes = Shapes();
  for (const auto& nested : NestedShapes()) {
    shapes.push_back({nested.name, nested.type,
                      [=](uint64_t row) { return nested.value(row, kGroup); }});
  }
  for (const auto& shape : shapes) {
    SCOPED_TRACE(shape.name);
    const auto rows = RowsOf(6 * kGroup + 70, shape.value);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    {
      irs::ColWriter w{dir.Tracker(kSeg)};
      auto& column =
        w.OpenColumn(kField, shape.type, {.row_group_size = kGroup});
      for (uint64_t pos = 0; pos < rows.size(); pos += STANDARD_VECTOR_SIZE) {
        const auto take =
          std::min<duckdb::idx_t>(rows.size() - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector reversed{shape.type, STANDARD_VECTOR_SIZE};
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        for (duckdb::idx_t k = 0; k != take; ++k) {
          reversed.SetValue(k, rows[pos + take - 1 - k]);
          sel.set_index(k, take - 1 - k);
        }
        duckdb::FlatVector::SetSize(reversed, take);
        column.Append(duckdb::Vector{reversed, sel, take}, take);
      }
      w.Commit(0);
      dir.Seal(kSeg, *w.TakeReader());
    }
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    ASSERT_NO_FATAL_FAILURE(
      CheckReads({reader, reader.Ctx(), *reader.Column(kField), rows, kGroup}));
  }
}

TEST_F(RowGroupsTest, RowGroupsOfOneValueSurviveMerges) {
  constexpr uint32_t kGroup = 2048;
  struct Pair {
    Value one;
    Value other;
  };
  const std::vector<Pair> pairs{
    {Value::BIGINT(7), Value::BIGINT(-7)},
    {Value::DOUBLE(0.5), Value::DOUBLE(1e300)},
    {Value::BOOLEAN(true), Value::BOOLEAN(false)},
    {Value::DATE(duckdb::date_t{1}), Value::DATE(duckdb::date_t{20000})},
    {Value::HUGEINT(duckdb::hugeint_t{1, 2}),
     Value::HUGEINT(duckdb::hugeint_t{2, 1})},
    {Value{"one"}, Value{Letters(1, 700)}},
    {Value{""}, Value{"\n"}},
    {Value::BLOB_RAW(std::string(20, '\xFF')), Value::BLOB_RAW(std::string{})},
  };
  const auto value = [&](const Pair& pair, uint64_t row) {
    switch (row / kGroup) {
      case 0:
        return pair.one;
      case 1:
        return pair.other;
      case 2:
        return Value{pair.one.type()};
      case 3:
        return row % 2 == 0 ? pair.one : Value{pair.one.type()};
      default:
        return row % 3 == 0 ? pair.one : pair.other;
    }
  };
  for (const auto compression : kCompressions) {
    SCOPED_TRACE(magic_enum::enum_name(compression.kind));
    std::vector<Table> tables(2);
    for (const auto& pair : pairs) {
      for (uint64_t at = 0; at != tables.size(); ++at) {
        tables[at].push_back(
          {pair.one.type().ToString(), pair.one.type(),
           RowsOf((5 - at) * kGroup,
                  [&](uint64_t row) { return value(pair, row); }),
           compression, kGroup});
      }
    }
    const std::vector<std::function<bool(uint64_t)>> deletes{
      [](uint64_t) { return false; },
      [](uint64_t row) { return row / kGroup == 1 && row % 2 == 0; },
      [](uint64_t row) { return row / kGroup != 3; },
      [](uint64_t row) { return row / kGroup == 3 && row % 2 == 1; },
      [](uint64_t row) { return row / kGroup == 4 && row % 3 != 0; },
    };
    for (size_t i = 0; i != deletes.size(); ++i) {
      SCOPED_TRACE(absl::StrCat("deletes ", i));
      ASSERT_NO_FATAL_FAILURE(CheckMergedRows(tables, deletes[i]));
    }
  }
}

}  // namespace
