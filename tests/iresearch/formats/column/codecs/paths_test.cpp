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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/codecs/column_checks.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;

class ColumnPathsTest : public TestBase {
 protected:
  static void DescribeBlocks(irs::SegmentReader& r,
                             const irs::ColumnReader& col) {
    irs::ReadContext ctx{r};
    irs::BlockWindow window{};
    uint64_t row = 0;
    for (const auto& block : col.DataBlocks()) {
      window = col.Locate(row, window);
      const auto segment = col.OpenSegment(window.block, ctx);
      if (segment->function.describe) {
        std::string described;
        segment->function.describe(*segment, described);
        EXPECT_FALSE(described.empty()) << "block at row " << row;
      }
      row += block.tuple_count;
    }
  }

  static void Check(const Case& c) {
    SCOPED_TRACE(c.name);
    const auto rows = ExpectedRows(c);
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(magic_enum::enum_name(compression.kind));
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, rows, compression));
      irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      ASSERT_NO_FATAL_FAILURE(
        CheckEveryRead({r, r.Ctx(), *col, rows, c.rg_size}));
      DescribeBlocks(r, *col);
    }
  }
};

TEST_F(ColumnPathsTest, Integers) { IntegerCases(Check); }

TEST_F(ColumnPathsTest, EdgesOfTheIntegerTypes) { EdgeCases(Check); }

TEST_F(ColumnPathsTest, Floats) { FloatCases(Check); }

TEST_F(ColumnPathsTest, Booleans) { BooleanCases(Check); }

TEST_F(ColumnPathsTest, Constants) { ConstantCases(Check); }

TEST_F(ColumnPathsTest, DatesTimesDecimalsAndIds) { OtherTypeCases(Check); }

TEST_F(ColumnPathsTest, Texts) { TextCases(Check); }

TEST_F(ColumnPathsTest, TextsOfNumbersInAFrame) { ShapedTextCases(Check); }

TEST_F(ColumnPathsTest, RowGroupsThatEndInsideAVector) { OddBlockCases(Check); }

TEST_F(ColumnPathsTest, LargeRowGroups) { LargeGroupCases(Check); }

void ExpectReadInPlace(const irs::SegmentReader& reader,
                       const irs::ColumnReader& column) {
  irs::ReadContext context{reader};
  const auto& file = *reader.File();
  const auto expect = [&](std::string_view what, uint64_t offset,
                          uint64_t size) {
    if (size == 0) {
      return;
    }
    auto block = context.RegisterColBlock(offset, size);
    const auto pin = irs::Runtime::Get().Buffers().Pin(block);
    EXPECT_EQ(file.Data() + offset, pin.Ptr())
      << what << " of " << size << " bytes at " << offset << " in a file of "
      << file.GetSize();
    EXPECT_EQ(0, offset % (size < 4096 ? 8 : 64));
  };
  for (const auto& block : column.DataBlocks()) {
    expect("a part", block.file_offset, block.byte_size);
    expect("a pool", block.shared_offset, block.shared_size);
  }
  column.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    ExpectReadInPlace(reader, sub.column);
  });
}

TEST_F(ColumnPathsTest, EveryPartOfAMappedFileIsReadInPlace) {
  const auto pair = LogicalType::STRUCT(
    {{"number", LogicalType::INTEGER}, {"text", LogicalType::VARCHAR}});
  const std::vector<Case> cases{
    {"small numbers", LogicalType::BIGINT, Periodic,
     [](uint64_t g) {
       return Value::BIGINT(static_cast<int64_t>(Mix(g) % 1000));
     }},
    {"numbers of every bit", LogicalType::BIGINT, All,
     [](uint64_t g) { return Value::BIGINT(static_cast<int64_t>(Mix(g))); }},
    {"wide numbers", LogicalType::HUGEINT, Periodic,
     [](uint64_t g) { return Wide(LogicalType::HUGEINT, g); }},
    {"categories", LogicalType::VARCHAR, Periodic,
     [](uint64_t g) { return Value{absl::StrCat("category ", Mix(g) % 50)}; }},
    {"sentences", LogicalType::VARCHAR, Periodic,
     [](uint64_t g) {
       return Value{absl::StrCat("the row number ", g, " of all the rows, ",
                                 Mix(g) % 1000, " words")};
     }},
    {"bytes of every bit", LogicalType::BLOB, All,
     [](uint64_t g) {
       std::string bytes(24, '\0');
       for (size_t i = 0; i != bytes.size(); ++i) {
         bytes[i] = static_cast<char>(Mix(g * bytes.size() + i));
       }
       return Value::BLOB_RAW(bytes);
     }},
    {"structs", pair, Periodic,
     [=](uint64_t g) {
       return Value::STRUCT(pair, {Value::INTEGER(static_cast<int32_t>(g % 9)),
                                   Value{absl::StrCat("text ", g)}});
     }},
  };
  for (const auto& c : cases) {
    const auto rows = ExpectedRows(c);
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(
        absl::StrCat(c.name, ", ", magic_enum::enum_name(compression.kind)));
      const auto path =
        test_dir() / absl::StrCat("mapped ", c.name, " ",
                                  static_cast<int>(compression.kind));
      std::filesystem::create_directories(path);
      tests::IndexDir dir{path.string()};
      ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, rows, compression));
      irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
      ASSERT_TRUE(r.File()->IsMapped());
      const auto* col = r.Column(kField);
      ASSERT_NE(nullptr, col);
      ExpectReadInPlace(r, *col);
      ASSERT_NO_FATAL_FAILURE(
        CheckEveryRead({r, r.Ctx(), *col, rows, c.rg_size}));
    }
  }
}

TEST_F(ColumnPathsTest, APartThatFillsTheLastPageOfAMappedFileReadsBack) {
  for (const uint64_t rows : {504, 1016, 4088, 4600}) {
    for (const LogicalType type : {LogicalType::BIGINT, LogicalType::INTEGER}) {
      const auto width = duckdb::GetTypeIdSize(type.InternalType());
      const Case c{absl::StrCat(rows, " of ", type.ToString()),
                   type,
                   All,
                   [&](uint64_t g) { return Wide(type, g); },
                   rows * sizeof(int64_t) / width,
                   1 << 14};
      SCOPED_TRACE(c.name);
      const auto values = ExpectedRows(c);
      const auto path = test_dir() / absl::StrCat("page ", c.name);
      std::filesystem::create_directories(path);
      tests::IndexDir dir{path.string()};
      ASSERT_NO_FATAL_FAILURE(
        WriteCase(dir, c, values, irs::Compression::None));
      irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
      ASSERT_TRUE(r.File()->IsMapped());
      ASSERT_EQ(0, r.File()->GetSize() % 4096);
      const auto* col = r.Column(kField);
      ASSERT_NE(nullptr, col);
      ASSERT_NO_FATAL_FAILURE(
        CheckEveryRead({r, r.Ctx(), *col, values, c.rg_size}));
    }
  }
}

}  // namespace
