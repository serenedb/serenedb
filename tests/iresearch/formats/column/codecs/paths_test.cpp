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

#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <string>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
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
      SCOPED_TRACE(magic_enum::enum_name(compression));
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

TEST_F(ColumnPathsTest, RowGroupsThatEndInsideAVector) {
  OddBlockCases(Check);
}

TEST_F(ColumnPathsTest, LargeRowGroups) { LargeGroupCases(Check); }

}  // namespace
