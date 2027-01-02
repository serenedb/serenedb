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

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/meta/enum_name.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/codecs/column_checks.hpp"
#include "tests/iresearch/formats/column/codecs/column_tables.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;

class MergedColumnsTest : public TestBase {
 protected:
  static void Check(const Case& c) {
    SCOPED_TRACE(c.name);
    const auto rows = ExpectedRows(c);
    const auto moved =
      RowsOf(c.rows, [&](uint64_t row) { return rows[(row + 1000) % c.rows]; });
    for (const auto compression : kCompressions) {
      SCOPED_TRACE(magic_enum::enum_name(compression.kind));
      ASSERT_NO_FATAL_FAILURE(CheckMergedRows(
        {{{c.name, c.type, rows, compression, c.rg_size}},
         {{c.name, c.type, moved, compression, c.rg_size}}},
        [&](uint64_t row) { return row / c.rg_size == 1 && row % 3 == 0; }));
    }
  }
};

TEST_F(MergedColumnsTest, OfIntegers) { IntegerCases(Check); }

TEST_F(MergedColumnsTest, OfTheEdgesOfTheIntegerTypes) { EdgeCases(Check); }

TEST_F(MergedColumnsTest, OfFloats) { FloatCases(Check); }

TEST_F(MergedColumnsTest, OfBooleans) { BooleanCases(Check); }

TEST_F(MergedColumnsTest, OfConstants) { ConstantCases(Check); }

TEST_F(MergedColumnsTest, OfDatesTimesDecimalsAndIds) { OtherTypeCases(Check); }

TEST_F(MergedColumnsTest, OfTexts) { TextCases(Check); }

TEST_F(MergedColumnsTest, OfTextsOfNumbersInAFrame) { ShapedTextCases(Check); }

TEST_F(MergedColumnsTest, OfRowGroupsThatEndInsideAVector) {
  OddBlockCases(Check);
}

class UpdatedColumnsTest : public TestBase {
 protected:
  static void Check(const Case& c) {
    SCOPED_TRACE(c.name);
    const auto stored = ExpectedRows(c);
    auto rows = stored;
    std::vector<uint64_t> updated;
    for (uint64_t row = 0; row != c.rows; ++row) {
      if (row % 97 == 5 || (row + 50) % c.rg_size < 100 || row + 1 == c.rows) {
        updated.push_back(row);
        rows[row] = stored[(row * 31 + 7) % c.rows];
      }
    }
    duckdb::Vector values{c.type, updated.size()};
    for (size_t i = 0; i != updated.size(); ++i) {
      values.SetValue(i, rows[updated[i]]);
    }
    duckdb::FlatVector::SetSize(values, updated.size());
    const auto patch =
      irs::ColumnPatch::Merge(nullptr, c.type, updated, values);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    ASSERT_NO_FATAL_FAILURE(
      WriteCase(dir, c, stored, irs::Compression::Default));
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    const auto* column = reader.Column(kField);
    ASSERT_NE(nullptr, column);
    const irs::PatchedColumnReader patched{*column, patch};
    ASSERT_NO_FATAL_FAILURE(
      CheckEveryRead({reader, reader.Ctx(), patched, rows, c.rg_size}));
  }
};

TEST_F(UpdatedColumnsTest, OfIntegers) { IntegerCases(Check); }

TEST_F(UpdatedColumnsTest, OfFloats) { FloatCases(Check); }

TEST_F(UpdatedColumnsTest, OfBooleans) { BooleanCases(Check); }

TEST_F(UpdatedColumnsTest, OfConstants) { ConstantCases(Check); }

TEST_F(UpdatedColumnsTest, OfDatesTimesDecimalsAndIds) {
  OtherTypeCases(Check);
}

TEST_F(UpdatedColumnsTest, OfTexts) { TextCases(Check); }

TEST_F(UpdatedColumnsTest, OfTextsOfNumbersInAFrame) { ShapedTextCases(Check); }

TEST_F(UpdatedColumnsTest, OfRowGroupsThatEndInsideAVector) {
  OddBlockCases(Check);
}

}  // namespace
