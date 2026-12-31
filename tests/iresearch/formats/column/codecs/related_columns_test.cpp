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
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/patch.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;

constexpr uint32_t kGroup = 20480;
constexpr uint64_t kAllRows = 2 * kGroup + 3000;
constexpr irs::field_id kUser = 1;
constexpr irs::field_id kCity = 2;
constexpr irs::field_id kAge = 3;

struct Column {
  irs::field_id id;
  LogicalType type;
  std::function<Value(uint64_t)> value;
};

uint64_t UserOf(uint64_t row) { return Mix(row) % 700; }

std::vector<Column> Columns() {
  return {
    {kUser, LogicalType::BIGINT,
     [](uint64_t row) {
       return Value::BIGINT(static_cast<int64_t>(Mix(UserOf(row)) >> 1));
     }},
    {kCity, LogicalType::VARCHAR,
     [](uint64_t row) {
       return row % 97 == 0
                ? Value{LogicalType::VARCHAR}
                : Value{absl::StrCat("city ", Mix(UserOf(row)) % 200)};
     }},
    {kAge, LogicalType::INTEGER,
     [](uint64_t row) {
       return row % 1000 == 7
                ? Value::INTEGER(static_cast<int32_t>(Mix(row) % 100000))
                : Value::INTEGER(
                    static_cast<int32_t>(Mix(UserOf(row) + 9) % 90000));
     }},
  };
}

std::vector<Value> RowsOf(const Column& column, uint64_t rows) {
  std::vector<Value> values;
  values.reserve(rows);
  for (uint64_t row = 0; row != rows; ++row) {
    values.push_back(column.value(row));
  }
  return values;
}

class RelatedColumnsTest : public TestBase {
 protected:
  static void Write(const tests::IndexDir& dir, std::string_view name,
                    irs::Compression compression) {
    irs::ColWriter w{dir.Tracker(name)};
    std::vector<irs::ColumnWriter*> writers;
    std::vector<std::vector<Value>> values;
    for (const auto& column : Columns()) {
      writers.push_back(&w.OpenColumn(
        column.id, column.type,
        {.row_group_size = kGroup, .compression = compression}));
      values.push_back(RowsOf(column, kAllRows));
    }
    const auto columns = Columns();
    for (size_t i = 0; i != columns.size(); ++i) {
      AppendRows(*writers[i], columns[i].type, values[i]);
    }
    w.Commit(0);
    dir.Seal(name, *w.TakeReader());
  }

  static size_t Dependent(const irs::ColumnReader& column) {
    return static_cast<size_t>(
      absl::c_count_if(column.DataBlocks(), [](const auto& block) {
        return block.source_size != 0;
      }));
  }

  static size_t DependentOf(irs::SegmentReader& reader) {
    size_t dependent = 0;
    for (const auto& column : Columns()) {
      if (const auto* const col = reader.Column(column.id)) {
        dependent += Dependent(*col);
      }
    }
    return dependent;
  }

  static void CheckRows(irs::SegmentReader& reader,
                        const irs::ColumnReader& col,
                        const std::vector<Value>& rows) {
    ASSERT_EQ(rows.size(), col.RowCount());
    auto state = col.InitScan(reader.Ctx());
    for (uint64_t pos = 0; pos < rows.size();) {
      const auto take =
        std::min<duckdb::idx_t>(rows.size() - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector batch{col.Type(), STANDARD_VECTOR_SIZE};
      col.Scan(state, batch, take);
      for (duckdb::idx_t k = 0; k != take; ++k) {
        ASSERT_TRUE(
          Value::NotDistinctFrom(rows[pos + k], batch.GetValue(k)))
          << "scanned row " << pos + k << ": " << rows[pos + k].ToString()
          << " != " << batch.GetValue(k).ToString();
      }
      pos += take;
    }
    irs::ColumnReader::PointReader points{reader, col};
    duckdb::Vector out{col.Type(), 1};
    for (uint64_t row = 0; row < rows.size(); row += 311) {
      duckdb::FlatVector::ValidityMutable(out).Reset();
      ASSERT_EQ(!rows[row].IsNull(), points.FetchRow(row, out, 0))
        << "row " << row;
      if (!rows[row].IsNull()) {
        ASSERT_TRUE(Value::NotDistinctFrom(rows[row], out.GetValue(0)))
          << "row " << row;
      }
    }
  }
};

TEST_F(RelatedColumnsTest, ColumnsThatFollowFromAnotherReadBack) {
  for (const auto compression : kCompressions) {
    SCOPED_TRACE(static_cast<int>(compression));
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    Write(dir, kSeg, compression);
    irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
    if (compression == irs::Compression::Compact) {
      EXPECT_NE(0, DependentOf(reader));
    } else if (compression == irs::Compression::None) {
      EXPECT_EQ(0, DependentOf(reader));
    }
    for (const auto& column : Columns()) {
      SCOPED_TRACE(column.id);
      ASSERT_NO_FATAL_FAILURE(CheckRows(reader, *reader.Column(column.id),
                                        RowsOf(column, kAllRows)));
    }
  }
}

TEST_F(RelatedColumnsTest, UpdatedRowsLeaveTheOthersReadable) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, kSeg, irs::Compression::Compact);
  irs::SegmentReader reader = tests::OpenColReader(dir, kSeg);
  for (const auto& column : Columns()) {
    SCOPED_TRACE(column.id);
    const auto& col = *reader.Column(column.id);
    auto rows = RowsOf(column, kAllRows);
    std::vector<uint64_t> updated;
    for (uint64_t row = 5; row < kAllRows; row += 1234) {
      updated.push_back(row);
      rows[row] = column.value(row + 1);
    }
    duckdb::Vector values{column.type, updated.size()};
    for (size_t i = 0; i != updated.size(); ++i) {
      values.SetValue(i, rows[updated[i]]);
    }
    duckdb::FlatVector::SetSize(values, updated.size());
    const irs::PatchedColumnReader patched{
      col, irs::ColumnPatch::Merge(nullptr, column.type, updated, values)};
    ASSERT_EQ(Dependent(col), Dependent(patched));
    ASSERT_NO_FATAL_FAILURE(CheckRows(reader, patched, rows));
  }
}

TEST_F(RelatedColumnsTest, CopiedRowGroupsKeepReadingTheirSource) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, "src", irs::Compression::Compact);
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto columns = Columns();
  const std::vector<std::vector<irs::field_id>> kept{
    {kUser, kCity, kAge}, {kCity, kAge}, {kUser}, {kAge}};
  for (size_t i = 0; i != kept.size(); ++i) {
    const auto name = absl::StrCat("dst", i);
    SCOPED_TRACE(name);
    {
      irs::ColWriter w{dir.Tracker(name)};
      irs::ReadContext context{src};
      for (const auto& column : columns) {
        if (!absl::c_linear_search(kept[i], column.id)) {
          continue;
        }
        auto& writer =
          w.OpenColumn(column.id, column.type,
                       {.row_group_size = kGroup,
                        .compression = irs::Compression::Compact});
        irs::ColumnSource from{*src.Column(column.id), context};
        ASSERT_TRUE(
          writer.CopyRows(0, from, 0, kAllRows, [] { return true; }));
        irs::ColumnSource again{*src.Column(column.id), context};
        ASSERT_TRUE(writer.CopyRows(kAllRows, again, 100, kAllRows - 100,
                                    [] { return true; }));
      }
      w.Commit(0);
      dir.Seal(name, *w.TakeReader());
    }
    irs::SegmentReader dst = tests::OpenColReader(dir, name);
    for (const auto& column : columns) {
      if (!absl::c_linear_search(kept[i], column.id)) {
        continue;
      }
      SCOPED_TRACE(column.id);
      auto rows = RowsOf(column, kAllRows);
      const std::vector<Value> more{rows.begin() + 100, rows.end()};
      rows.insert(rows.end(), more.begin(), more.end());
      ASSERT_NO_FATAL_FAILURE(CheckRows(dst, *dst.Column(column.id), rows));
    }
  }
}

}  // namespace
