////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2027 SereneDB GmbH, Berlin, Germany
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

#include <algorithm>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/geometry_reader.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/reader_test_utils.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::GeometryAxes;
using duckdb::idx_t;
using duckdb::VectorType;
using irs::ColumnReader;

constexpr irs::field_id kShapes = 51;
constexpr uint32_t kRowGroup = 4096;
constexpr uint64_t kPerKind = 2 * kRowGroup;

std::string LineFrom(uint64_t row, uint64_t corners) {
  std::string line = "(";
  for (uint64_t at = 0; at != corners; ++at) {
    absl::StrAppend(&line, at == 0 ? "" : ", ", row + at, " ",
                    (row * 7 + at * at) % 1000);
  }
  return line + ")";
}

std::string Square(uint64_t row, uint64_t side) {
  const auto x = row % 300;
  return absl::StrCat("((", x, " 0, ", x + side, " 0, ", x + side, " ", side,
                      ", ", x, " ", side, ", ", x, " 0))");
}

std::string PointOf(uint64_t row) {
  return absl::StrCat("POINT(", row, " ", row * row % 1013, ")");
}

std::string TextOf(uint64_t row) {
  switch (row / kPerKind) {
    case 0:
      return PointOf(row);
    case 1:
      return row % 5 == 2 ? "" : PointOf(row);
    case 2:
      return row % 11 == 3 ? "POINT Z EMPTY"
                           : absl::StrCat("POINT Z(", row, " ", row % 17, " ",
                                          row % 5, ")");
    case 3:
      return row % 2 == 0 ? "POLYGON" + Square(row, 1 + row % 40)
                          : absl::StrCat("MULTIPOLYGON(", Square(row, 2), ", ",
                                         Square(row + 7, 3), ")");
    case 4:
      return "LINESTRING" + LineFrom(row % 700, 2 + row % 700 % 60);
    case 5:
      return row % 400 == 9
               ? absl::StrCat("GEOMETRYCOLLECTION(", PointOf(row),
                              ", LINESTRING", LineFrom(row, 3), ")")
               : "LINESTRING" + LineFrom(row, 2 + row % 9);
    case 6:
      return row % 3 == 0 ? "" : "POLYGON" + Square(row % 2, 5);
    case 7:
      return row % 1000 == 1 ? "MULTIPOINT(1 2, 3 4)" : PointOf(row);
    case 8:
      return "LINESTRING" + LineFrom(row, 3);
    case 9:
      return "MULTIPOINT" + LineFrom(row, 1 + row % 4);
    case 10:
      return absl::StrCat("MULTILINESTRING(", LineFrom(row, 2), ", ",
                          LineFrom(row, 4), ")");
    default:
      return "POLYGON" + Square(row, 1 + row % 1000);
  }
}

duckdb::Value ShapeOf(const std::string& text) {
  const auto type = duckdb::LogicalType::GEOMETRY();
  if (text.empty()) {
    return duckdb::Value{type};
  }
  duckdb::StringHeap heap;
  duckdb::ShapeError error;
  const auto parsed =
    duckdb::Geometry::FromText(duckdb::string_t::Unsafe(text), heap, error);
  EXPECT_TRUE(parsed) << text << " " << error.message;
  return duckdb::Value::GEO(parsed->shape.AsView(), type);
}

class GeometryReaderTest : public tests::column::ColumnReaderTest {
 protected:
  static constexpr uint64_t kRows = 12 * kPerKind;

  void SetUp() final {
    _expected.reserve(kRows);
    tests::column::WriteColumn(
      _dir, kShapes, duckdb::LogicalType::GEOMETRY(), kRows, kRowGroup,
      [&](uint64_t row) {
        return _expected.emplace_back(ShapeOf(TextOf(row)));
      });
  }

  void Expect(duckdb::Vector& out, std::span<const irs::doc_id_t> rows) {
    if (out.GetVectorType() == VectorType::FLAT_VECTOR) {
      duckdb::FlatVector::SetSize(out, rows.size());
    }
    ASSERT_EQ(rows.size(), out.size());
    for (size_t i = 0; i != rows.size(); ++i) {
      const auto& expected = _expected[rows[i]];
      const auto value = out.GetValue(i);
      ASSERT_TRUE(duckdb::Value::NotDistinctFrom(expected, value))
        << rows[i] << " " << expected.ToString() << " " << value.ToString();
    }
  }

  const tests::ScopedSetting _shredded{"geometry_minimum_shredding_size",
                                       duckdb::Value::BIGINT(0)};
  tests::IndexDir _dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> _expected;
};

TEST_F(GeometryReaderTest, RowsAddedGroupByGroupStayNumbersWhileTheyAreAlike) {
  const auto reader = tests::OpenColReader(_dir, "seg");
  const auto& column = *reader.Column(kShapes);
  ASSERT_TRUE(column.ShreddedGeometry());
  const auto taking = irs::TakingShredded({});
  std::mt19937 random{5};
  for (const uint32_t apart : {1, 3, 40, 600}) {
    for (const bool takes_shredded : {true, false}) {
      irs::ReadContext ctx{reader};
      auto scan = column.InitScan(ctx);
      ColumnReader::PointReader points{
        reader, column, false, takes_shredded ? taking : irs::ScanColumn{}};
      if (takes_shredded) {
        scan.column = taking;
      }
      ColumnReader::VectorScratch scratch{column.Type()};
      size_t numbers = 0;
      size_t batches = 0;
      for (uint64_t row = 0; row < kRows;) {
        auto& out = scratch.Reset();
        std::vector<irs::doc_id_t> rows;
        while (rows.size() != STANDARD_VECTOR_SIZE && row < kRows) {
          const auto at = rows.size();
          const auto end = std::min<uint64_t>(
            {column.RowGroupEnd(row), row + STANDARD_VECTOR_SIZE, kRows});
          const auto anchor = row;
          duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
          idx_t hits = 0;
          for (; row < end && rows.size() != STANDARD_VECTOR_SIZE;
               row += 1 + random() % apart) {
            rows.push_back(static_cast<irs::doc_id_t>(row));
            sel.set_index(hits++, row - anchor);
          }
          if (random() % 2 == 0) {
            points.FetchRows(std::span{rows}.subspan(at), out, at);
          } else {
            column.GatherScatter(scan, anchor, sel, hits, out, at);
          }
          row = std::max(row, std::min(end, kRows));
        }
        ++batches;
        numbers += out.GetVectorType() == VectorType::SHREDDED_VECTOR;
        ASSERT_NO_FATAL_FAILURE(Expect(out, rows));
      }
      if (!takes_shredded) {
        EXPECT_EQ(0, numbers);
      } else if (apart == 1) {
        EXPECT_GT(2 * numbers, batches);
      }
    }
  }
}

TEST_F(GeometryReaderTest, PickedRowsOfAWindowStayNumbers) {
  const auto reader = tests::OpenColReader(_dir, "seg");
  const auto& column = *reader.Column(kShapes);
  irs::ReadContext ctx{reader};
  auto scan = column.InitScan(ctx);
  ColumnReader::VectorScratch scratch{column.Type()};
  std::mt19937 random{6};
  for (uint64_t anchor = 0; anchor < kRows;) {
    const auto span =
      std::min<idx_t>(1 + random() % STANDARD_VECTOR_SIZE, kRows - anchor);
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    std::vector<irs::doc_id_t> rows;
    const auto apart = 1 + random() % 50;
    for (idx_t at = random() % span; at < span; at += 1 + random() % apart) {
      sel.set_index(rows.size(), at);
      rows.push_back(static_cast<irs::doc_id_t>(anchor + at));
    }
    auto& out = scratch.Reset();
    column.GatherDense(scan, anchor, sel, rows.size(), span, out);
    ASSERT_NO_FATAL_FAILURE(Expect(out, rows));
    anchor += span;
  }
}

using GeometryColumnTest = tests::column::ColumnReaderTest;

TEST_F(GeometryColumnTest, ZonesAndKindsOfOtherRowsAreRefused) {
  const tests::ScopedSetting shredded{"geometry_minimum_shredding_size",
                                      duckdb::Value::BIGINT(0)};
  const auto refuse = [](const char* error, auto corrupt) {
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    tests::column::WriteColumn(
      dir, kShapes, duckdb::LogicalType::GEOMETRY(), 2 * kRowGroup, kRowGroup,
      [&](uint64_t row) {
        return ShapeOf(row % 5 == 0 ? "MULTIPOINT(1 2, 3 4)" : PointOf(row));
      },
      "fseg");
    tests::column::OpenWithCorruptedFooter(dir, error, [&](auto& meta) {
      ASSERT_EQ(2, meta.row_groups.size());
      ASSERT_TRUE(meta.row_groups.back().kinds);
      ASSERT_FALSE(meta.row_groups.back().zones.empty());
      corrupt(meta.row_groups.back());
    });
  };
  constexpr auto* kZones = "zones of another row group";
  refuse(kZones, [](auto& rows) { rows.zones.clear(); });
  refuse(kZones, [](auto& rows) { ++rows.zones.front().row_count; });
  constexpr auto* kRange = "out of range";
  refuse(kRange, [](auto& rows) {
    rows.kinds->data.front().file_offset = uint64_t{1} << 40;
  });
  refuse(kRange, [](auto& rows) {
    rows.shredded->data.front().byte_size = uint64_t{1} << 40;
  });
}

TEST_F(GeometryColumnTest, SmallBatchesOfAnyFormFillTheirChunks) {
  const tests::ScopedSetting shredded{"geometry_minimum_shredding_size",
                                      duckdb::Value::BIGINT(0)};
  constexpr uint64_t kRows = 30000;
  constexpr uint32_t kInGroup = 10240;
  constexpr uint64_t kZone = 8192;
  const auto type = duckdb::LogicalType::GEOMETRY();
  std::mt19937 random{11};
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  {
    irs::ColWriter writer{dir.Tracker("seg")};
    auto& column =
      writer.OpenColumn(kShapes, type, {.row_group_size = kInGroup});
    while (expected.size() < kRows) {
      const auto deepest = 1 + expected.size() / (kRows / 5);
      const auto kind = random() % deepest;
      const idx_t count = 1 + random() % 90;
      duckdb::Vector batch{type, count};
      for (idx_t i = 0; i != count; ++i) {
        const auto row = expected.size();
        const auto text = [&] -> std::string {
          switch (random() % 7 == 0 ? 0 : kind) {
            case 0:
              return random() % 9 == 0 ? "" : PointOf(row);
            case 1:
              return "LINESTRING" + LineFrom(row, 2 + row % 5);
            case 2:
              return absl::StrCat("POINT M(", row, " 1 ", row % 9, ")");
            case 3:
              return "POLYGON" + Square(row, 1 + row % 40);
            default:
              return absl::StrCat("GEOMETRYCOLLECTION(", PointOf(row), ")");
          }
        }();
        batch.SetValue(i, expected.emplace_back(ShapeOf(text)));
      }
      duckdb::FlatVector::SetSize(batch, count);
      if (random() % 2 == 0) {
        irs::geo::ShredVector(batch, count);
      }
      column.Append(batch, count);
    }
    writer.Commit(0);
    dir.Seal("seg", *writer.TakeReader());
  }
  auto reader = tests::OpenColReader(dir, "seg");
  const auto& column = *reader.Column(kShapes);
  ASSERT_TRUE(column.ShreddedGeometry());
  for (uint64_t group = 0; group + kInGroup <= expected.size();
       group += kInGroup) {
    EXPECT_EQ(group + kZone, column.ZoneAt(group, {}).end);
    EXPECT_EQ(group + kInGroup, column.ZoneAt(group + kZone, {}).end);
  }
  const auto values = tests::column::ScanValues(column, reader.Ctx());
  ASSERT_EQ(expected.size(), values.size());
  for (size_t row = 0; row != values.size(); ++row) {
    ASSERT_TRUE(duckdb::Value::NotDistinctFrom(expected[row], values[row]))
      << row << " " << expected[row].ToString() << " "
      << values[row].ToString();
  }
}

TEST_F(GeometryReaderTest, OnlyAskedAxesAreRead) {
  const auto reader = tests::OpenColReader(_dir, "seg");
  const auto& column = *reader.Column(kShapes);
  const std::vector<irs::doc_id_t> rows{1, 2, 1000, 1001, 2000, 4095, 4096};
  for (const auto& [axes, texts] :
       std::vector<std::pair<GeometryAxes, std::vector<std::string>>>{
         {GeometryAxes::Of(0), {"POINT(1 0)", "POINT(2 0)"}},
         {GeometryAxes::Of(1), {"POINT(0 1)", "POINT(0 4)"}},
         {GeometryAxes::Of(duckdb::VertexType::XYZM),
          {"POINT(1 1)", "POINT(2 4)"}},
       }) {
    const auto wanted = irs::TakingShredded(irs::ScanColumn{axes});
    ColumnReader::PointReader points{reader, column, false, wanted};
    ColumnReader::VectorScratch scratch{column.Type()};
    auto& out = scratch.Reset();
    points.FetchRows(rows, out, 0);
    ASSERT_EQ(VectorType::SHREDDED_VECTOR, out.GetVectorType());
    for (size_t i = 0; i != texts.size(); ++i) {
      EXPECT_EQ(texts[i], out.GetValue(i).ToString());
    }

    irs::ReadContext ctx{reader};
    auto scan = column.InitScan(ctx);
    scan.column = wanted;
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    sel.set_index(0, 0);
    sel.set_index(1, 1);
    auto& gathered = scratch.Reset();
    column.GatherScatter(scan, 1, sel, 2, gathered, 0);
    for (size_t i = 0; i != texts.size(); ++i) {
      EXPECT_EQ(texts[i], gathered.GetValue(i).ToString());
    }
  }
}

}  // namespace
