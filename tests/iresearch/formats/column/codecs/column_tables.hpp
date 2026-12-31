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

#pragma once

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/codecs/column_checks.hpp"
#include "tests/iresearch/formats/column/reader_test_utils.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"

namespace tests::codecs {

struct Column {
  std::string name;
  LogicalType type;
  std::vector<Value> rows;
  irs::Compression compression = irs::Compression::Compact;
  uint32_t group = 10240;
};

using Table = std::vector<Column>;

inline irs::field_id IdOf(size_t column) { return column + 1; }

std::vector<Value> RowsOf(uint64_t rows, auto&& value_at) {
  std::vector<Value> values;
  values.reserve(rows);
  for (uint64_t row = 0; row != rows; ++row) {
    values.push_back(value_at(row));
  }
  return values;
}

using Opened = std::function<void(size_t column, irs::ColumnWriter& writer)>;

inline void WriteTable(const tests::IndexDir& dir, std::string_view name,
                       const Table& table, std::vector<uint64_t> starts = {},
                       const Opened& opened = {}) {
  irs::ColWriter w{dir.Tracker(name)};
  w.SetRowGroupStarts(std::move(starts));
  std::vector<irs::ColumnWriter*> writers;
  for (size_t i = 0; i != table.size(); ++i) {
    writers.push_back(&w.OpenColumn(IdOf(i), table[i].type,
                                    {.row_group_size = table[i].group,
                                     .compression = table[i].compression}));
    if (opened) {
      opened(i, *writers.back());
    }
  }
  for (size_t i = 0; i != table.size(); ++i) {
    AppendRows(*writers[i], table[i].type, table[i].rows);
  }
  w.Commit(0);
  dir.Seal(name, *w.TakeReader());
}

inline void CheckReads(const ColumnUnderTest& c) {
  ASSERT_EQ(c.Rows(), c.column.RowCount());
  ASSERT_NO_FATAL_FAILURE(CheckWholeScan(c));
  if (c.Type().IsNested()) {
    return;
  }
  irs::ColumnReader::PointReader points{c.reader, c.column};
  duckdb::Vector out{c.Type(), 1};
  for (uint64_t row = 0; row < c.Rows(); row += 311) {
    duckdb::FlatVector::ValidityMutable(out).Reset();
    ASSERT_EQ(!c.rows[row].IsNull(), points.FetchRow(row, out, 0))
      << "row " << row;
    if (!c.rows[row].IsNull()) {
      ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, 0, row));
    }
  }
}

inline void CheckTable(const irs::SegmentReader& reader, const Table& table,
                       bool every_read = false) {
  irs::ReadContext context{reader};
  for (size_t i = 0; i != table.size(); ++i) {
    SCOPED_TRACE(table[i].name);
    const auto* const column = reader.Column(IdOf(i));
    ASSERT_NE(nullptr, column);
    const ColumnUnderTest c{reader, context, *column, table[i].rows,
                            table[i].group};
    try {
      EXPECT_NO_FATAL_FAILURE(every_read ? CheckEveryRead(c) : CheckReads(c));
    } catch (const irs::SqlException& e) {
      ADD_FAILURE() << e.Message();
    }
  }
}

inline irs::WrittenSegment OpenSegment(
  const tests::IndexDir& dir, std::string_view name, uint64_t id, uint32_t docs,
  const std::vector<irs::doc_id_t>& deleted) {
  auto written =
    tests::MakeSegment(id, docs, docs, 0, tests::MakeCsReader(dir, name));
  if (!deleted.empty()) {
    irs::DocumentMaskBuilder mask;
    mask.AddSorted(deleted);
    written.deleted =
      std::make_shared<const irs::DocumentMask>(std::move(mask).Finish());
  }
  return written;
}

inline void CheckMerge(const tests::IndexDir& dir, const Table& expected,
                       std::span<const irs::SegmentView* const> segments,
                       size_t threads = 1) {
  const auto merged = tests::column::MergeColumns(
    dir, segments,
    [&](irs::field_id id) {
      return irs::ColumnOptions{.compression = expected[id - 1].compression};
    },
    expected.front().group, {}, threads);
  if (expected.front().rows.empty()) {
    ASSERT_FALSE(merged.segment);
    return;
  }
  ASSERT_TRUE(merged.segment);
  ASSERT_NO_FATAL_FAILURE(CheckTable(merged.segment->Reader(), expected));
}

inline void CheckMergedRows(const std::vector<Table>& tables,
                            const std::function<bool(uint64_t)>& is_deleted,
                            size_t threads = 1) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Table expected;
  for (const auto& column : tables.front()) {
    expected.push_back(
      {column.name, column.type, {}, column.compression, column.group});
  }
  std::vector<irs::WrittenSegment> written;
  for (const auto& table : tables) {
    const auto name = absl::StrCat("source", written.size());
    WriteTable(dir, name, table);
    const auto rows = table.front().rows.size();
    std::vector<irs::doc_id_t> deleted;
    for (uint64_t row = 0; row != rows; ++row) {
      if (is_deleted(row)) {
        deleted.push_back(row);
        continue;
      }
      for (size_t i = 0; i != expected.size(); ++i) {
        expected[i].rows.push_back(table[i].rows[row]);
      }
    }
    written.push_back(
      OpenSegment(dir, name, written.size() + 1000, rows, deleted));
  }
  std::vector<irs::SegmentView> views;
  views.reserve(written.size());
  std::vector<const irs::SegmentView*> segments;
  for (const auto& segment : written) {
    segments.push_back(&views.emplace_back(segment.View()));
  }
  ASSERT_NO_FATAL_FAILURE(CheckMerge(dir, expected, segments, threads));
}

}  // namespace tests::codecs
