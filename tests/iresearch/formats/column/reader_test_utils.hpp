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

#include <algorithm>
#include <cstdint>
#include <functional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/index_meta.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/merge/run.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index/merge/support/parallel_merge.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace tests::column {

class ColumnReaderTest : public ::testing::Test {
 private:
  const tests::ScopedSetting _shredding{"variant_minimum_shredding_size"};
};

// Non-contiguous DocIds duck-type for gather.
struct Rows {
  std::vector<uint64_t> v;
  size_t size() const noexcept { return v.size(); }
  uint64_t operator[](size_t i) const noexcept { return v[i]; }
};

using ValueOf = std::function<duckdb::Value(uint64_t)>;

inline void WriteColumn(
  const tests::IndexDir& dir, irs::field_id id, const duckdb::LogicalType& type,
  uint64_t rows, uint32_t rg_size, const ValueOf& value_of,
  irs::Compression compression = irs::Compression::Default) {
  irs::ColWriter w{dir.Tracker("seg")};
  auto& cw = w.OpenColumn(
    id, type, {.row_group_size = rg_size, .compression = compression});
  for (uint64_t pos = 0; pos < rows;) {
    const auto take = std::min<duckdb::idx_t>(rows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector v{type, STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t k = 0; k < take; ++k) {
      v.SetValue(k, value_of(pos + k));
    }
    duckdb::FlatVector::SetSize(v, take);
    cw.Append(v, take);
    pos += take;
  }
  w.Commit(0);
  dir.Seal("seg", *w.TakeReader());
}

inline irs::WrittenSegment MergeColumns(
  const tests::IndexDir& dir, std::span<const irs::SegmentView* const> segments,
  irs::ColumnOptionsProvider columns,
  uint32_t rg_size = duckdb::DEFAULT_ROW_GROUP_SIZE,
  const irs::MergeProgress& progress = {}, size_t threads = 1) {
  const auto options = tests::FieldOptions(std::move(columns), rg_size);
  auto doc_map = irs::MakeMergeDocMap(segments);
  const tests::merge::MergeSession session{threads};
  return irs::MergeSegments(session.Context(), dir.Directory(),
                            irs::NextSegmentId(dir.SegmentIds()), doc_map,
                            {.field_options = options.get()}, progress)
    .value_or(irs::WrittenSegment{});
}

inline void ExpectVariantValuesEqual(const std::vector<duckdb::Value>& expected,
                                     const std::vector<duckdb::Value>& actual) {
  ASSERT_EQ(expected.size(), actual.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(expected[i].IsNull(), actual[i].IsNull()) << "row=" << i;
    if (!expected[i].IsNull()) {
      EXPECT_EQ(expected[i].ToString(), actual[i].ToString()) << "row=" << i;
    }
  }
}

inline std::vector<duckdb::Value> ScanValues(const irs::ColumnReader& col,
                                             irs::ReadContext& ctx) {
  auto state = col.InitScan(ctx);
  std::vector<duckdb::Value> out;
  const auto total = col.RowCount();
  out.reserve(total);
  uint64_t pos = 0;
  while (pos < total) {
    const auto take =
      std::min<duckdb::idx_t>(total - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{col.Type(), STANDARD_VECTOR_SIZE};
    col.Scan(state, result, take);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      out.emplace_back(result.GetValue(k));
    }
    pos += take;
  }
  return out;
}

inline uint64_t ElementCount(const std::vector<duckdb::Value>& values) {
  uint64_t n = 0;
  for (const auto& v : values) {
    if (!v.IsNull()) {
      n += duckdb::ListValue::GetChildren(v).size();
    }
  }
  return n;
}

inline void OpenWithCorruptedFooter(tests::IndexDir& dir, const char* error,
                                    auto corrupt) {
  auto metas = dir.ReadMeta("fseg").columns;
  ASSERT_EQ(metas.size(), 1);
  corrupt(metas.front());
  dir.Seal("fseg", irs::SegmentMeta{.columns = std::move(metas)});
  try {
    tests::OpenColReader(dir, "fseg");
    ADD_FAILURE() << "a footer with " << error << " was accepted";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.Code(), ERRCODE_INDEX_CORRUPTED);
    EXPECT_NE(std::string_view{e.Message()}.find(error), std::string_view::npos)
      << e.Message();
  }
}

}  // namespace tests::column
