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
#include <memory>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/patch.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/index_meta.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/column_filter.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace tests::column {

class ColumnReaderTest : public ::testing::Test {
 private:
  const tests::ScopedSetting _forced{"force_compression"};
  const tests::ScopedSetting _shredding{"variant_minimum_shredding_size"};
  const tests::ScopedSetting _shapes{"geometry_minimum_shredding_size"};
};

// Non-contiguous DocIds duck-type for gather.
struct Rows {
  std::vector<uint64_t> v;
  size_t size() const noexcept { return v.size(); }
  uint64_t operator[](size_t i) const noexcept { return v[i]; }
};

using ValueOf = std::function<duckdb::Value(uint64_t)>;

inline void WriteColumn(const tests::IndexDir& dir, irs::field_id id,
                        const duckdb::LogicalType& type, uint64_t rows,
                        uint32_t rg_size, const ValueOf& value_of) {
  irs::ColWriter w{dir.Tracker("seg")};
  auto& cw = w.OpenColumn(id, type, {.row_group_size = rg_size});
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
    irs::tests::OpenColReader(dir, "fseg");
    ADD_FAILURE() << "a footer with " << error << " was accepted";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, ERRCODE_INDEX_CORRUPTED);
    EXPECT_NE(std::string_view{e.message()}.find(error), std::string_view::npos)
      << e.message();
  }
}

inline std::shared_ptr<const irs::ColumnPatch> MergePatch(
  const irs::ColumnPatch* base, const duckdb::LogicalType& type,
  const std::vector<uint64_t>& rows, const ValueOf& value_of) {
  duckdb::Vector values{type, rows.size()};
  for (size_t i = 0; i < rows.size(); ++i) {
    values.SetValue(i, value_of(rows[i]));
  }
  duckdb::FlatVector::SetSize(values, rows.size());
  return irs::ColumnPatch::Merge(base, type, rows, values);
}

inline void CheckPatchedFilter(const irs::ColumnReader& col, irs::ReadContext& ctx,
                        const ValueOf& value_of,
                        const tests::ColumnFilter& filter,
                        irs::NullCheckKind null_check,
                        const std::function<bool(const duckdb::Value&)>& keep) {
  const auto filter_state = filter.State();
  auto state = col.InitScan(ctx);
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  const auto rows = col.RowCount();
  for (uint64_t anchor = 0; anchor < rows; anchor += STANDARD_VECTOR_SIZE) {
    const auto span = std::min<uint64_t>(rows - anchor, STANDARD_VECTOR_SIZE);
    duckdb::Vector scratch{col.Type(), STANDARD_VECTOR_SIZE};
    duckdb::idx_t count = 0;
    for (duckdb::idx_t i = 0; i < span; ++i) {
      if (i % 3 != 1) {
        sel.set_index(count++, i);
      }
    }
    const auto approved = col.GatherFilter(state, anchor, span, sel, count,
                                           *filter_state, null_check, scratch);
    std::vector<uint64_t> want;
    for (duckdb::idx_t i = 0; i < span; ++i) {
      if (i % 3 != 1 && keep(value_of(anchor + i))) {
        want.push_back(i);
      }
    }
    ASSERT_EQ(approved, want.size()) << "span at " << anchor;
    for (duckdb::idx_t i = 0; i < approved; ++i) {
      ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
      ASSERT_TRUE(duckdb::Value::NotDistinctFrom(scratch.GetValue(want[i]),
                                                 value_of(anchor + want[i])))
        << "filtered row " << anchor + want[i];
    }
  }
}

}  // namespace tests::column
