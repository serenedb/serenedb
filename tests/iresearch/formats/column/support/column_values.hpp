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
#include <array>
#include <cstdint>
#include <functional>
#include "iresearch/utils/meta/enum_util.hpp"
#include "iresearch/utils/compression/type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/vector.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/patch.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment/meta.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/host.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace tests::column_values {

inline irs::CodecPolicy Forced(std::string_view codec) {
  return {.forced = duckdb::EnumFromString<duckdb::CompressionType>(codec)};
}

// Non-contiguous DocIds duck-type for gather.
struct Rows {
  std::vector<uint64_t> v;
  size_t size() const noexcept { return v.size(); }
  uint64_t operator[](size_t i) const noexcept { return v[i]; }
};

using ValueOf = std::function<duckdb::Value(uint64_t)>;

inline void WriteColumn(const tests::IndexDir& dir, irs::field_id id,
                        const duckdb::LogicalType& type, uint64_t rows,
                        uint32_t rg_size, const ValueOf& value_of,
                        irs::CodecPolicy policy = {}) {
  irs::ColWriter w{dir.Buffers(), dir.Tracker("seg"), irs::WriteTier::Flush,
                   std::move(policy)};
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

inline bool CrossesBlock(const irs::ColumnReader& col, uint64_t anchor,
                         uint64_t span) {
  for (size_t b = 1; b < col.DataBlocks().size(); ++b) {
    const auto first = col.DataBlockFirstRow(b);
    if (first > anchor && first < anchor + span) {
      return true;
    }
  }
  return false;
}

enum class GatherMode : uint8_t {
  Dense,
  Scatter,
  ScatterAppend,
  Mixed,
};

struct GatherStats {
  size_t windows = 0;
  size_t crossing = 0;
};

inline void CheckGathers(const irs::ColumnReader& col, irs::ReadContext& ctx,
                         const ValueOf& value_of, GatherMode mode,
                         uint32_t per_mille, GatherStats& stats) {
  const auto rows = col.RowCount();
  std::mt19937_64 rng{per_mille * 7 + static_cast<uint32_t>(mode)};
  constexpr std::array<uint64_t, 4> kSpans{STANDARD_VECTOR_SIZE, 1000, 37,
                                           3 * STANDARD_VECTOR_SIZE + 500};
  auto state = col.InitScan(ctx);
  auto out = std::make_unique<duckdb::Vector>(col.Type(), STANDARD_VECTOR_SIZE);
  std::vector<uint64_t> expected;
  auto verify = [&] {
    for (size_t i = 0; i < expected.size(); ++i) {
      const auto got = out->GetValue(i);
      const auto want = value_of(expected[i]);
      ASSERT_TRUE(duckdb::Value::NotDistinctFrom(got, want))
        << "row " << expected[i] << " got " << got.ToString() << " want "
        << want.ToString();
    }
    expected.clear();
  };
  for (uint64_t anchor = rng() % 64; anchor < rows;) {
    auto dense = mode == GatherMode::Dense;
    if (mode == GatherMode::Mixed) {
      dense = rng() % 2 == 0;
    }
    auto span =
      std::min(rows - anchor,
               kSpans[rng() % (dense ? kSpans.size() - 1 : kSpans.size())]);
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    duckdb::idx_t hits = 0;
    for (duckdb::idx_t i = 0; i < span && hits < STANDARD_VECTOR_SIZE; ++i) {
      if (rng() % 1000 < per_mille) {
        sel.set_index(hits++, i);
      }
    }
    if (hits == 0) {
      sel.set_index(hits++, span - 1);
    }
    span =
      std::min<uint64_t>(span, sel.get_index(hits - 1) + STANDARD_VECTOR_SIZE);
    ++stats.windows;
    stats.crossing += CrossesBlock(col, anchor, span);
    if (mode == GatherMode::ScatterAppend) {
      if (expected.size() + hits > STANDARD_VECTOR_SIZE) {
        verify();
        out =
          std::make_unique<duckdb::Vector>(col.Type(), STANDARD_VECTOR_SIZE);
      }
      col.GatherScatter(state, anchor, sel, hits, *out, expected.size());
    } else {
      expected.clear();
      out = std::make_unique<duckdb::Vector>(col.Type(), STANDARD_VECTOR_SIZE);
      if (dense) {
        col.GatherDense(state, anchor, sel, hits, span, *out);
      } else {
        col.GatherScatter(state, anchor, sel, hits, *out, 0);
      }
    }
    for (duckdb::idx_t i = 0; i < hits; ++i) {
      expected.push_back(anchor + sel.get_index(i));
    }
    if (mode != GatherMode::ScatterAppend) {
      verify();
    }
    anchor += span + rng() % 3000;
  }
  verify();
}

inline std::string RandomText(uint64_t seed, size_t len) {
  std::mt19937_64 rng{seed};
  std::string s(len, ' ');
  for (auto& c : s) {
    c = static_cast<char>('a' + rng() % 26);
  }
  return s;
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

inline void OpenWithCorruptedFooter(tests::Host& host, const char* error,
                                    auto corrupt) {
  constexpr irs::field_id kId = 1;
  constexpr duckdb::idx_t kRows = 100;
  tests::IndexDir dir{TestEnv::MemoryRoot(), host};
  {
    irs::ColWriter w{dir.Buffers(), dir.Tracker("fseg")};
    auto& cw = w.OpenColumn(kId, duckdb::LogicalType::BIGINT);
    duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(v);
    for (duckdb::idx_t i = 0; i < kRows; ++i) {
      data[i] = static_cast<int64_t>(i);
    }
    duckdb::FlatVector::SetSize(v, kRows);
    cw.Append(v, kRows);
    w.Commit(kRows);
    dir.Seal("fseg", *w.TakeReader());
  }
  OpenWithCorruptedFooter(dir, error, corrupt);
}

}  // namespace tests::column_values
