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
#include <absl/hash/hash.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstring>
#include <functional>
#include <latch>
#include <limits>
#include <numeric>
#include <random>
#include <set>
#include <span>
#include <string_view>
#include <thread>
#include <vector>

#include "iresearch/formats/column/codecs/numeric/layout.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/geometry_reader.hpp"
#include "iresearch/formats/column/hot_reader.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/patch.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/variant_reader.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/formats/norm/column_reader.hpp"
#include "iresearch/formats/norm/column_writer.hpp"
#include "iresearch/formats/norm/reader_impl.hpp"
#include "iresearch/formats/norm/segment_reader.hpp"
#include "iresearch/formats/norm/segment_writer.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/merge/item.hpp"
#include "iresearch/index/merge/memory.hpp"
#include "iresearch/index/merge/order.hpp"
#include "iresearch/index/merge/run.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "tests/iresearch/formats/column/column_filter.hpp"
#include "tests/iresearch/formats/column/reader_test_utils.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/hook_file_system.hpp"
#include "tests/iresearch/index/merge/support/parallel_merge.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/scripted_file_system.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/test_functions.hpp"

namespace {

using tests::column::CheckPatchedFilter;
using tests::column::ColumnReaderTest;
using tests::column::ElementCount;
using tests::column::ExpectVariantValuesEqual;
using tests::column::MergePatch;
using tests::column::OpenWithCorruptedFooter;
using tests::column::Rows;
using tests::column::ScanValues;
using tests::column::ValueOf;
using tests::column::WriteColumn;

using enum duckdb::CompressionType;

class ColumnValuesTest : public ColumnReaderTest {
 private:
  const tests::ScopedSetting _disabled{"disabled_compression_methods"};
};

irs::ColumnWriter* gVariantColumn = nullptr;

std::vector<duckdb::Value>* gVariantValues = nullptr;

void SinkVariant(duckdb::DataChunk& args, duckdb::ExpressionState&,
                 duckdb::Vector& result) {
  args.Flatten();
  gVariantColumn->Append(args.data[0], args.size());
  if (gVariantValues) {
    for (duckdb::idx_t k = 0; k < args.size(); ++k) {
      gVariantValues->emplace_back(args.GetValue(0, k));
    }
  }
  result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  duckdb::ConstantVector::GetData<bool>(result)[0] = true;
}

void RegisterSinkVariant(duckdb::BuiltinFunctions& loader) {
  duckdb::ScalarFunction sink{"sink_variant",
                              {duckdb::LogicalType::VARIANT()},
                              duckdb::LogicalType::BOOLEAN,
                              SinkVariant};
  sink.SetVolatile();
  loader.AddFunction(std::move(sink));
}

SDB_TEST_FUNCTIONS kSinkVariant{"sink variant", &RegisterSinkVariant};

void AppendVariantViaSql(irs::ColumnWriter& cw, const std::string& sql,
                         std::vector<duckdb::Value>* values = nullptr) {
  duckdb::Connection con;
  auto threads = con.Query("SET threads = 1");
  ASSERT_FALSE(threads->HasError()) << threads->GetError();
  gVariantColumn = &cw;
  gVariantValues = values;
  auto result =
    con.Query(absl::StrCat("SELECT sink_variant(v) FROM (", sql, ") s(v)"));
  gVariantColumn = nullptr;
  gVariantValues = nullptr;
  ASSERT_FALSE(result->HasError()) << result->GetError();
}

void WriteVariantViaSql(const tests::IndexDir& dir, std::string_view segment,
                        irs::field_id id, const std::string& sql,
                        uint32_t rg_size,
                        std::vector<duckdb::Value>& expected) {
  irs::ColWriter w{dir.Tracker(segment), irs::WriteTier::Merge};
  auto& cw = w.OpenColumn(id, duckdb::LogicalType::VARIANT(),
                          {.row_group_size = rg_size});
  AppendVariantViaSql(cw, sql, &expected);
  w.Commit(0);
  dir.Seal(segment, *w.TakeReader());
}

void SetShreddingSize(int64_t value) {
  duckdb::Connection con;
  auto r =
    con.Query("SET variant_minimum_shredding_size = " + std::to_string(value));
  ASSERT_FALSE(r->HasError()) << r->GetError();
}

// Contiguous scan of a whole VARIANT column into Values.
std::vector<duckdb::Value> ScanVariantAll(const irs::ColumnReader& col,
                                          irs::ReadContext& ctx) {
  auto state = col.InitScan(ctx);
  std::vector<duckdb::Value> out;
  const auto total = col.RowCount();
  out.reserve(total);
  uint64_t pos = 0;
  while (pos < total) {
    const auto take =
      std::min<duckdb::idx_t>(total - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{duckdb::LogicalType::VARIANT(), STANDARD_VECTOR_SIZE};
    col.Scan(state, result, take);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      out.emplace_back(result.GetValue(k));
    }
    pos += take;
  }
  return out;
}

void WriteViaSql(const tests::IndexDir& dir, std::string_view segment,
                 irs::field_id id, const duckdb::LogicalType& type,
                 const std::string& sql, uint32_t rg_size,
                 std::vector<duckdb::Value>& expected,
                 irs::ColumnWriterOptions options = {}) {
  irs::ColWriter w{dir.Tracker(segment), options.codec_params.tier};
  options.row_group_size = rg_size;
  auto& cw = w.OpenColumn(id, type, options);
  duckdb::Connection con;
  auto result = con.Query(sql);
  ASSERT_FALSE(result->HasError()) << result->GetError();
  while (auto chunk = result->Fetch()) {
    if (chunk->size() == 0) {
      continue;
    }
    ASSERT_EQ(chunk->data[0].GetType(), type);
    cw.Append(chunk->data[0], chunk->size());
    for (duckdb::idx_t k = 0; k < chunk->size(); ++k) {
      expected.emplace_back(chunk->GetValue(0, k));
    }
  }
  w.Commit(0);
  dir.Seal(segment, *w.TakeReader());
}

void WriteSparseViaSql(const tests::IndexDir& dir, std::string_view segment,
                       irs::field_id id, const duckdb::LogicalType& type,
                       const std::string& sql, uint32_t rg_size, uint64_t gap,
                       std::vector<duckdb::Value>& expected) {
  irs::ColWriter w{dir.Tracker(segment)};
  auto& cw = w.OpenColumn(id, type, {.row_group_size = rg_size});
  duckdb::Connection con;
  auto result = con.Query(sql);
  ASSERT_FALSE(result->HasError()) << result->GetError();
  uint64_t chunks = 0;
  while (auto chunk = result->Fetch()) {
    if (chunk->size() == 0) {
      continue;
    }
    ASSERT_EQ(chunk->data[0].GetType(), type);
    if (chunks++ % 3 == 0) {
      expected.resize(expected.size() + gap, duckdb::Value{type});
    }
    cw.Append(expected.size(), chunk->data[0], chunk->size());
    for (duckdb::idx_t k = 0; k < chunk->size(); ++k) {
      expected.emplace_back(chunk->GetValue(0, k));
    }
  }
  w.Commit(0);
  dir.Seal(segment, *w.TakeReader());
}

void ExpectGathered(const irs::ColumnReader& col, irs::ReadContext& ctx,
                    const std::vector<duckdb::Value>& expected,
                    const Rows& rows, bool whole_output) {
  auto state = col.InitScan(ctx);
  duckdb::Vector result{col.Type(), STANDARD_VECTOR_SIZE};
  irs::column_internal::GatherRows(col, state, rows, result, 0, whole_output);
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto& want = expected[rows[i]];
    const auto got = result.GetValue(i);
    EXPECT_EQ(want.IsNull(), got.IsNull()) << "row " << rows[i];
    if (!want.IsNull()) {
      EXPECT_EQ(want.ToString(), got.ToString()) << "row " << rows[i];
    }
  }
}

TEST_F(ColumnValuesTest, RepeatedMapsAreStoredOnce) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "mseg", 40, type,
              "SELECT CASE WHEN i % 11 = 0 THEN NULL WHEN i % 17 = 0 THEN "
              "map([], [])::MAP(VARCHAR, VARCHAR) ELSE MAP {'service': 'svc-' "
              "|| (i // 997 % 7), 'host': 'h-' || (i % 13), 'env': 'prod'} END "
              "FROM range(20000) t(i)",
              4096, expected);
  ASSERT_EQ(expected.size(), 20000u);

  irs::SegmentReader r = tests::OpenColReader(dir, "mseg");
  const auto* col = r.Column(40);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 20000u);
  ASSERT_NE(col->Child(), nullptr);
  EXPECT_LT(col->Child()->RowCount() * 10, ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 2, 11, 17, 4095, 4096, 4097, 9000, 13000, 19999}},
                 false);
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{8200, 8201, 8205, 8250, 8300, 9000, 10000}}, true);
  ExpectGathered(*col, r.Ctx(), expected, Rows{{8200, 8201, 8206, 8210, 8230}},
                 true);
}

TEST_F(ColumnValuesTest, RepeatedListsGatherAndSkip) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "lseg", 41, type,
              "SELECT CASE WHEN i % 9 = 0 THEN NULL ELSE ['a' || (i % 5), 'b' "
              "|| (i % 3), repeat('x', (i % 4) * 20)] END FROM range(12000) "
              "t(i)",
              1024, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "lseg");
  const auto* col = r.Column(41);
  ASSERT_NE(col, nullptr);
  EXPECT_LT(col->Child()->RowCount() * 10, ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  Rows sparse;
  for (uint64_t g = 3; g < 12000; g += 97) {
    sparse.v.push_back(g);
  }
  ExpectGathered(*col, r.Ctx(), expected, sparse, false);
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{5000, 5001, 5002, 5003, 5100, 6000, 7000}}, true);
  ExpectGathered(*col, r.Ctx(), expected, Rows{{5000, 5001, 5004, 5010, 5020}},
                 true);
}

TEST_F(ColumnValuesTest, OneRepeatedListAmongUniqueListsScans) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "lseg", 41, type,
              "SELECT CASE WHEN i % 2 = 0 THEN [] ELSE ['value-' || i, 'tail-' "
              "|| (i * 7)] END FROM range(40000) t(i)",
              40000, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "lseg");
  const auto* col = r.Column(41);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  Rows sparse;
  for (uint64_t g = 1; g < 40000; g += 61) {
    sparse.v.push_back(g);
  }
  ExpectGathered(*col, r.Ctx(), expected, sparse, false);
}

TEST_F(ColumnValuesTest, RepeatedNestedLists) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT));
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "nseg", 42, type,
              "SELECT CASE WHEN i % 13 = 0 THEN NULL ELSE [[i % 3, i % 2], "
              "[i % 4], []] END FROM range(9000) t(i)",
              2048, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "nseg");
  const auto* col = r.Column(42);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{1, 2, 13, 2047, 2048, 2049, 4500, 8999}}, false);
}

TEST_F(ColumnValuesTest, UniqueNestedListsKeepEveryRow) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT));
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "unseg", 47, type,
              "SELECT CASE WHEN i % 11 = 0 THEN NULL ELSE [[i, i * 7], [], "
              "[i % 5]] END FROM range(12000) t(i)",
              4096, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "unseg");
  const auto* col = r.Column(47);
  ASSERT_NE(col, nullptr);
  EXPECT_EQ(col->Child()->RowCount(), ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 11, 4095, 4096, 8191, 11999}}, false);
}

TEST_F(ColumnValuesTest, NestedListsKeepEqualComparingIntervalsApart) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::LIST(duckdb::LogicalType::INTERVAL));
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "iseg", 61, type,
              "SELECT CASE i % 3 WHEN 0 THEN [[INTERVAL '1 month']] WHEN 1 "
              "THEN [[INTERVAL '30 days']] ELSE [[INTERVAL '720 hours']] END "
              "FROM range(300) t(i)",
              4096, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "iseg");
  const auto* col = r.Column(61);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnValuesTest, ListsInsideStructs) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)},
     {"attrs", duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                        duckdb::LogicalType::VARCHAR)}});
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "sseg", 48, type,
              "SELECT CASE WHEN i % 17 = 0 THEN NULL ELSE {'tags': CASE WHEN "
              "i % 9 = 0 THEN NULL WHEN i < 10000 THEN ['t' || (i % 5), 'x'] "
              "ELSE ['u' || i] END, 'attrs': map_from_entries(list_transform("
              "range(3), lambda k: {'key': 'a' || k, 'value': CASE WHEN i < "
              "10000 THEN 'v' || ((i // 50) % 7) ELSE 'w' || i || k END}))} "
              "END FROM range(20000) t(i)",
              4096, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "sseg");
  const auto* col = r.Column(48);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 20000u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 9, 17, 4095, 4096, 9999, 10000, 19999}}, false);
}

TEST_F(ColumnValuesTest, RepeatedMapsWithDistinctStatistics) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::INTEGER);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "hseg", 49, type,
              "SELECT CASE WHEN i % 17 = 0 THEN NULL ELSE map_from_entries("
              "list_transform(range(4), lambda k: {'key': 'k' || k, 'value': "
              "((i // 25) % 40)::INTEGER})) END FROM range(20000) t(i)",
              4096, expected, {.distinct = irs::DistinctStats::Exact});
  irs::SegmentReader r = tests::OpenColReader(dir, "hseg");
  const auto* col = r.Column(49);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 20000u);
  EXPECT_LT(col->Child()->RowCount() * 10, ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 24, 25, 4095, 4096, 12287, 12288, 19999}}, false);
  const auto* distinct = col->Distinct();
  ASSERT_NE(distinct, nullptr);
  EXPECT_GE(distinct->GetCount(), 20u);
  EXPECT_LE(distinct->GetCount(), 80u);
}

TEST_F(ColumnValuesTest, SparseRepeatedMapsPadNulls) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteSparseViaSql(dir, "pseg", 50, type,
                    "SELECT CASE WHEN i % 29 = 0 THEN NULL ELSE "
                    "map_from_entries(list_transform(range(3), lambda k: "
                    "{'key': 'a' || k, 'value': 'v' || ((i // 40) % 6) || k}))"
                    " END FROM range(12000) t(i)",
                    4096, 1500, expected);
  ASSERT_GT(expected.size(), 12000u);
  irs::SegmentReader r = tests::OpenColReader(dir, "pseg");
  const auto* col = r.Column(50);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), expected.size());
  EXPECT_LT(col->Child()->RowCount() * 10, ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1499, 1500, 4095, 4096, 7643, 7644, 8191, 8192, 9143,
                       9144, 12287, 12288, expected.size() - 1}},
                 false);
}

TEST_F(ColumnValuesTest, RewrittenRepeatedListsKeepTheirValues) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> source;
  WriteViaSql(dir, "rsrc", 51, type,
              "SELECT CASE WHEN i % 23 = 0 THEN NULL WHEN i % 31 = 0 THEN "
              "map([], [])::MAP(VARCHAR, VARCHAR) ELSE map_from_entries("
              "list_transform(range(3), lambda k: {'key': 'attr.' || k, "
              "'value': 'v' || ((i // 7) % 50) || '-' || k})) END "
              "FROM range(30000) t(i)",
              8192, source);
  irs::SegmentReader src = tests::OpenColReader(dir, "rsrc");
  const auto* col = src.Column(51);
  ASSERT_NE(col, nullptr);
  for (const bool sliced : {false, true}) {
    SCOPED_TRACE(sliced ? "every other row" : "every row");
    const std::string segment = sliced ? "rdst_sliced" : "rdst";
    std::vector<duckdb::Value> expected;
    {
      irs::ColWriter w{dir.Tracker(segment)};
      auto& cw = w.OpenColumn(52, type, {.row_group_size = 8192});
      auto state = col->InitScan(src.Ctx());
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      uint64_t pos = 0;
      while (pos < col->RowCount()) {
        const auto take =
          std::min<uint64_t>(col->RowCount() - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector batch{type, STANDARD_VECTOR_SIZE};
        col->Scan(state, batch, take);
        if (!sliced) {
          cw.Append(batch, take);
          expected.insert(expected.end(), source.begin() + pos,
                          source.begin() + pos + take);
        } else {
          duckdb::idx_t kept = 0;
          for (duckdb::idx_t k = 0; k < take; k += 2) {
            sel.set_index(kept++, k);
            expected.emplace_back(source[pos + k]);
          }
          const duckdb::Vector selected{batch, sel, kept};
          cw.Append(selected, kept);
        }
        pos += take;
      }
      w.Commit(0);
      dir.Seal(segment, *w.TakeReader());
    }
    irs::SegmentReader r = tests::OpenColReader(dir, segment);
    const auto* out = r.Column(52);
    ASSERT_NE(out, nullptr);
    ASSERT_EQ(out->RowCount(), expected.size());
    EXPECT_LT(out->Child()->RowCount() * 10, ElementCount(expected));
    ExpectVariantValuesEqual(expected, ScanValues(*out, r.Ctx()));
    ExpectGathered(*out, r.Ctx(), expected,
                   Rows{{0, 1, 22, 23, 8191, 8192, expected.size() - 1}},
                   false);
  }
}

TEST_F(ColumnValuesTest, RewrittenStructsKeepTheirListFieldsDeduplicated) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"id", duckdb::LogicalType::BIGINT},
     {"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)},
     {"attrs", duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                        duckdb::LogicalType::VARCHAR)}});
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> source;
  WriteViaSql(dir, "ssrc", 51, type,
              "SELECT CASE WHEN i % 23 = 0 THEN NULL ELSE {'id': i, 'tags': "
              "CASE WHEN i % 29 = 0 THEN NULL WHEN i % 31 = 0 THEN "
              "[]::VARCHAR[] ELSE ['tag.' || (i % 40), 'env.' || (i % 3)] "
              "END, 'attrs': map_from_entries(list_transform(range(3), lambda "
              "k: {'key': 'attr.' || k, 'value': 'v' || ((i // 7) % 50) || "
              "'-' || k}))} END FROM range(30000) t(i)",
              8192, source);
  const auto tag_count = [](const std::vector<duckdb::Value>& values) {
    std::vector<duckdb::Value> tags;
    for (const auto& v : values) {
      if (!v.IsNull()) {
        tags.emplace_back(duckdb::StructValue::GetChildren(v)[1]);
      }
    }
    return ElementCount(tags);
  };
  irs::SegmentReader src = tests::OpenColReader(dir, "ssrc");
  const auto* col = src.Column(51);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->StructFieldCount(), 3u);
  EXPECT_LT(col->StructField(1).Child()->RowCount() * 10, tag_count(source));
  for (const bool sliced : {false, true}) {
    SCOPED_TRACE(sliced ? "every other row" : "every row");
    const std::string segment = sliced ? "sdst_sliced" : "sdst";
    std::vector<duckdb::Value> expected;
    {
      irs::ColWriter w{dir.Tracker(segment)};
      auto& cw = w.OpenColumn(52, type, {.row_group_size = 8192});
      auto state = col->InitScan(src.Ctx());
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      uint64_t pos = 0;
      while (pos < col->RowCount()) {
        const auto take =
          std::min<uint64_t>(col->RowCount() - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector batch{type, STANDARD_VECTOR_SIZE};
        col->Scan(state, batch, take);
        if (!sliced) {
          cw.Append(batch, take);
          expected.insert(expected.end(), source.begin() + pos,
                          source.begin() + pos + take);
        } else {
          duckdb::idx_t kept = 0;
          for (duckdb::idx_t k = 0; k < take; k += 2) {
            sel.set_index(kept++, k);
            expected.emplace_back(source[pos + k]);
          }
          const duckdb::Vector selected{batch, sel, kept};
          cw.Append(selected, kept);
        }
        pos += take;
      }
      w.Commit(0);
      dir.Seal(segment, *w.TakeReader());
    }
    irs::SegmentReader r = tests::OpenColReader(dir, segment);
    const auto* out = r.Column(52);
    ASSERT_NE(out, nullptr);
    ASSERT_EQ(out->RowCount(), expected.size());
    ASSERT_EQ(out->StructFieldCount(), 3u);
    EXPECT_LT(out->StructField(1).Child()->RowCount() * 10,
              tag_count(expected));
    ExpectVariantValuesEqual(expected, ScanValues(*out, r.Ctx()));
    ExpectGathered(*out, r.Ctx(), expected,
                   Rows{{0, 1, 22, 23, 8191, 8192, expected.size() - 1}},
                   false);
  }
}

TEST_F(ColumnValuesTest, RepeatedListsStayDeduplicatedAcrossSplitAppends) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteSparseViaSql(dir, "split", 51, type,
                    "SELECT CASE WHEN i % 17 = 0 THEN NULL ELSE ['tag.' || (i "
                    "% 3), 'env'] END FROM range(40000) t(i)",
                    8192, 1, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "split");
  const auto* col = r.Column(51);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), expected.size());
  EXPECT_LT(col->Child()->RowCount() * 10, ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnValuesTest,
       RewrittenListsKeepTheirValuesAcrossReaderDictionaries) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> source;
  WriteViaSql(dir, "lsrc", 51, type,
              "SELECT CASE WHEN i % 29 = 0 THEN NULL ELSE ['loc' || (i // 4), "
              "'z'] END FROM range(40000) t(i)",
              8192, source);
  irs::SegmentReader src = tests::OpenColReader(dir, "lsrc");
  const auto* col = src.Column(51);
  ASSERT_NE(col, nullptr);
  struct Arm {
    bool reusable;
    bool read_ahead;
    std::string segment;
  };
  for (const auto& arm :
       {Arm{false, true, "plain"}, Arm{true, true, "reusable"},
        Arm{true, false, "reusable_exact"}}) {
    SCOPED_TRACE(arm.segment);
    {
      irs::ColWriter w{dir.Tracker(arm.segment)};
      auto& cw = w.OpenColumn(52, type, {.row_group_size = 8192});
      auto ctx = std::make_shared<irs::ReadContext>(src);
      ctx->SetMergeRead(arm.reusable);
      ctx->SetReadAhead(arm.read_ahead);
      auto state = col->InitScan(std::move(ctx));
      uint64_t pos = 0;
      while (pos < col->RowCount()) {
        const auto take =
          std::min<uint64_t>(col->RowCount() - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector batch{type, STANDARD_VECTOR_SIZE};
        col->Scan(state, batch, take);
        cw.Append(batch, take);
        pos += take;
      }
      w.Commit(0);
      dir.Seal(arm.segment, *w.TakeReader());
    }
    irs::SegmentReader r = tests::OpenColReader(dir, arm.segment);
    const auto* out = r.Column(52);
    ASSERT_NE(out, nullptr);
    ASSERT_EQ(out->RowCount(), source.size());
    ExpectVariantValuesEqual(source, ScanValues(*out, r.Ctx()));
  }
}

TEST_F(ColumnValuesTest, UncompressedListElementsKeepTheirValuesAcrossScans) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    dir, "lseg", 41, type,
    "SELECT ['first-' || l || repeat('x', 40), 'second-' || l || repeat('y', "
    "40)] FROM (SELECT 100 * (i // 1024) + i % 100 AS l FROM range(6144) t(i))",
    1024, expected, {.compression = COMPRESSION_UNCOMPRESSED});
  irs::SegmentReader r = tests::OpenColReader(dir, "lseg");
  const auto* col = r.Column(41);
  ASSERT_NE(col, nullptr);
  EXPECT_LT(col->Child()->RowCount() * 10, ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnValuesTest, RowGroupsWithoutListElementsWriteNoLz4Segment) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "lseg", 41, type,
              "SELECT CASE WHEN i % 3 = 0 THEN NULL WHEN i < 2048 THEN [] ELSE "
              "['tag-' || (i % 7), 'value-' || i] END FROM range(3072) t(i)",
              1024, expected, {.compression = COMPRESSION_LZ4});
  irs::SegmentReader r = tests::OpenColReader(dir, "lseg");
  const auto* col = r.Column(41);
  ASSERT_NE(col, nullptr);
  const auto* elements = col->Child();
  ASSERT_NE(elements, nullptr);
  ASSERT_FALSE(elements->DataBlocks().empty());
  for (const auto& block : elements->DataBlocks()) {
    EXPECT_EQ(block.codec->type, COMPRESSION_LZ4);
    EXPECT_NE(block.tuple_count, 0);
  }
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 1023, 1024, 2047, 2048, 2049, 3071}}, false);
}

TEST_F(ColumnValuesTest,
       UncompressedNestedListElementsKeepTheirValuesAcrossRereads) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR));
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    dir, "nseg", 42, type,
    "SELECT [['v-' || (CASE WHEN o < 500 THEN o ELSE (o - 500) * 7 % 500 END) "
    "|| repeat('p', 40)], ['u-' || o || repeat('q', 40)]] FROM (SELECT CASE "
    "WHEN i < 1000 THEN i WHEN i % 2 = 0 THEN i // 2 % 50 ELSE 500 + i // 2 % "
    "50 END AS o FROM range(8192) t(i))",
    8192, expected, {.compression = COMPRESSION_UNCOMPRESSED});
  irs::SegmentReader r = tests::OpenColReader(dir, "nseg");
  const auto* col = r.Column(42);
  ASSERT_NE(col, nullptr);
  EXPECT_LT(col->Child()->RowCount() * 4, ElementCount(expected));
  irs::ReadContext ctx{r};
  ctx.SetReadAhead(false);
  ExpectVariantValuesEqual(expected, ScanValues(*col, ctx));
}

TEST_F(ColumnValuesTest, SparseListsInsideStructsPadNulls) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)}});
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteSparseViaSql(
    dir, "sps", 51, type,
    "SELECT CASE WHEN i % 31 = 0 THEN NULL ELSE {'tags': CASE "
    "WHEN i % 11 = 0 THEN NULL WHEN i < 6000 THEN ['t' || (i "
    "% 4), 'x'] ELSE ['u' || i] END} END FROM range(12000) t(i)",
    4096, 1500, expected);
  ASSERT_GT(expected.size(), 12000u);
  irs::SegmentReader r = tests::OpenColReader(dir, "sps");
  const auto* col = r.Column(51);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), expected.size());
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1499, 1500, 4095, 4096, 7643, 7644, 8191, 8192, 9143,
                       9144, 12287, 12288, expected.size() - 1}},
                 false);
}

TEST_F(ColumnValuesTest, LongListsInsideStructs) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)}});
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "lls", 52, type,
              "SELECT {'tags': CASE WHEN i < 4096 THEN CASE WHEN i % 50 = 0 "
              "THEN list_transform(range(2500), lambda k: 'e' || k) ELSE ['r' "
              "|| (i % 3)] END WHEN i % 7 = 0 THEN list_transform(range(2100 + "
              "i % 5), lambda k: 'u' || i || '-' || k) ELSE ['s' || i] END} "
              "FROM range(8192) t(i)",
              4096, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "lls");
  const auto* col = r.Column(52);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 8192u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(
    *col, r.Ctx(), expected,
    Rows{{0, 1, 50, 51, 2050, 4095, 4096, 4102, 4103, 6146, 8189, 8191}},
    false);
}

TEST_F(ColumnValuesTest, UniqueListsKeepEveryRow) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "useg", 43, type,
              "SELECT CASE WHEN i % 7 = 0 THEN NULL ELSE ['u' || i, 'v' || (i "
              "* 31)] END FROM range(10000) t(i)",
              4096, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "useg");
  const auto* col = r.Column(43);
  ASSERT_NE(col, nullptr);
  EXPECT_EQ(col->Child()->RowCount(), ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected, Rows{{1, 7, 8, 4096, 9999}}, false);
}

TEST_F(ColumnValuesTest, UniqueListRowGroupsStoreTheirCodesAsSteps) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "sseg", 62, type,
              "SELECT CASE WHEN i % 7 = 0 THEN NULL WHEN i = 11 THEN "
              "[]::VARCHAR[] ELSE ['u' || i, 'v' || (i * 31)] END FROM "
              "range(10000) t(i)",
              4096, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "sseg");
  const auto* col = r.Column(62);
  ASSERT_NE(col, nullptr);
  ASSERT_FALSE(col->DataBlocks().empty());
  for (const auto& block : col->DataBlocks()) {
    EXPECT_EQ(block.codec->type, COMPRESSION_COL_DELTA);
  }
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 7, 11, 12, 4095, 4096, 4097, 8191, 9999}}, false);
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{3000, 3001, 3002, 3010, 5000, 5001}}, true);
}

TEST_F(ColumnValuesTest, ListRowGroupsOfRunsRunLengthEncodeTheirCodes) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "sseg", 62, type,
              "SELECT CASE WHEN i % 500 = 0 THEN NULL WHEN i // 37 = 11 THEN "
              "[]::VARCHAR[] ELSE ['u' || (i // 37), 'v' || ((i // 37) * 31)] "
              "END FROM range(10000) t(i)",
              4096, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "sseg");
  const auto* col = r.Column(62);
  ASSERT_NE(col, nullptr);
  ASSERT_FALSE(col->DataBlocks().empty());
  for (const auto& block : col->DataBlocks()) {
    EXPECT_EQ(block.codec->type, COMPRESSION_RLE);
  }
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 36, 37, 407, 444, 4095, 4096, 4097, 8191, 9999}},
                 false);
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{3000, 3001, 3002, 3010, 5000, 5001}}, true);
}

TEST_F(ColumnValuesTest, ListCodesStayConsecutiveOnceDedupTurnsOff) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  irs::ListIngest ingest{type, /*borrow=*/false};
  duckdb::Connection con;
  auto result = con.Query(
    "SELECT CASE WHEN i % 7 = 0 THEN NULL WHEN i % 13 = 0 THEN "
    "[]::VARCHAR[] ELSE ['u' || i, 'v' || (i * 31)] END FROM range(8192) "
    "t(i)");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  while (auto chunk = result->Fetch()) {
    ingest.Add(chunk->data[0], 0, chunk->size());
  }
  const auto parts = ingest.Take();
  const auto& codes = parts.codes;
  ASSERT_EQ(codes.size(), 8192u);
  for (size_t i = STANDARD_VECTOR_SIZE + 1; i < codes.size(); ++i) {
    ASSERT_EQ(codes[i], codes[i - 1] + 1) << "row " << i;
  }
}

TEST_F(ColumnValuesTest, RepeatedListsAreStoredOnceHoweverTheirRowsArrive) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  duckdb::Connection con;
  auto result = con.Query(
    "SELECT CASE WHEN i % 17 = 0 THEN NULL WHEN i < 4096 THEN ['u' || i] "
    "ELSE ['r' || (i % 5), 'x'] END FROM range(65536) t(i) ORDER BY i");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  std::vector<std::unique_ptr<duckdb::DataChunk>> chunks;
  while (auto chunk = result->Fetch()) {
    chunks.push_back(std::move(chunk));
  }
  for (const duckdb::idx_t piece : {1, 3, 700, 2045, 2047, 2048}) {
    for (const bool borrow : {false, true}) {
      SCOPED_TRACE(absl::StrCat("pieces of ", piece, " rows, borrow ", borrow));
      irs::ListIngest ingest{type, borrow};
      for (const auto& chunk : chunks) {
        for (duckdb::idx_t off = 0; off < chunk->size(); off += piece) {
          ingest.Add(chunk->data[0], off, std::min(piece, chunk->size() - off));
        }
      }
      const auto parts = ingest.Take();
      EXPECT_EQ(parts.codes.size(), 65536u);
      EXPECT_LT(parts.elem_count, 40000u);
    }
  }
}

TEST_F(ColumnValuesTest, RowsKeepTheirListsInRunsAndBetweenOthers) {
  const duckdb::LogicalType text = duckdb::LogicalType::VARCHAR;
  const auto type = duckdb::LogicalType::LIST(text);
  const duckdb::Value word{"a text that is longer than twelve bytes"};
  constexpr duckdb::idx_t kLongest = STANDARD_VECTOR_SIZE + 1;
  constexpr duckdb::idx_t kShortElements = 3;
  const std::vector<duckdb::Value> entries = {
    duckdb::Value::LIST(text, {duckdb::Value{"a"}, word}),
    duckdb::Value::LIST(text, {word}),
    duckdb::Value{type},
    duckdb::Value::LIST(
      text, std::vector<duckdb::Value>(kLongest, duckdb::Value{"x"})),
    duckdb::Value::LIST(text, {}),
    duckdb::Value::LIST(text, {duckdb::Value{"a"}, word}),
  };
  constexpr duckdb::idx_t kOrder[] = {0, 0, 1, 0, 2, 0, 5, 3, 3,
                                      0, 3, 4, 4, 1, 2, 2, 5};
  const auto dictionary =
    duckdb::DictionaryVector::CreateReusableDictionary(type, entries.size());
  for (duckdb::idx_t i = 0; i < entries.size(); ++i) {
    dictionary->data.SetValue(i, entries[i]);
  }
  for (const duckdb::idx_t run : {1, 3, 70}) {
    const auto rows = std::size(kOrder) * run;
    duckdb::SelectionVector sel{rows};
    duckdb::Vector flat{type, rows};
    duckdb::FlatVector::SetSize(flat, rows);
    std::vector<duckdb::Value> expected;
    for (duckdb::idx_t row = 0; row < rows; ++row) {
      sel.set_index(row, kOrder[row / run]);
      expected.push_back(entries[kOrder[row / run]]);
      flat.SetValue(row, expected.back());
    }
    duckdb::Vector named{type, nullptr, 0};
    named.Dictionary(dictionary, sel, rows);
    duckdb::Vector unnamed{dictionary->data, sel, rows};
    for (const auto* vector : {&flat, &named, &unnamed}) {
      for (const duckdb::idx_t piece : {1, 64, 511, 512, 513, 2048}) {
        SCOPED_TRACE(absl::StrCat("runs of ", run, ", pieces of ", piece,
                                  vector == &flat    ? ", flat"
                                  : vector == &named ? ", named dictionary"
                                                     : ", dictionary"));
        irs::ListIngest ingest{type, /*borrow=*/false};
        for (duckdb::idx_t off = 0; off < rows; off += piece) {
          ingest.Add(*vector, off, std::min(piece, rows - off));
        }
        const auto parts = ingest.Take();
        std::vector<duckdb::Value> elements;
        for (const auto& chunk : parts.elems) {
          for (duckdb::idx_t i = 0; i < chunk.count; ++i) {
            elements.push_back(chunk.data.GetValue(i));
          }
        }
        ASSERT_EQ(parts.codes.size(), rows);
        ASSERT_EQ(elements.size(), parts.elem_count);
        EXPECT_EQ(parts.elem_count % kLongest, kShortElements);
        if (vector == &named) {
          EXPECT_EQ(parts.elem_count, kLongest + kShortElements);
        }
        std::vector<duckdb::Value> found;
        for (duckdb::idx_t row = 0; row < rows; ++row) {
          if (expected[row].IsNull()) {
            found.emplace_back(type);
            continue;
          }
          const auto code = parts.codes[row];
          ASSERT_LT(code, parts.ends.size());
          found.push_back(duckdb::Value::LIST(
            text, {elements.begin() + (code == 0 ? 0 : parts.ends[code - 1]),
                   elements.begin() + parts.ends[code]}));
        }
        ExpectVariantValuesEqual(expected, found);
      }
    }
  }
}

TEST_F(ColumnValuesTest, ConstantListsAreStoredOnceBesideOthers) {
  const duckdb::LogicalType number = duckdb::LogicalType::BIGINT;
  const auto type = duckdb::LogicalType::LIST(number);
  const auto list = [&](int64_t value) {
    return duckdb::Value::LIST(
      number, {duckdb::Value::BIGINT(value), duckdb::Value::BIGINT(2)});
  };
  constexpr duckdb::idx_t kRows = 3000;
  duckdb::Vector different{type, kRows};
  duckdb::FlatVector::SetSize(different, kRows);
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    different.SetValue(i, list(static_cast<int64_t>(i)));
  }
  irs::ListIngest ingest{type, /*borrow=*/false};
  std::vector<duckdb::Value> expected;
  for (const bool is_constant : {true, false, true, true, true, true, true}) {
    for (const auto& value : {list(1), duckdb::Value{type}}) {
      if (is_constant) {
        ingest.Add(duckdb::Vector{value, duckdb::count_t{kRows}}, 0, kRows);
        expected.resize(expected.size() + kRows, value);
      } else {
        ingest.Add(different, 0, kRows);
        for (duckdb::idx_t i = 0; i < kRows; ++i) {
          expected.push_back(list(static_cast<int64_t>(i)));
        }
      }
    }
  }
  const auto parts = ingest.Take();
  std::vector<duckdb::Value> elements;
  for (const auto& chunk : parts.elems) {
    for (duckdb::idx_t i = 0; i < chunk.count; ++i) {
      elements.push_back(chunk.data.GetValue(i));
    }
  }
  ASSERT_EQ(parts.codes.size(), expected.size());
  for (size_t row = 0; row < expected.size(); ++row) {
    if (expected[row].IsNull()) {
      continue;
    }
    const auto code = parts.codes[row];
    ASSERT_LT(code, parts.ends.size());
    const auto end = parts.ends[code];
    ASSERT_EQ(elements[end - 2],
              duckdb::ListValue::GetChildren(expected[row])[0])
      << row;
  }
}

TEST_F(ColumnValuesTest, RepeatedListRowGroupsKeepTheirCodes) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "kseg", 63, type,
              "SELECT CASE WHEN i < 4096 THEN ['u' || i] ELSE ['r' || (i % 5)] "
              "END FROM range(8192) t(i)",
              4096, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "kseg");
  const auto* col = r.Column(63);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->DataBlocks().size(), 2u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected, Rows{{0, 4095, 4096, 4097, 8191}},
                 false);
}

void WriteCorruptedLists(const tests::IndexDir& dir, std::string_view segment,
                         irs::field_id id, const duckdb::LogicalType& type,
                         const std::string& sql, uint32_t rg_size,
                         std::span<const uint64_t> stored, size_t word,
                         uint64_t value) {
  std::vector<duckdb::Value> expected;
  {
    duckdb::Connection con;
    ASSERT_FALSE(
      con.Query("SET force_compression = 'uncompressed'")->HasError());
    WriteViaSql(dir, segment, id, type, sql, rg_size, expected);
    con.Query("SET force_compression = 'auto'");
  }
  const auto file = irs::FileName(segment, irs::kColFile);
  const auto whole = dir.ReadWhole(file);
  std::string bytes{reinterpret_cast<const char*>(whole.data()), whole.size()};
  std::string needle(stored.size() * sizeof(uint64_t), '\0');
  std::memcpy(needle.data(), stored.data(), needle.size());
  const auto at = bytes.find(needle);
  ASSERT_NE(at, std::string::npos);
  std::memcpy(bytes.data() + at + word * sizeof(uint64_t), &value,
              sizeof(value));
  auto out = dir.Create(file);
  out->WriteData(reinterpret_cast<const irs::byte_type*>(bytes.data()),
                 bytes.size());
  out->Close();
}

void ScanCorruptedLists(std::string_view segment,
                        std::span<const uint64_t> stored, size_t word,
                        uint64_t value, std::string_view error,
                        duckdb::idx_t count = STANDARD_VECTOR_SIZE,
                        duckdb::idx_t offset = 0) {
  constexpr irs::field_id kId = 71;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  ASSERT_NO_FATAL_FAILURE(WriteCorruptedLists(
    dir, segment, kId, duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
    "SELECT ['r' || (i % 5), 'x'] FROM range(4096) t(i)", 4096, stored, word,
    value));
  irs::SegmentReader r = tests::OpenColReader(dir, segment);
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  auto state = col->InitScan(r.Ctx());
  duckdb::Vector result{col->Type(), STANDARD_VECTOR_SIZE};
  col->Skip(state, offset);
  try {
    col->Scan(state, result, count);
    ADD_FAILURE() << "the scan accepted a corrupted list";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.Code(), ERRCODE_INDEX_CORRUPTED) << e.what();
    EXPECT_EQ(e.Message(), error);
  }
}

TEST_F(ColumnValuesTest, CorruptedListCodesAreRejected) {
  constexpr uint64_t kCodes[] = {0, 1, 2, 3, 4, 0, 1, 2, 3, 4};
  ScanCorruptedLists("cseg", kCodes, 7, 1000,
                     "Corrupted list segment: code out of range");
}

TEST_F(ColumnValuesTest, ConsecutiveListCodesPastTheEndsAreRejected) {
  constexpr uint64_t kCodes[] = {0, 1, 2, 3, 4, 0, 1, 2, 3, 4};
  ScanCorruptedLists("rseg", kCodes, 5, 5,
                     "Corrupted list segment: code out of range", 6);
}

TEST_F(ColumnValuesTest, ListCodeAtTheLimitIsRejected) {
  constexpr uint64_t kCodes[] = {0, 1, 2, 3, 4, 0, 1, 2, 3, 4};
  ScanCorruptedLists("lseg", kCodes, 0, UINT64_MAX,
                     "Corrupted list segment: code out of range", 1);
}

TEST_F(ColumnValuesTest, CorruptedListEndsAreRejected) {
  constexpr uint64_t kEnds[] = {2, 4, 6, 8, 10};
  ScanCorruptedLists("eseg", kEnds, 2, 1,
                     "Corrupted list segment: ends out of order");
}

TEST_F(ColumnValuesTest, ListEndsPastTheElementsAreRejected) {
  constexpr uint64_t kEnds[] = {2, 4, 6, 8, 10};
  ScanCorruptedLists("pseg", kEnds, 4, 1000,
                     "Corrupted list segment: end out of range");
}

enum class ListRead : uint8_t {
  Scan,
  GatherRuns,
  GatherFarApart,
};

void ReadCorruptedDistinctLists(std::string_view segment,
                                std::span<const uint64_t> stored, size_t word,
                                uint64_t value, ListRead read,
                                std::string_view error) {
  constexpr irs::field_id kId = 71;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  ASSERT_NO_FATAL_FAILURE(WriteCorruptedLists(
    dir, segment, kId, duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER),
    "SELECT range(i * 80, i * 80 + 80)::INTEGER[] FROM range(8192) t(i)", 8192,
    stored, word, value));
  irs::SegmentReader r = tests::OpenColReader(dir, segment);
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  auto state = col->InitScan(r.Ctx());
  const duckdb::idx_t run = read == ListRead::GatherRuns ? 100 : 1;
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  for (duckdb::idx_t i = 0; i < 10 * run; ++i) {
    sel.set_index(i, i / run * 600 + i % run);
  }
  duckdb::Vector result{col->Type(), STANDARD_VECTOR_SIZE};
  try {
    if (read == ListRead::Scan) {
      col->Scan(state, result, STANDARD_VECTOR_SIZE);
    } else {
      col->GatherScatter(state, 0, sel, 10 * run, result, 0);
    }
    ADD_FAILURE() << "the read accepted corrupted list ends";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.Code(), ERRCODE_INDEX_CORRUPTED) << e.what();
    EXPECT_EQ(e.Message(), error);
  }
}

TEST_F(ColumnValuesTest, GatheredListEndsOutOfOrderAreRejected) {
  constexpr uint64_t kEnds[] = {47920, 48000, 48080, 48160, 48240};
  for (const auto read : {ListRead::GatherRuns, ListRead::GatherFarApart}) {
    for (const uint64_t end : {uint64_t{1}, uint64_t{1} << 36}) {
      ReadCorruptedDistinctLists("gseg", kEnds, 2, end, read,
                                 "Corrupted list segment: ends out of order");
    }
  }
}

TEST_F(ColumnValuesTest, GatheredListCodePastTheEndsIsRejected) {
  constexpr uint64_t kCodes[] = {5398, 5399, 5400, 5401, 5402};
  ReadCorruptedDistinctLists("kseg", kCodes, 2, uint64_t{1} << 36,
                             ListRead::GatherFarApart,
                             "Corrupted list segment: code out of range");
}

TEST_F(ColumnValuesTest, GatheredListEndPastTheElementsIsRejected) {
  constexpr uint64_t kLastEnds[] = {655040, 655120, 655200, 655280, 655360};
  ReadCorruptedDistinctLists("hseg", kLastEnds, 4, uint64_t{1} << 36,
                             ListRead::GatherRuns,
                             "Corrupted list segment: end out of range");
  constexpr uint64_t kReadEnds[] = {431920, 432000, 432080, 432160, 432240};
  ReadCorruptedDistinctLists("hseg", kReadEnds, 2, uint64_t{1} << 36,
                             ListRead::GatherFarApart,
                             "Corrupted list segment: end out of range");
}

TEST_F(ColumnValuesTest, ScannedDistinctListEndsOutOfOrderAreRejected) {
  constexpr uint64_t kEnds[] = {47920, 48000, 48080, 48160, 48240};
  ReadCorruptedDistinctLists("dseg", kEnds, 2, 1, ListRead::Scan,
                             "Corrupted list segment: ends out of order");
}

TEST_F(ColumnValuesTest, ScannedDistinctListEndPastTheElementsIsRejected) {
  constexpr uint64_t kEnds[] = {163520, 163600, 163680, 163760, 163840};
  ReadCorruptedDistinctLists("oseg", kEnds, 4, uint64_t{1} << 36,
                             ListRead::Scan,
                             "Corrupted list segment: end out of range");
}

TEST_F(ColumnValuesTest, ListEndingBeforeItsStartIsRejected) {
  constexpr uint64_t kEnds[] = {2, 4, 6, 8, 10};
  ScanCorruptedLists("sseg", kEnds, 2, 1,
                     "Corrupted list segment: end out of range", 1, 2);
}

TEST_F(ColumnValuesTest, ListFooterWithoutEndsIsRejected) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "fseg", 1,
              duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER),
              "SELECT [1, 2]", 4096, expected);
  OpenWithCorruptedFooter(dir,
                          "Corrupted list segment: expected elements and ends",
                          [](irs::ColumnMeta& meta) {
                            ASSERT_EQ(meta.children.size(), 2);
                            meta.children.pop_back();
                          });
}

TEST_F(ColumnValuesTest, ListsTurningRepetitiveAreDeduplicatedAgain) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    dir, "aseg", 64, type,
    "SELECT CASE WHEN i % 17 = 0 THEN NULL WHEN i < 4096 THEN ['u' || "
    "i] ELSE ['r' || (i % 5), 'x'] END FROM range(65536) t(i) ORDER BY i",
    32768, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "aseg");
  const auto* col = r.Column(64);
  ASSERT_NE(col, nullptr);
  EXPECT_LT(col->Child()->RowCount(), 40000u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 4095, 4096, 4097, 9000, 40000, 65535}}, false);
}

TEST_F(ColumnValuesTest, StructListsTurningRepetitiveAreDeduplicatedAgain) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)}});
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "bseg", 65, type,
              "SELECT {'tags': CASE WHEN i % 17 = 0 THEN NULL WHEN i < 4096 "
              "THEN ['u' || i] ELSE ['r' || (i % 5), 'x'] END} FROM "
              "range(32768) t(i)",
              32768, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "bseg");
  const auto* col = r.Column(65);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 4095, 4096, 4097, 9000, 20000, 32767}}, false);
}

TEST_F(ColumnValuesTest, RepeatedWideMapsAcrossRowGroups) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "wseg", 44, type,
              "SELECT CASE WHEN i % 101 = 0 THEN NULL WHEN i % 13 = 0 THEN "
              "map([], [])::MAP(VARCHAR, VARCHAR) ELSE map_from_entries("
              "list_transform(range(8), lambda k: {'key': 'attribute.' || k, "
              "'value': 'v' || ((i // 37) % 300) || '-' || k})) END "
              "FROM range(30000) t(i)",
              12288, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "wseg");
  const auto* col = r.Column(44);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 30000u);
  EXPECT_LT(col->Child()->RowCount(), ElementCount(expected) / 10);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 36, 37, 12287, 12288, 29999}}, false);
}

TEST_F(ColumnValuesTest, ListsLongerThanAVector) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    dir, "lseg", 45, type,
    "SELECT CASE WHEN i % 9 = 0 THEN list_transform(range(3000 + i "
    "% 5), lambda k: 'e' || k) WHEN i % 9 = 1 THEN NULL ELSE ['a' || (i "
    "% 4), 'b'] END FROM range(20000) t(i)",
    8192, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "lseg");
  const auto* col = r.Column(45);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected, Rows{{0, 1, 2, 9, 8191, 19998}},
                 false);
}

TEST_F(ColumnValuesTest, EmptyMapsOnly) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "eseg", 46, type,
              "SELECT CASE WHEN i % 5 = 0 THEN NULL ELSE map([], "
              "[])::MAP(VARCHAR, VARCHAR) END FROM range(10000) t(i)",
              4096, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "eseg");
  const auto* col = r.Column(46);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 10000u);
  EXPECT_EQ(col->Child()->RowCount(), 0u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected, Rows{{0, 1, 4095, 4096, 9999}},
                 false);
}

// VARIANT, shredding disabled: many unshredded row groups round-trip.
TEST_F(ColumnValuesTest, VariantRoundTripUnshredded) {
  SetShreddingSize(-1);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(dir, "vseg", /*id=*/30,
                     "SELECT i::VARIANT FROM range(200) t(i)", /*rg_size=*/64,
                     expected);
  ASSERT_EQ(expected.size(), 200u);

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(30);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->Type().id(), duckdb::LogicalTypeId::VARIANT);
  ASSERT_EQ(col->RowCount(), 200u);
  ExpectVariantValuesEqual(expected, ScanVariantAll(*col, r.Ctx()));
}

void TextChoices(const irs::ColumnReader& col, irs::ReadContext& ctx,
                 std::vector<std::string>& choices) {
  if (col.Type().InternalType() == duckdb::PhysicalType::VARCHAR) {
    for (size_t block = 0; block != col.DataBlocks().size(); ++block) {
      const auto segment = col.OpenSegment(block, ctx);
      auto info = segment->function.get_segment_info(*segment);
      choices.push_back(absl::StrCat(
        duckdb::CompressionTypeToString(col.DataBlocks()[block].codec->type),
        " level ", info["level"], " sorted ", info["sorted"]));
    }
  }
  col.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    TextChoices(sub.column, ctx, choices);
  });
}

TEST_F(ColumnValuesTest,
       VariantRowGroupsRepeatTheirStringChoiceUntilTheTextGrows) {
  constexpr irs::field_id kId = 31;
  constexpr uint32_t kRowGroup = 16384;
  SetShreddingSize(-1);
  {
    duckdb::Connection con;
    auto set = con.Query("SET disabled_compression_methods = 'fsst,dict_fsst'");
    ASSERT_FALSE(set->HasError()) << set->GetError();
  }
  const std::string clustered =
    "repeat(md5(((hash(i) % 4000) // 4)::VARCHAR), 6) || '/' || "
    "((hash(i) % 4000) % 4)";
  const std::string tenants = "'tenant-' || ((i * 7919) % 3000) || '/item'";
  const auto choices = [&](const std::string& first, const std::string& then,
                           uint64_t groups) {
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::vector<duckdb::Value> expected;
    WriteVariantViaSql(
      dir, "vtune", kId,
      absl::StrCat("SELECT (CASE WHEN i < ", kRowGroup, " THEN ", first,
                   " ELSE ", then, " END)::VARIANT FROM range(",
                   groups * kRowGroup, ") t(i)"),
      kRowGroup, expected);
    EXPECT_EQ(expected.size(), groups * kRowGroup);
    irs::SegmentReader r = tests::OpenColReader(dir, "vtune");
    const auto* col = r.Column(kId);
    EXPECT_NE(col, nullptr);
    ExpectVariantValuesEqual(expected, ScanVariantAll(*col, r.Ctx()));
    std::vector<std::string> found;
    TextChoices(*col, r.Ctx(), found);
    return found;
  };
  const auto clustered_alone = choices(clustered, clustered, 1);
  const auto tenants_alone = choices(tenants, tenants, 1);
  ASSERT_EQ(clustered_alone.size(), 1u)
    << ::testing::PrintToString(clustered_alone);
  ASSERT_EQ(tenants_alone.size(), 1u)
    << ::testing::PrintToString(tenants_alone);
  ASSERT_NE(clustered_alone, tenants_alone);
  EXPECT_EQ(choices(tenants, clustered, 4),
            (std::vector{tenants_alone[0], clustered_alone[0],
                         clustered_alone[0], clustered_alone[0]}));
  EXPECT_EQ(choices(clustered, tenants, 4), std::vector(4, clustered_alone[0]));
}

TEST_F(ColumnValuesTest, VariantRowGroupsOfOneShapeShredOnOneType) {
  SetShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::ColWriter w{dir.Tracker("vshape"), irs::WriteTier::Merge};
  auto& cw = w.OpenColumn(/*id=*/36, duckdb::LogicalType::VARIANT(),
                          {.row_group_size = 256});
  AppendVariantViaSql(
    cw,
    "SELECT {'f': i, 'e': 'e' || i, 'd': i % 7, 'c': 'c' || (i % 13), "
    "'b': i * 3, 'a': 'a' || i}::VARIANT FROM range(8192) t(i)");
  const auto& rgs = cw.Meta().row_groups;
  ASSERT_GT(rgs.size(), 16u);
  for (const auto& rg : rgs) {
    ASSERT_TRUE(rg.shredded);
    EXPECT_EQ(rg.shredded->type, rgs.front().shredded->type)
      << rg.shredded->type.ToString();
  }
  w.Commit(0);
}

// VARIANT, shredding forced on: shredded row groups reconstruct via unshred.
TEST_F(ColumnValuesTest, VariantRoundTripShredded) {
  SetShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(dir, "vseg", /*id=*/31,
                     "SELECT {'a': i, 'b': ('v' || i)}::VARIANT "
                     "FROM range(500) t(i)",
                     /*rg_size=*/256, expected);
  ASSERT_EQ(expected.size(), 500u);

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(31);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 500u);
  ExpectVariantValuesEqual(expected, ScanVariantAll(*col, r.Ctx()));
}

TEST_F(ColumnValuesTest, SubColumnsOfAVariantAreVisitedRowGroupByRowGroup) {
  constexpr irs::field_id kId = 34;
  constexpr uint32_t kRowGroup = 256;
  constexpr uint64_t kRows = 600;
  SetShreddingSize(kRowGroup);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(dir, "vseg", kId,
                     absl::StrCat("SELECT md5(i::VARCHAR)::VARIANT FROM range(",
                                  kRows, ") t(i)"),
                     kRowGroup, expected);
  ASSERT_EQ(expected.size(), kRows);

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->Validity(), nullptr);
  ASSERT_TRUE(col->DataBlocks().empty());
  std::vector<std::string> sub_columns;
  col->VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    sub_columns.emplace_back(absl::StrCat(sub.index, "@", sub.first_row));
  });
  EXPECT_EQ((std::vector<std::string>{"1@0", "2@0", "1@256", "2@256", "1@512"}),
            sub_columns);
}

// VARIANT with NULL rows + leftover (mixed types) under shredding: exercises
// Partial/Full row groups and the VARIANT-level null mask.
TEST_F(ColumnValuesTest, VariantNullAndLeftover) {
  SetShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(dir, "vseg", /*id=*/32,
                     "SELECT CASE WHEN i % 3 = 0 THEN NULL "
                     "WHEN i % 7 = 0 THEN ('str_' || i)::VARIANT "
                     "ELSE i::VARIANT END FROM range(500) t(i)",
                     /*rg_size=*/128, expected);
  ASSERT_EQ(expected.size(), 500u);
  ASSERT_TRUE(expected[0].IsNull());

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(32);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanVariantAll(*col, r.Ctx()));
}

// Sparse Gather of a VARIANT column across row-group boundaries, with shredding
// on.
TEST_F(ColumnValuesTest, VariantGatherSparse) {
  SetShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(
    dir, "vseg", /*id=*/33,
    "SELECT CASE WHEN i % 5 = 0 THEN NULL "
    "ELSE {'a': (i * 0.5)::DOUBLE, 'b': 'v' || i}::VARIANT END "
    "FROM range(600) t(i)",
    /*rg_size=*/128, expected);
  ASSERT_EQ(expected.size(), 600u);

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(33);
  ASSERT_NE(col, nullptr);

  Rows rows{{0, 1, 2, 130, 131, 256, 257, 258, 400, 599}};
  auto state = col->InitScan(r.Ctx());
  duckdb::Vector result{duckdb::LogicalType::VARIANT(), STANDARD_VECTOR_SIZE};
  irs::column_internal::GatherRows(*col, state, rows, result, /*out_offset=*/0);
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto g = rows[i];
    const auto got = result.GetValue(i);
    EXPECT_EQ(got.IsNull(), expected[g].IsNull()) << "gathered row " << g;
    if (!expected[g].IsNull()) {
      EXPECT_EQ(got.ToString(), expected[g].ToString()) << "gathered row " << g;
    }
  }
}

size_t PinnedSegments(const irs::ColumnReader::ScanState& s) {
  auto n = s.segments.size();
  for (const auto& child : s.child_states) {
    n += PinnedSegments(child);
  }
  if (s.row_groups) {
    for (const auto& rg : s.row_groups->rgs) {
      for (const auto* state :
           {rg.unshredded.get(), rg.shredded.get(), rg.leaf.get()}) {
        if (state) {
          n += PinnedSegments(*state);
        }
      }
    }
  }
  return n;
}

TEST_F(ColumnValuesTest, VariantGathersReleaseBlocks) {
  SetShreddingSize(-1);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(dir, "vseg", /*id=*/35,
                     "SELECT (SELECT string_agg(md5((i * 8 + j)::VARCHAR), '') "
                     "FROM range(8) u(j))::VARIANT FROM range(20000) t(i)",
                     /*rg_size=*/8192, expected);
  ASSERT_EQ(expected.size(), 20000u);

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(35);
  ASSERT_NE(col, nullptr);

  auto state = col->InitScan(r.Ctx());
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  sel.set_index(0, 0);
  constexpr uint64_t kRowGroup = 8192;
  size_t first = 0;
  for (uint64_t row = 0; row < expected.size(); row += 97) {
    duckdb::Vector out{duckdb::LogicalType::VARIANT(), STANDARD_VECTOR_SIZE};
    col->GatherScatter(state, row, sel, 1, out, 0);
    ASSERT_EQ(out.GetValue(0).ToString(), expected[row].ToString())
      << "row=" << row;
    const auto pinned = PinnedSegments(state);
    if (row == 0) {
      first = pinned;
    }
    if (row % kRowGroup >= 97) {
      EXPECT_LE(pinned, first + 1) << "row=" << row;
    }
  }
}

TEST_F(ColumnValuesTest, VariantGatherDenseThenAppend) {
  SetShreddingSize(-1);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(dir, "vseg", 36,
                     "SELECT ('v' || i)::VARIANT FROM range(4000) t(i)", 1024,
                     expected);
  ASSERT_EQ(expected.size(), 4000u);

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(36);
  ASSERT_NE(col, nullptr);

  auto state = col->InitScan(r.Ctx());
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  for (duckdb::idx_t i = 0; i < 100; ++i) {
    sel.set_index(i, i * 3);
  }
  duckdb::Vector dense{duckdb::LogicalType::VARIANT(), STANDARD_VECTOR_SIZE};
  col->GatherDense(state, 1000, sel, 100, 298, dense);
  for (duckdb::idx_t i = 0; i < 100; ++i) {
    ASSERT_EQ(dense.GetValue(i).ToString(), expected[1000 + i * 3].ToString())
      << "i=" << i;
  }

  duckdb::Vector out{duckdb::LogicalType::VARIANT(), STANDARD_VECTOR_SIZE};
  col->GatherScatter(state, 2000, sel, 50, out, 0);
  col->GatherScatter(state, 3000, sel, 50, out, 50);
  for (duckdb::idx_t i = 0; i < 50; ++i) {
    ASSERT_EQ(out.GetValue(i).ToString(), expected[2000 + i * 3].ToString())
      << "i=" << i;
    ASSERT_EQ(out.GetValue(50 + i).ToString(),
              expected[3000 + i * 3].ToString())
      << "i=" << i;
  }
}

// VARIANT pushdown extract (correctness path): reconstruct the full VARIANT via
// Gather, then VariantExtract(path) + cast. This is the logic the cutover's
// MaterializeExtractNode will use (the shredded fast-path is a later opt).
std::vector<duckdb::Value> ExtractVariantPath(
  const irs::ColumnReader& col, irs::ReadContext& ctx,
  duckdb::ClientContext& dctx, std::span<const std::string_view> path,
  const duckdb::LogicalType& scan_type) {
  auto state = col.InitScan(ctx);
  std::vector<duckdb::VariantPathComponent> components;
  components.reserve(path.size());
  for (const auto& f : path) {
    components.emplace_back(std::string{f});
  }
  std::vector<duckdb::Value> out;
  const auto total = col.RowCount();
  out.reserve(total);
  uint64_t pos = 0;
  while (pos < total) {
    const auto take =
      std::min<duckdb::idx_t>(total - pos, STANDARD_VECTOR_SIZE);
    Rows ids;
    ids.v.reserve(take);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      ids.v.push_back(pos + k);
    }
    duckdb::Vector variant{duckdb::LogicalType::VARIANT(),
                           STANDARD_VECTOR_SIZE};
    irs::column_internal::GatherRows(col, state, ids, variant, 0);
    duckdb::Vector extracted{duckdb::LogicalType::VARIANT(),
                             STANDARD_VECTOR_SIZE};
    duckdb::VariantUtils::VariantExtract(variant, components, extracted, take);
    duckdb::Vector* result = &extracted;
    duckdb::Vector casted{scan_type, STANDARD_VECTOR_SIZE};
    if (scan_type.id() != duckdb::LogicalTypeId::VARIANT) {
      duckdb::VectorOperations::Cast(dctx, extracted, casted, take);
      result = &casted;
    }
    for (duckdb::idx_t k = 0; k < take; ++k) {
      out.emplace_back(result->GetValue(k));
    }
    pos += take;
  }
  return out;
}

TEST_F(ColumnValuesTest, VariantExtractPath) {
  SetShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const std::string obj = "{'a': (i * 0.5)::DOUBLE, 'b': 'v' || i}::VARIANT";
  std::vector<duckdb::Value> ignored;
  WriteVariantViaSql(dir, "vseg", /*id=*/34,
                     "SELECT " + obj + " FROM range(500) t(i)",
                     /*rg_size=*/128, ignored);

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(34);
  ASSERT_NE(col, nullptr);

  duckdb::Connection con;
  auto qr = con.Query("SELECT (" + obj + ").a::DOUBLE FROM range(500) t(i)");
  ASSERT_FALSE(qr->HasError()) << qr->GetError();
  std::vector<duckdb::Value> expected;
  while (auto chunk = qr->Fetch()) {
    for (duckdb::idx_t k = 0; k < chunk->size(); ++k) {
      expected.emplace_back(chunk->GetValue(0, k));
    }
  }

  const std::vector<std::string_view> path{"a"};
  const auto actual = ExtractVariantPath(*col, r.Ctx(), *con.context, path,
                                         duckdb::LogicalType::DOUBLE);
  ExpectVariantValuesEqual(expected, actual);
}

// Mixed shredding: a threshold between the full row groups and the short
// tail leaves the tail unshredded. The shredded-leaf fast path must still
// serve the shredded row groups while the tail reconstructs, driven the same
// way the connector materializer drives it.
TEST_F(ColumnValuesTest, VariantExtractPathMixedShredding) {
  SetShreddingSize(120);  // rgs: 128,128,128,116 -> tail unshredded
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const std::string obj = "{'a': (i * 0.5)::DOUBLE, 'b': 'v' || i}::VARIANT";
  std::vector<duckdb::Value> ignored;
  WriteVariantViaSql(dir, "vseg", /*id=*/34,
                     "SELECT " + obj + " FROM range(500) t(i)",
                     /*rg_size=*/128, ignored);

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* base = r.Column(34);
  ASSERT_NE(base, nullptr);
  ASSERT_EQ(base->Type().id(), duckdb::LogicalTypeId::VARIANT);
  const auto& col = static_cast<const irs::VariantColumnReader&>(*base);

  duckdb::Connection con;
  auto qr = con.Query("SELECT (" + obj + ").a::DOUBLE FROM range(500) t(i)");
  ASSERT_FALSE(qr->HasError()) << qr->GetError();
  std::vector<duckdb::Value> expected;
  while (auto chunk = qr->Fetch()) {
    for (duckdb::idx_t k = 0; k < chunk->size(); ++k) {
      expected.emplace_back(chunk->GetValue(0, k));
    }
  }

  const std::vector<std::string_view> path{"a"};
  auto state = col.InitScan(r.Ctx());
  duckdb::LogicalType leaf_type;
  ASSERT_TRUE(col.CachedUniformShreddedLeaf(state, path, leaf_type));
  ASSERT_EQ(leaf_type, duckdb::LogicalType::DOUBLE);
  ASSERT_TRUE(col.RgLeafOk(state, 0));
  ASSERT_TRUE(col.RgLeafOk(state, 2));
  ASSERT_FALSE(col.RgLeafOk(state, 3));

  std::vector<duckdb::VariantPathComponent> components;
  components.emplace_back(std::string{"a"});

  std::vector<duckdb::Value> actual;
  const auto total = col.RowCount();
  uint64_t pos = 0;
  while (pos < total) {
    const auto take =
      std::min<duckdb::idx_t>(total - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector out{duckdb::LogicalType::DOUBLE, STANDARD_VECTOR_SIZE};
    col.ForEachRun(
      pos, take,
      [&](size_t rg, duckdb::idx_t local_start, duckdb::idx_t rlen,
          duckdb::idx_t done) {
        if (col.RgLeafOk(state, rg)) {
          const auto [leaf, leaf_scan] = col.ShreddedLeafScan(state, rg, path);
          const auto cursor = leaf->GatherCursor(*leaf_scan);
          ASSERT_GE(local_start, cursor);
          if (local_start > cursor) {
            leaf->Skip(*leaf_scan, local_start - cursor);
          }
          leaf->ScanCount(*leaf_scan, out, rlen, done);
          return;
        }
        duckdb::Vector variant{duckdb::LogicalType::VARIANT(),
                               STANDARD_VECTOR_SIZE};
        irs::column_internal::GatherRows(
          col, state, irs::IotaRange{pos + done, rlen}, variant, 0);
        duckdb::Vector extracted{duckdb::LogicalType::VARIANT(),
                                 STANDARD_VECTOR_SIZE};
        duckdb::VariantUtils::VariantExtract(variant, components, extracted,
                                             rlen);
        duckdb::Vector casted{duckdb::LogicalType::DOUBLE,
                              STANDARD_VECTOR_SIZE};
        duckdb::VectorOperations::Cast(*con.context, extracted, casted, rlen);
        duckdb::VectorOperations::Copy(casted, out, rlen, 0, done);
      });
    for (duckdb::idx_t k = 0; k < take; ++k) {
      actual.emplace_back(out.GetValue(k));
    }
    pos += take;
  }
  ExpectVariantValuesEqual(expected, actual);
}

TEST_F(ColumnValuesTest, VariantGatherKeepsLeafOfPassedRowGroup) {
  SetShreddingSize(120);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const std::string prefix(24, 'x');
  std::vector<duckdb::Value> ignored;
  WriteVariantViaSql(
    dir, "vseg", /*id=*/34,
    "SELECT {'s': repeat('x', 24) || i::VARCHAR}::VARIANT FROM range(500) t(i)",
    /*rg_size=*/128, ignored);

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* base = r.Column(34);
  ASSERT_NE(base, nullptr);
  const auto& col = static_cast<const irs::VariantColumnReader&>(*base);

  const std::vector<std::string_view> path{"s"};
  auto state = col.InitScan(r.Ctx());
  duckdb::LogicalType leaf_type;
  ASSERT_TRUE(col.CachedUniformShreddedLeaf(state, path, leaf_type));
  ASSERT_EQ(leaf_type, duckdb::LogicalType::VARCHAR);
  ASSERT_TRUE(col.RgLeafOk(state, 2));
  ASSERT_FALSE(col.RgLeafOk(state, 3));

  duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  const auto [leaf, leaf_scan] = col.ShreddedLeafScan(state, 2, path);
  irs::column_internal::GatherRows(*leaf, *leaf_scan, irs::IotaRange{0, 128},
                                   out, 0);
  duckdb::Vector variant{duckdb::LogicalType::VARIANT(), STANDARD_VECTOR_SIZE};
  irs::column_internal::GatherRows(col, state, irs::IotaRange{384, 116},
                                   variant, 0, /*whole_output=*/true);

  ASSERT_NE(state.row_groups->rgs[2].leaf, nullptr);
  for (duckdb::idx_t k = 0; k < 128; ++k) {
    EXPECT_EQ(out.GetValue(k).ToString(), prefix + std::to_string(256 + k))
      << "row=" << k;
  }
}

TEST_F(ColumnValuesTest, VariantLeavesBeforeARowAreReleased) {
  SetShreddingSize(120);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const std::string prefix(24, 'x');
  std::vector<duckdb::Value> ignored;
  WriteVariantViaSql(
    dir, "vseg", /*id=*/36,
    "SELECT {'s': repeat('x', 24) || i::VARCHAR}::VARIANT FROM range(500) t(i)",
    /*rg_size=*/128, ignored);

  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto* base = r.Column(36);
  ASSERT_NE(base, nullptr);
  const auto& col = static_cast<const irs::VariantColumnReader&>(*base);

  const std::vector<std::string_view> path{"s"};
  auto state = col.InitScan(r.Ctx());
  duckdb::LogicalType leaf_type;
  ASSERT_TRUE(col.CachedUniformShreddedLeaf(state, path, leaf_type));
  for (size_t rg = 0; rg != 3; ++rg) {
    ASSERT_TRUE(col.RgLeafOk(state, rg));
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    const auto [leaf, leaf_scan] = col.ShreddedLeafScan(state, rg, path);
    irs::column_internal::GatherRows(*leaf, *leaf_scan, irs::IotaRange{0, 128},
                                     out, 0);
  }
  col.ReleaseLeavesBefore(state, 300);
  EXPECT_EQ(state.row_groups->rgs[0].leaf, nullptr);
  EXPECT_EQ(state.row_groups->rgs[1].leaf, nullptr);
  ASSERT_NE(state.row_groups->rgs[2].leaf, nullptr);

  duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  const auto [leaf, leaf_scan] = col.ShreddedLeafScan(state, 0, path);
  irs::column_internal::GatherRows(*leaf, *leaf_scan, irs::IotaRange{0, 128},
                                   out, 0);
  for (duckdb::idx_t k = 0; k < 128; ++k) {
    EXPECT_EQ(out.GetValue(k).ToString(), prefix + std::to_string(k))
      << "row=" << k;
  }
}

TEST_F(ColumnValuesTest, CollectedBlocksNameEachSharedSymbolTableOnce) {
  constexpr uint32_t kRgSize = 4 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kS = 1;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    dir, "seg", kS, duckdb::LogicalType::VARCHAR,
    absl::StrCat("SELECT 'https://example.org/' || (i % 977) || '/item/' || "
                 "(i * 7919 % 100003) || '?ref=' || i FROM range(",
                 kRows, ") t(i) ORDER BY i"),
    kRgSize, expected,
    {.compression = COMPRESSION_COL_FSST12,
     .codec_params = {.segment_target = 32 * 1024}});
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto& col = *r.Column(kS);
  const auto blocks = col.DataBlocks();
  ASSERT_GT(blocks.size(), 6);
  ASSERT_TRUE(absl::c_all_of(
    blocks, [](const auto& block) { return block.shared_size != 0; }));
  ASSERT_NE(blocks.front().shared_offset, blocks.back().shared_offset);
  const auto same = [](const duckdb::FileRange& range, uint64_t offset,
                       uint64_t size) {
    return range.offset == offset && range.size == size;
  };
  for (const auto& [first, last] :
       {std::pair<uint64_t, uint64_t>{0, kRows - 1},
        std::pair<uint64_t, uint64_t>{kRgSize + 5, 2 * kRgSize + 5},
        std::pair<uint64_t, uint64_t>{kRows - 1, kRows - 1}}) {
    SCOPED_TRACE(absl::StrCat("rows ", first, "..", last));
    std::vector<duckdb::FileRange> ranges;
    const auto end = col.CollectBlocks(first, last, ranges);
    std::vector<size_t> read;
    for (size_t b = 0; b != blocks.size(); ++b) {
      const auto begin = col.DataBlockFirstRow(b);
      if (begin <= last && first < begin + blocks[b].tuple_count) {
        read.push_back(b);
      }
    }
    ASSERT_FALSE(read.empty());
    EXPECT_EQ(end, col.DataBlockFirstRow(read.back()) +
                     blocks[read.back()].tuple_count);
    size_t tables = 0;
    for (const auto b : read) {
      const auto& block = blocks[b];
      const auto data = absl::c_find_if(ranges, [&](const auto& range) {
        return same(range, block.file_offset, block.byte_size);
      });
      ASSERT_NE(data, ranges.end()) << "block " << b;
      EXPECT_EQ(absl::c_count_if(ranges,
                                 [&](const auto& range) {
                                   return same(range, block.file_offset,
                                               block.byte_size);
                                 }),
                1)
        << "block " << b;
      const auto table = absl::c_find_if(ranges, [&](const auto& range) {
        return same(range, block.shared_offset, block.shared_size);
      });
      ASSERT_NE(table, ranges.end()) << "block " << b;
      EXPECT_LT(table, data) << "block " << b;
      EXPECT_EQ(absl::c_count_if(ranges,
                                 [&](const auto& range) {
                                   return same(range, block.shared_offset,
                                               block.shared_size);
                                 }),
                1)
        << "block " << b;
      tables +=
        b == read.front() || block.shared_offset != blocks[b - 1].shared_offset;
    }
    EXPECT_EQ(ranges.size(), read.size() + tables);
  }
}

TEST_F(ColumnValuesTest, UncompressedStringsScannedForARewriteKeepTheirValues) {
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kS = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "src", kS, type,
              "SELECT CASE WHEN i % 7 = 0 THEN NULL ELSE 'borrowed-' || i || "
              "'-' || repeat('b', 30) END FROM range(10000) t(i)",
              kRgSize, expected, {.compression = COMPRESSION_UNCOMPRESSED});
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto* col = src.Column(kS);
  ASSERT_NE(col, nullptr);
  ASSERT_TRUE(absl::c_all_of(col->DataBlocks(), [](const auto& block) {
    return block.codec->type == COMPRESSION_UNCOMPRESSED;
  }));
  {
    irs::ColWriter w{dir.Tracker("dst")};
    auto& cw = w.OpenColumn(kS, type, {.row_group_size = kRgSize});
    auto state = col->InitScan(std::make_shared<irs::ReadContext>(src));
    for (uint64_t pos = 0; pos < col->RowCount();) {
      const auto take =
        std::min<uint64_t>(col->RowCount() - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector batch{type, STANDARD_VECTOR_SIZE};
      col->Scan(state, batch, take);
      cw.Append(batch, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "dst");
  const auto* out = r.Column(kS);
  ASSERT_NE(out, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*out, r.Ctx()));
}

TEST_F(ColumnValuesTest, GathersOfWindowsPastTheColumnEndKeepItsRows) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 5000;
  constexpr uint64_t kWindows = 4;
  constexpr irs::field_id kS = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "seg", kS, type,
              absl::StrCat("SELECT CASE WHEN i % 11 = 0 THEN NULL ELSE "
                           "'stored-' || (i * 7919 % 1000) || '-' || i END "
                           "FROM range(",
                           kRows, ") t(i)"),
              kRgSize, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kS);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  const auto check = [&](const duckdb::Vector& out, uint64_t anchor,
                         const duckdb::SelectionVector& sel,
                         duckdb::idx_t hits) {
    for (duckdb::idx_t i = 0; i < hits; ++i) {
      const auto row = anchor + sel.get_index(i);
      if (row >= kRows) {
        continue;
      }
      const auto got = out.GetValue(i);
      EXPECT_EQ(expected[row].IsNull(), got.IsNull()) << "row " << row;
      if (!expected[row].IsNull()) {
        EXPECT_EQ(expected[row].ToString(), got.ToString()) << "row " << row;
      }
    }
  };
  for (const duckdb::idx_t step : {1, 3}) {
    SCOPED_TRACE(absl::StrCat("every ", step, " rows"));
    auto state = col->InitScan(r.Ctx());
    for (uint64_t w = 0; w < kWindows; ++w) {
      const uint64_t anchor = w * STANDARD_VECTOR_SIZE;
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::idx_t hits = 0;
      for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; i += step) {
        sel.set_index(hits++, i);
      }
      const auto span = sel.get_index(hits - 1) + 1;
      duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
      col->GatherDense(state, anchor, sel, hits, span, out);
      check(out, anchor, sel, hits);
    }
  }
}

TEST_F(ColumnValuesTest, SelectionsOfDictionaryBlocksIgnoreTheColumnValidity) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 2 * kRgSize;
  constexpr irs::field_id kS = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  const auto values =
    [&](std::string_view segment, duckdb::CompressionType codec,
        std::vector<duckdb::Value>& expected, tests::IndexDir& dir) {
      WriteViaSql(dir, segment, kS, type,
                  absl::StrCat("SELECT CASE WHEN i % 9 = 0 THEN NULL ELSE "
                               "'tenant-' || (i * 7919 % 40) END FROM range(",
                               kRows, ") t(i)"),
                  kRgSize, expected, {.compression = codec});
    };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  values("dict", COMPRESSION_DICT_FSST, expected, dir);
  values("plain", COMPRESSION_FSST, expected, dir);
  irs::SegmentReader dict = tests::OpenColReader(dir, "dict");
  irs::SegmentReader plain = tests::OpenColReader(dir, "plain");
  {
    irs::ColWriter w{dir.Tracker("dst")};
    auto& cw = w.OpenColumn(kS, type, {.row_group_size = kRgSize});
    irs::ColumnSource from_dict{*dict.Column(kS), dict.Ctx()};
    ASSERT_TRUE(cw.CopyRows(0, from_dict, 0, kRows, [] { return true; }));
    irs::ColumnSource from_plain{*plain.Column(kS), plain.Ctx()};
    ASSERT_TRUE(cw.CopyRows(kRows, from_plain, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "dst");
  const auto* col = r.Column(kS);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 2 * kRows);
  ASSERT_TRUE(col->HasValidity());
  ASSERT_EQ(col->DataBlocks().front().codec->type, COMPRESSION_DICT_FSST);
  ASSERT_EQ(col->DataBlocks().back().codec->type, COMPRESSION_FSST);
  auto state = col->InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < 2 * kRows;
       anchor += STANDARD_VECTOR_SIZE) {
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    duckdb::idx_t hits = 0;
    for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; i += 10) {
      sel.set_index(hits++, i);
    }
    duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
    col->GatherDense(state, anchor, sel, hits, STANDARD_VECTOR_SIZE, out);
    for (duckdb::idx_t i = 0; i < hits; ++i) {
      const auto row = anchor + sel.get_index(i);
      const auto got = out.GetValue(i);
      EXPECT_EQ(expected[row].IsNull(), got.IsNull()) << "row " << row;
      if (!expected[row].IsNull()) {
        EXPECT_EQ(expected[row].ToString(), got.ToString()) << "row " << row;
      }
    }
  }
}

TEST_F(ColumnValuesTest, NestedListRowGroupsWithoutInnerListsReadBack) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER));
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "nseg", 44, type,
              "SELECT CASE WHEN i >= 4096 THEN [[i::INTEGER], [], [(i % "
              "7)::INTEGER, NULL]] WHEN i % 5 = 0 THEN NULL ELSE "
              "[]::INTEGER[][] END FROM range(10000) t(i)",
              4096, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "nseg");
  const auto* col = r.Column(44);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 10000u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 5, 4095, 4096, 4097, 8191, 8192, 9999}}, false);
}

TEST_F(ColumnValuesTest, VariantRowGroupsOfChangingShapesShredEachOnItsType) {
  constexpr irs::field_id kId = 37;
  constexpr uint32_t kRowGroup = 256;
  SetShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  {
    irs::ColWriter w{dir.Tracker("vshapes"), irs::WriteTier::Merge};
    auto& cw = w.OpenColumn(kId, duckdb::LogicalType::VARIANT(),
                            {.row_group_size = kRowGroup});
    AppendVariantViaSql(
      cw,
      absl::StrCat("SELECT CASE WHEN i < ", kRowGroup,
                   " THEN i::VARIANT WHEN i < ", 2 * kRowGroup,
                   " THEN ('s-' || i)::VARIANT ELSE struct_pack()::VARIANT END "
                   "FROM range(",
                   3 * kRowGroup, ") t(i)"),
      &expected);
    const auto& rgs = cw.Meta().row_groups;
    ASSERT_EQ(rgs.size(), 3u);
    ASSERT_TRUE(rgs[0].shredded);
    ASSERT_TRUE(rgs[1].shredded);
    EXPECT_NE(rgs[0].shredded->type, rgs[1].shredded->type)
      << rgs[0].shredded->type.ToString();
    EXPECT_FALSE(rgs[2].shredded);
    w.Commit(0);
    dir.Seal("vshapes", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "vshapes");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 3 * kRowGroup);
  ExpectVariantValuesEqual(expected, ScanVariantAll(*col, r.Ctx()));
}

TEST_F(ColumnValuesTest, ColumnsWithoutValidityCopyTheirBlocksWithoutIt) {
  constexpr irs::field_id kId = 1;
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 3 * kRgSize;
  const auto type = duckdb::LogicalType::BIGINT;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    dir, "src", kId, type,
    absl::StrCat("SELECT (i * 5 + 1)::BIGINT FROM range(", kRows, ") t(i)"),
    kRgSize, expected, {.skip_validity = true});
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto* source = src.Column(kId);
  ASSERT_NE(source, nullptr);
  ASSERT_FALSE(source->HasValidity());
  {
    irs::ColWriter w{dir.Tracker("rows")};
    auto& cw = w.OpenColumn(kId, type,
                            {.skip_validity = true, .row_group_size = kRgSize});
    irs::ReadContext context{src};
    irs::ColumnSource from{*source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("rows", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "rows");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  EXPECT_FALSE(col->HasValidity());
  ASSERT_EQ(col->DataBlocks().size(), source->DataBlocks().size());
  for (size_t b = 0; b != source->DataBlocks().size(); ++b) {
    EXPECT_EQ(col->DataBlocks()[b].byte_size,
              source->DataBlocks()[b].byte_size);
  }
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnValuesTest, PermutedMergesGatherEveryRowThroughThePermutation) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kFirstRows = 3000;
  constexpr uint64_t kSecondDocs = 150;
  constexpr uint64_t kSecondRows = 100;
  constexpr uint64_t kThirdDocs = 40;
  constexpr uint64_t kRows = kFirstRows + kSecondDocs + kThirdDocs;
  const std::pair<duckdb::LogicalType, std::string_view> cases[] = {
    {duckdb::LogicalType::VARCHAR,
     "CASE WHEN i % 7 = 0 THEN NULL ELSE 'permuted-value-' || i END"},
    {duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
     "CASE WHEN i % 5 = 0 THEN NULL ELSE ['permuted-entry-' || i, NULL] END"},
    {duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::BIGINT},
                                  {"b", duckdb::LogicalType::VARCHAR}}),
     "CASE WHEN i % 6 = 0 THEN NULL ELSE {'a': i, 'b': 'permuted-field-' || "
     "i} END"},
    {duckdb::LogicalType::STRUCT(
       {{"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)},
        {"b", duckdb::LogicalType::VARCHAR}}),
     "CASE WHEN i % 6 = 0 THEN NULL ELSE {'tags': ['permuted-tag-' || (i % 5), "
     "NULL], 'b': 'permuted-field-' || i} END"},
  };
  for (const auto& [type, expr] : cases) {
    SCOPED_TRACE(type.ToString());
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::vector<duckdb::Value> live;
    std::vector<duckdb::Value> second;
    WriteViaSql(
      dir, "first", kId, type,
      absl::StrCat("SELECT ", expr, " FROM range(", kFirstRows, ") t(i)"),
      duckdb::DEFAULT_ROW_GROUP_SIZE, live);
    WriteViaSql(
      dir, "second", kId, type,
      absl::StrCat("SELECT ", expr, " FROM range(", kSecondRows, ") t(i)"),
      duckdb::DEFAULT_ROW_GROUP_SIZE, second);
    live.insert(live.end(), second.begin(), second.end());
    live.resize(kRows, duckdb::Value{type});
    const auto first_written = tests::MakeSegment(
      1, kFirstRows, kFirstRows, 0, tests::MakeCsReader(dir, "first"));
    const auto second_written = tests::MakeSegment(
      2, kSecondDocs, kSecondDocs, 0, tests::MakeCsReader(dir, "second"));
    const auto first_segment = first_written.View();
    const auto second_segment = second_written.View();
    const tests::EmptySegment third_segment{kThirdDocs};
    const std::array sources{
      irs::MergeSource{.reader = &first_segment,
                       .col_reader = &first_written.segment->Reader(),
                       .alive_count = kFirstRows},
      irs::MergeSource{.reader = &second_segment,
                       .col_reader = &second_written.segment->Reader(),
                       .alive_count = kSecondDocs},
      irs::MergeSource{.reader = &third_segment,
                       .col_reader = nullptr,
                       .alive_count = kThirdDocs},
    };
    std::vector<uint32_t> permutation;
    permutation.resize(kRows);
    std::iota(permutation.begin(), permutation.end(), uint32_t{0});
    std::shuffle(permutation.begin(), permutation.end(), std::mt19937{7});
    const std::vector<uint32_t> ranks{permutation.begin(), permutation.end()};
    irs::MergeOrder order{sources.size(), kRows};
    for (uint64_t row = 0; row != kRows; ++row) {
      order.Set(row, ranks[row] < kFirstRows                 ? 0
                     : ranks[row] < kFirstRows + kSecondDocs ? 1
                                                             : 2);
    }
    order.SetPermutation(std::move(permutation));
    while (order.FinishStep()) {
    }
    {
      irs::ColWriter out{dir.Tracker("merged")};
      const duckdb::GlobalObjectCache::Scope cache;
      irs::ColumnMerger merger{sources, nullptr, &order, cache};
      for (const auto id : merger.Columns()) {
        merger.Open(id, out);
        ASSERT_TRUE(tests::merge::RunSteps(*merger.MergeColumn(id, out),
                                           [] { return true; }));
      }
      out.Commit(kRows);
      dir.Seal("merged", *out.TakeReader());
    }
    irs::SegmentReader merged = tests::OpenColReader(dir, "merged");
    const auto* col = merged.Column(kId);
    ASSERT_NE(col, nullptr);
    const auto values = ScanValues(*col, merged.Ctx());
    ASSERT_EQ(kRows, values.size());
    for (uint64_t row = 0; row != kRows; ++row) {
      ASSERT_TRUE(duckdb::Value::NotDistinctFrom(values[row], live[ranks[row]]))
        << "row " << row << " got " << values[row].ToString() << " want "
        << live[ranks[row]].ToString();
    }
  }
}

TEST_F(ColumnValuesTest, MergeItemsAdvanceTheirColumnBoundedPerStep) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kPad = irs::ColumnMerger::kPadRowsPerStep;
  constexpr uint64_t kFirstRows = 5000;
  constexpr uint64_t kGapDocs = 3 * kPad + 77;
  constexpr uint64_t kSecondRows = 3000;
  constexpr uint64_t kRows = kFirstRows + kGapDocs + kSecondRows;
  const auto type = duckdb::LogicalType::VARCHAR;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> live;
  std::vector<duckdb::Value> second;
  WriteViaSql(dir, "first", kId, type,
              absl::StrCat("SELECT 'bounded-first-' || i FROM range(",
                           kFirstRows, ") t(i)"),
              duckdb::DEFAULT_ROW_GROUP_SIZE, live);
  WriteViaSql(dir, "second", kId, type,
              absl::StrCat("SELECT 'bounded-second-' || i FROM range(",
                           kSecondRows, ") t(i)"),
              duckdb::DEFAULT_ROW_GROUP_SIZE, second);
  live.resize(kFirstRows + kGapDocs, duckdb::Value{type});
  live.insert(live.end(), second.begin(), second.end());
  const auto first_written = tests::MakeSegment(
    1, kFirstRows, kFirstRows, 0, tests::MakeCsReader(dir, "first"));
  const auto second_written = tests::MakeSegment(
    2, kSecondRows, kSecondRows, 0, tests::MakeCsReader(dir, "second"));
  const auto first_segment = first_written.View();
  const tests::EmptySegment gap_segment{kGapDocs};
  const auto second_segment = second_written.View();
  const std::array sources{
    irs::MergeSource{.reader = &first_segment,
                     .col_reader = &first_written.segment->Reader(),
                     .alive_count = kFirstRows},
    irs::MergeSource{
      .reader = &gap_segment, .col_reader = nullptr, .alive_count = kGapDocs},
    irs::MergeSource{.reader = &second_segment,
                     .col_reader = &second_written.segment->Reader(),
                     .alive_count = kSecondRows},
  };
  const auto input_of = [&](uint64_t rank) -> uint8_t {
    return rank < kFirstRows ? 0 : rank < kFirstRows + kGapDocs ? 1 : 2;
  };
  std::vector<uint32_t> ranks(kRows);
  std::iota(ranks.begin(), ranks.end(), uint32_t{0});
  std::vector<uint8_t> interleaved(kRows);
  absl::c_transform(ranks, interleaved.begin(), input_of);
  std::shuffle(interleaved.begin(), interleaved.end(), std::mt19937{11});
  std::vector<uint32_t> interleaved_ranks(kRows);
  std::array<uint64_t, 3> next{0, kFirstRows, kFirstRows + kGapDocs};
  for (uint64_t row = 0; row != kRows; ++row) {
    interleaved_ranks[row] = static_cast<uint32_t>(next[interleaved[row]]++);
  }
  irs::MergeOrder interleaved_order{sources.size(), kRows};
  for (uint64_t row = 0; row != kRows; ++row) {
    interleaved_order.Set(row, interleaved[row]);
  }
  while (interleaved_order.FinishStep()) {
  }
  std::vector<uint32_t> permuted_ranks = ranks;
  std::shuffle(permuted_ranks.begin(), permuted_ranks.end(), std::mt19937{13});
  irs::MergeOrder permuted_order{sources.size(), kRows};
  for (uint64_t row = 0; row != kRows; ++row) {
    permuted_order.Set(row, input_of(permuted_ranks[row]));
  }
  std::vector<uint32_t> permutation;
  permutation.assign(permuted_ranks.begin(), permuted_ranks.end());
  permuted_order.SetPermutation(std::move(permutation));
  while (permuted_order.FinishStep()) {
  }
  const struct {
    std::string_view name;
    const irs::MergeOrder* order;
    const std::vector<uint32_t>* ranks;
  } cases[] = {
    {"unsorted", nullptr, &ranks},
    {"interleaved", &interleaved_order, &interleaved_ranks},
    {"permuted", &permuted_order, &permuted_ranks},
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    size_t pads = 0;
    {
      irs::ColWriter out{dir.Tracker(std::string{c.name})};
      const duckdb::GlobalObjectCache::Scope cache;
      irs::ColumnMerger merger{sources, nullptr, c.order, cache};
      merger.Open(kId, out);
      const auto item = merger.MergeColumn(kId, out);
      auto& cw = out.OpenedColumn(kId);
      for (auto before = cw.NextRow(); item->Step(); before = cw.NextRow()) {
        const auto advanced = cw.NextRow() - before;
        ASSERT_LE(advanced, kPad);
        pads += advanced > STANDARD_VECTOR_SIZE ? 1 : 0;
      }
      out.Commit(kRows);
      dir.Seal(c.name, *out.TakeReader());
    }
    if (c.order == nullptr) {
      EXPECT_EQ(3, pads);
    }
    irs::SegmentReader merged = tests::OpenColReader(dir, std::string{c.name});
    const auto values = ScanValues(*merged.Column(kId), merged.Ctx());
    ASSERT_EQ(kRows, values.size());
    for (uint64_t row = 0; row != kRows; ++row) {
      ASSERT_TRUE(
        duckdb::Value::NotDistinctFrom(values[row], live[(*c.ranks)[row]]))
        << "row " << row << " got " << values[row].ToString();
    }
  }
}

TEST_F(ColumnValuesTest, ARefusedStagingGrowthSealsShorterRowGroups) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 20000;
  constexpr uint64_t kAllChunks =
    (kRows + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
  constexpr uint64_t kChunks = 3;
  const auto type = duckdb::LogicalType::VARCHAR;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "src", kId, type,
              absl::StrCat("SELECT CASE WHEN i % 7 = 0 THEN NULL ELSE "
                           "'staged-value-longer-than-inline-' || (i + 10000) "
                           "END FROM range(",
                           kRows, ") t(i)"),
              duckdb::DEFAULT_ROW_GROUP_SIZE, expected);
  const auto written =
    tests::MakeSegment(1, kRows, kRows, 0, tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const std::array sources{
    irs::MergeSource{.reader = &segment,
                     .col_reader = &written.segment->Reader(),
                     .alive_count = kRows},
  };
  const auto merge = [&](std::string_view name, irs::MergeMemory& memory) {
    std::atomic_uint64_t row_bytes{0};
    irs::ColWriter out{dir.Tracker(name)};
    const duckdb::GlobalObjectCache::Scope cache;
    irs::ColumnMerger merger{sources, nullptr, nullptr, cache};
    merger.Open(kId, out);
    const auto item =
      merger.MergeColumn(kId, out, irs::StagingBudget{memory, row_bytes, 0});
    while (item->Step()) {
    }
    out.Commit(kRows);
    dir.Seal(name, *out.TakeReader());
    EXPECT_NE(0, row_bytes.load());
    EXPECT_EQ(0, memory.Held());
  };
  irs::MergeMemory ample;
  ASSERT_NO_FATAL_FAILURE(merge("plain", ample));
  const auto chunk_bytes = ample.Peak() / kAllChunks;
  irs::MergeMemory tight;
  tight.SetReservation(kChunks * chunk_bytes + chunk_bytes / 2);
  ASSERT_NO_FATAL_FAILURE(merge("capped", tight));
  irs::SegmentReader plain = tests::OpenColReader(dir, "plain");
  irs::SegmentReader sealed = tests::OpenColReader(dir, "capped");
  std::vector<uint64_t> starts;
  for (size_t b = 0; b != sealed.Column(kId)->DataBlocks().size(); ++b) {
    starts.push_back(sealed.Column(kId)->DataBlockFirstRow(b));
  }
  constexpr uint64_t kSealed = kChunks * STANDARD_VECTOR_SIZE;
  EXPECT_EQ((std::vector<uint64_t>{0, kSealed, 2 * kSealed, 3 * kSealed}),
            starts);
  EXPECT_LT(plain.Column(kId)->DataBlocks().size(),
            sealed.Column(kId)->DataBlocks().size());
  EXPECT_TRUE(absl::c_equal(plain.RowGroupStarts(), sealed.RowGroupStarts()));
  const auto values = ScanValues(*sealed.Column(kId), sealed.Ctx());
  ASSERT_EQ(kRows, values.size());
  for (uint64_t row = 0; row != kRows; ++row) {
    ASSERT_TRUE(duckdb::Value::NotDistinctFrom(values[row], expected[row]))
      << "row " << row << " got " << values[row].ToString();
  }
}

TEST_F(ColumnValuesTest, MergedListElementsCountInTheStagingBudget) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 20000;
  constexpr uint64_t kElementBytes = 3 * 100;
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "src", kId, type,
              absl::StrCat("SELECT [repeat('a', 100) || i, repeat('b', 100) "
                           "|| i, repeat('c', 100) || i] FROM range(",
                           kRows, ") t(i)"),
              duckdb::DEFAULT_ROW_GROUP_SIZE, expected);
  const auto written =
    tests::MakeSegment(1, kRows, kRows, 0, tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const std::array sources{
    irs::MergeSource{.reader = &segment,
                     .col_reader = &written.segment->Reader(),
                     .alive_count = kRows},
  };
  std::atomic_uint64_t row_bytes{0};
  irs::MergeMemory memory;
  irs::ColWriter out{dir.Tracker("merged")};
  const duckdb::GlobalObjectCache::Scope cache;
  irs::ColumnMerger merger{sources, nullptr, nullptr, cache};
  merger.Open(kId, out);
  const auto item =
    merger.MergeColumn(kId, out, irs::StagingBudget{memory, row_bytes, 0});
  while (item->Step()) {
  }
  out.Commit(kRows);
  dir.Seal("merged", *out.TakeReader());
  EXPECT_LE(kRows * kElementBytes, memory.Peak());
  EXPECT_LE(kElementBytes, row_bytes.load());
  EXPECT_EQ(0, memory.Held());
  irs::SegmentReader merged = tests::OpenColReader(dir, "merged");
  const auto values = ScanValues(*merged.Column(kId), merged.Ctx());
  ASSERT_EQ(kRows, values.size());
  for (uint64_t row = 0; row != kRows; ++row) {
    ASSERT_TRUE(duckdb::Value::NotDistinctFrom(values[row], expected[row]))
      << "row " << row << " got " << values[row].ToString();
  }
}

TEST_F(ColumnValuesTest, ARowGroupShorterThanAChunkLeavesTheRowEstimate) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = STANDARD_VECTOR_SIZE / 2;
  constexpr uint64_t kEstimate = 77;
  const auto type = duckdb::LogicalType::VARCHAR;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "src", kId, type,
              absl::StrCat("SELECT 'short-row-group-value-' || i FROM range(",
                           kRows, ") t(i)"),
              duckdb::DEFAULT_ROW_GROUP_SIZE, expected);
  const auto written =
    tests::MakeSegment(1, kRows, kRows, 0, tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const std::array sources{
    irs::MergeSource{.reader = &segment,
                     .col_reader = &written.segment->Reader(),
                     .alive_count = kRows},
  };
  std::atomic_uint64_t row_bytes{kEstimate};
  irs::MergeMemory memory;
  irs::ColWriter out{dir.Tracker("merged")};
  const duckdb::GlobalObjectCache::Scope cache;
  irs::ColumnMerger merger{sources, nullptr, nullptr, cache};
  merger.Open(kId, out);
  const auto item =
    merger.MergeColumn(kId, out, irs::StagingBudget{memory, row_bytes, 0});
  while (item->Step()) {
  }
  out.Commit(kRows);
  EXPECT_EQ(kEstimate, row_bytes.load());
  EXPECT_EQ(0, memory.Held());
}

TEST_F(ColumnValuesTest, TextColumnsDeclaredUncompressedDecodeCopiedRows) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kId = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "src", kId, type,
              absl::StrCat("SELECT CASE WHEN i % 5 = 0 THEN NULL ELSE "
                           "'declared-' || (i % 37) END FROM range(",
                           kRows, ") t(i)"),
              kRgSize, expected);
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto& source = *src.Column(kId);
  ASSERT_TRUE(absl::c_none_of(source.DataBlocks(), [](const auto& block) {
    return block.codec->type == COMPRESSION_UNCOMPRESSED;
  }));
  {
    irs::ColWriter w{dir.Tracker("dst")};
    auto& cw = w.OpenColumn(
      kId, type,
      {.row_group_size = kRgSize, .compression = COMPRESSION_UNCOMPRESSED});
    irs::ReadContext context{src};
    irs::ColumnSource from{source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader dst = tests::OpenColReader(dir, "dst");
  const auto* column = dst.Column(kId);
  ASSERT_NE(nullptr, column);
  for (const auto& block : column->DataBlocks()) {
    EXPECT_EQ(COMPRESSION_UNCOMPRESSED, block.codec->type);
  }
  ExpectVariantValuesEqual(expected, ScanValues(*column, dst.Ctx()));
}

TEST_F(ColumnValuesTest, SparseStructsWithAListFieldPadNulls) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"id", duckdb::LogicalType::BIGINT},
     {"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)}});
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteSparseViaSql(
    dir, "sps", 53, type,
    "SELECT CASE WHEN i % 31 = 0 THEN NULL ELSE {'id': i, 'tags': CASE "
    "WHEN i % 11 = 0 THEN NULL ELSE ['t' || (i % 4), 'x'] END} END FROM "
    "range(9000) t(i)",
    4096, 1500, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "sps");
  const auto* col = r.Column(53);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), expected.size());
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnValuesTest,
       CopiedBlocksOfARowGroupSplitIntoSeveralKeepTheirValidity) {
  constexpr uint32_t kRgSize = 4 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kS = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  const irs::ColumnWriterOptions options{
    .row_group_size = kRgSize,
    .compression = COMPRESSION_COL_FSST12,
    .codec_params = {.segment_target = 32 * 1024}};
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    dir, "src", kS, type,
    absl::StrCat("SELECT CASE WHEN i < ", kRgSize,
                 " AND i % 7 = 0 THEN NULL ELSE 'https://example.org/' || (i % "
                 "977) || '/item/' || (i * 7919 % 100003) || '?ref=' || i END "
                 "FROM range(",
                 kRows, ") t(i) ORDER BY i"),
    kRgSize, expected, options);
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto& source = *src.Column(kS);
  ASSERT_GT(source.DataBlocks().size(), 6);
  ASSERT_NE(source.Validity(), nullptr);
  ASSERT_LT(source.Validity()->DataBlocks().size(), source.DataBlocks().size());
  {
    irs::ColWriter w{dir.Tracker("dst"), irs::WriteTier::Merge};
    auto& cw = w.OpenColumn(kS, type, options);
    irs::ReadContext context{src};
    irs::ColumnSource from{source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "dst");
  const auto* col = r.Column(kS);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnValuesTest, SmallListGathersWidenToTheirBlockOnlyWhileItFits) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
  const auto check = [&](uint32_t rg_size, uint64_t elems,
                         const std::vector<std::vector<uint64_t>>& gathers) {
    SCOPED_TRACE(absl::StrCat(rg_size, " lists of ", elems));
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::vector<duckdb::Value> expected;
    WriteViaSql(dir, "lseg", 45, type,
                absl::StrCat("SELECT list_transform(range(", elems,
                             "), lambda k: (i * 7 + k)::INTEGER) FROM range(",
                             rg_size, ") t(i)"),
                rg_size, expected);
    irs::SegmentReader r = tests::OpenColReader(dir, "lseg");
    const auto* col = r.Column(45);
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->RowCount(), rg_size);
    auto state = col->InitScan(r.Ctx());
    for (const auto& rows : gathers) {
      const auto anchor = rows.front();
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      for (size_t i = 0; i < rows.size(); ++i) {
        sel.set_index(i, rows[i] - anchor);
      }
      duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
      col->GatherScatter(state, anchor, sel, rows.size(), out, 0);
      for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(out.GetValue(i).ToString(), expected[rows[i]].ToString())
          << "row " << rows[i];
      }
    }
  };
  check(8192, 80,
        {{0, 600, 1200, 1800, 2400, 3000, 3600, 4200, 4800, 5400},
         {6000, 6005},
         {6100, 6105},
         {6200, 6205},
         {6300, 6305}});
  check(16384, 2, {{100, 105}, {200, 205}, {300, 305}});
}

void WriteForced(const tests::IndexDir& dir, std::string_view codec,
                 irs::field_id id, const duckdb::LogicalType& type,
                 uint64_t rows, uint32_t rg_size, const ValueOf& value_of) {
  duckdb::Connection con;
  auto set = con.Query(absl::StrCat("SET force_compression = '", codec, "'"));
  ASSERT_FALSE(set->HasError()) << set->GetError();
  WriteColumn(dir, id, type, rows, rg_size, value_of);
  con.Query("SET force_compression = 'auto'");
}

TEST_F(ColumnValuesTest, GathersOfACodecWithoutASelectFunctionScanTheirWindow) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 4 * STANDARD_VECTOR_SIZE;
  const ValueOf value_of = [](uint64_t g) {
    return duckdb::Value::BIGINT(static_cast<int64_t>(g * 7919 % 100003));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  ASSERT_NO_FATAL_FAILURE(WriteForced(dir, "bitpacking", kId,
                                      duckdb::LogicalType::BIGINT, kRows, kRows,
                                      value_of));
  auto metas = dir.ReadMeta("seg").columns;
  ASSERT_EQ(metas.size(), 1);
  const auto& stored = *metas.front().data.front().codec;
  ASSERT_EQ(stored.type, COMPRESSION_BITPACKING);
  ASSERT_NE(stored.decompression.select, nullptr);
  auto scanned = stored.decompression;
  scanned.select = nullptr;
  const irs::codecs::Codec unselected{
    .type = stored.type,
    .compression = stored.compression,
    .decompression = scanned,
  };
  for (auto& block : metas.front().data) {
    block.codec = &unselected;
  }
  irs::SegmentReader r{dir.Open(irs::FileName("seg", irs::kColFile),
                                duckdb::MappedFileAccess::SEQUENTIAL),
                       irs::SegmentMeta{.columns = std::move(metas)}};
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  auto state = col->InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    duckdb::idx_t hits = 0;
    for (duckdb::idx_t i = 3; i < STANDARD_VECTOR_SIZE; i += 10) {
      sel.set_index(hits++, i);
    }
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    col->GatherScatter(state, anchor, sel, hits, out, 0);
    for (duckdb::idx_t k = 0; k < hits; ++k) {
      ASSERT_EQ(out.GetValue(k).ToString(),
                value_of(anchor + sel.get_index(k)).ToString())
        << "row " << anchor + sel.get_index(k);
    }
  }
}

TEST_F(ColumnValuesTest, FiltersAcrossTheEndOfAValidityBlockReadTheirRows) {
  constexpr irs::field_id kId = 1;
  constexpr uint32_t kRg = STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 2 * kRg;
  constexpr uint64_t kSplit = 1000;
  const ValueOf value_of = [](uint64_t g) {
    return g >= kRg && g % 7 == 0
             ? duckdb::Value{duckdb::LogicalType::BIGINT}
             : duckdb::Value::BIGINT(static_cast<int64_t>(g * 7919 % 1000));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  ASSERT_NO_FATAL_FAILURE(WriteForced(
    dir, "bitpacking", kId, duckdb::LogicalType::BIGINT, kRows, kRg, value_of));
  auto metas = dir.ReadMeta("seg").columns;
  ASSERT_EQ(metas.size(), 1);
  auto& validity = metas.front().validity;
  ASSERT_EQ(validity.size(), 2);
  ASSERT_EQ(validity.front().codec->type, COMPRESSION_EMPTY);
  ASSERT_EQ(validity.front().tuple_count, kRg);
  ASSERT_NE(validity.back().codec->type, COMPRESSION_EMPTY);
  const auto* empty = validity.front().codec;
  validity.front().tuple_count = kRg - kSplit;
  validity.insert(validity.begin(),
                  irs::ColumnBlockMeta{
                    .statistics = duckdb::BaseStatistics::CreateEmpty(
                      duckdb::LogicalType{duckdb::LogicalTypeId::VALIDITY}),
                    .tuple_count = kSplit,
                    .codec = empty,
                  });
  irs::SegmentReader r{dir.Open(irs::FileName("seg", irs::kColFile),
                                duckdb::MappedFileAccess::SEQUENTIAL),
                       irs::SegmentMeta{.columns = std::move(metas)}};
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->DataBlocks().size(), 2);
  duckdb::Connection con;
  const auto filter = tests::Compared(duckdb::ExpressionType::COMPARE_LESSTHAN,
                                      duckdb::Value::BIGINT(500));
  const auto filter_state = filter.State();
  auto state = col->InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < kRows; anchor += kRg) {
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i < kRg; ++i) {
      sel.set_index(i, i);
    }
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    const auto kept =
      col->GatherFilter(state, anchor, kRg, sel, kRg, *filter_state,
                        irs::NullCheckKind::None, out);
    std::vector<uint64_t> want;
    for (uint64_t g = anchor; g < anchor + kRg; ++g) {
      const auto v = value_of(g);
      if (!v.IsNull() && v.GetValue<int64_t>() < 500) {
        want.push_back(g);
      }
    }
    ASSERT_EQ(kept, want.size()) << "anchor " << anchor;
    for (duckdb::idx_t k = 0; k < kept; ++k) {
      const auto row = anchor + sel.get_index(k);
      ASSERT_EQ(row, want[k]);
      ASSERT_EQ(out.GetValue(sel.get_index(k)).ToString(),
                value_of(row).ToString())
        << "row " << row;
    }
  }
}

TEST_F(ColumnValuesTest, GathersIntoVectorsOfAnotherTypeKeepTheirValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 6 * STANDARD_VECTOR_SIZE;
  const ValueOf value_of = [](uint64_t g) {
    return duckdb::Value::BIGINT(static_cast<int64_t>(g * 7919 % 1000003));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  ASSERT_NO_FATAL_FAILURE(WriteForced(dir, "bitpacking", kId,
                                      duckdb::LogicalType::BIGINT, kRows, kRows,
                                      value_of));
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  auto state = col->InitScan(r.Ctx());
  uint64_t anchor = 0;
  for (const duckdb::LogicalType type :
       {duckdb::LogicalType::BIGINT, duckdb::LogicalType::TIMESTAMP,
        duckdb::LogicalType::BIGINT}) {
    SCOPED_TRACE(type.ToString());
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    duckdb::idx_t hits = 0;
    for (duckdb::idx_t i = 1; i < STANDARD_VECTOR_SIZE; i += 2) {
      sel.set_index(hits++, i);
    }
    duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
    col->GatherScatter(state, anchor, sel, hits, out, 0);
    const auto* values = duckdb::FlatVector::GetData<int64_t>(out);
    for (duckdb::idx_t k = 0; k < hits; ++k) {
      ASSERT_EQ(values[k],
                value_of(anchor + sel.get_index(k)).GetValue<int64_t>())
        << "row " << anchor + sel.get_index(k);
    }
    anchor += STANDARD_VECTOR_SIZE;
  }
}

TEST_F(ColumnValuesTest, ColumnsWithoutValidityDecodeASourceThatHasIt) {
  constexpr irs::field_id kId = 1;
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 2 * kRgSize;
  const auto type = duckdb::LogicalType::BIGINT;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "src", kId, type,
              absl::StrCat("SELECT CASE WHEN i % 7 = 0 THEN NULL ELSE i * 5 + "
                           "1 END::BIGINT FROM range(",
                           kRows, ") t(i)"),
              kRgSize, expected);
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto* source = src.Column(kId);
  ASSERT_NE(source, nullptr);
  ASSERT_TRUE(source->HasValidity());
  {
    irs::ColWriter w{dir.Tracker("rows")};
    auto& cw = w.OpenColumn(kId, type,
                            {.skip_validity = true, .row_group_size = kRgSize});
    irs::ReadContext context{src};
    irs::ColumnSource from{*source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("rows", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "rows");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  EXPECT_FALSE(col->HasValidity());
  const auto values = ScanValues(*col, r.Ctx());
  ASSERT_EQ(values.size(), expected.size());
  for (size_t g = 0; g < values.size(); ++g) {
    if (!expected[g].IsNull()) {
      EXPECT_EQ(values[g].ToString(), expected[g].ToString()) << "row " << g;
    }
  }
}

TEST_F(ColumnValuesTest,
       ExtractedPathsOfRowsInSeveralVariantRowGroupsReadBack) {
  constexpr irs::field_id kId = 49;
  constexpr uint32_t kRowGroup = 256;
  constexpr uint64_t kRows = 3 * kRowGroup;
  SetShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("vpath"), irs::WriteTier::Merge};
    auto& cw = w.OpenColumn(kId, duckdb::LogicalType::VARIANT(),
                            {.row_group_size = kRowGroup});
    AppendVariantViaSql(
      cw, absl::StrCat("SELECT {'a': i * 3}::VARIANT FROM range(", kRows,
                       ") t(i) ORDER BY i"));
    ASSERT_EQ(cw.Meta().row_groups.size(), 3u);
    w.Commit(0);
    dir.Seal("vpath", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "vpath");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  duckdb::Connection con;
  irs::ReadContext ctx{r};
  const irs::ExtractPath path{.variant_keys = {"a"}};
  irs::SharedVariants variants;
  irs::ExtractBinding binding{
    *col, ctx, path, duckdb::LogicalType::BIGINT, *con.context, variants};
  const uint64_t rows[] = {10, 200, 255, 256, 300, 511, 512, 700};
  duckdb::SelectionVector sel{std::size(rows)};
  for (size_t k = 0; k < std::size(rows); ++k) {
    sel.set_index(k, rows[k] - rows[0]);
  }
  duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
  binding.Read({.anchor = rows[0],
                .sel = sel,
                .count = std::size(rows),
                .span = rows[std::size(rows) - 1] - rows[0] + 1},
               out, 0, /*entire=*/false);
  for (size_t k = 0; k < std::size(rows); ++k) {
    EXPECT_EQ(out.GetValue(k).ToString(), std::to_string(rows[k] * 3))
      << "row " << rows[k];
  }
}

template<typename T, typename Bits>
void ExpectBitsKept(const duckdb::LogicalType& type, uint32_t row_group_size,
                    std::span<const Bits> expected) {
  constexpr irs::field_id kId = 41;
  constexpr duckdb::idx_t kVector = STANDARD_VECTOR_SIZE;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("nan")};
    auto& cw = w.OpenColumn(kId, type, {.row_group_size = row_group_size});
    for (size_t first = 0; first < expected.size(); first += kVector) {
      duckdb::Vector v{type, kVector};
      std::ranges::transform(expected.subspan(first, kVector),
                             duckdb::FlatVector::GetDataMutable<T>(v),
                             [](Bits bits) { return std::bit_cast<T>(bits); });
      duckdb::FlatVector::SetSize(v, kVector);
      cw.Append(v, kVector);
    }
    w.Commit(expected.size());
    dir.Seal("nan", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "nan");
  const auto& col = *r.Column(kId);
  auto state = col.InitScan(r.Ctx());
  for (size_t first = 0; first < expected.size(); first += kVector) {
    duckdb::Vector out{type, kVector};
    col.ScanCount(state, out, kVector, 0);
    const auto* data = duckdb::FlatVector::GetData<T>(out);
    for (duckdb::idx_t k = 0; k < kVector; ++k) {
      ASSERT_EQ(std::bit_cast<Bits>(data[k]), expected[first + k])
        << "row " << first + k;
    }
  }
}

TEST_F(ColumnValuesTest, FloatColumnsKeepTheBitsOfEveryNan) {
  constexpr uint64_t kNan = 0x7FF8000000000000;
  constexpr uint64_t kNegativeNan = 0xFFF8000000000000;
  std::vector<uint64_t> payloads(2 * STANDARD_VECTOR_SIZE, kNan | 1);
  std::fill_n(payloads.begin() + STANDARD_VECTOR_SIZE / 2,
              STANDARD_VECTOR_SIZE / 2, kNan);
  ExpectBitsKept<double, uint64_t>(duckdb::LogicalType::DOUBLE,
                                   STANDARD_VECTOR_SIZE, payloads);

  constexpr size_t kRows = 120 * 1024;
  constexpr size_t kNumbers = 70'000;
  std::mt19937_64 rng{7};
  std::vector<uint64_t> doubles(kRows);
  std::vector<uint32_t> floats(kRows);
  for (size_t row = 0; row != kRows; ++row) {
    const auto random = rng();
    doubles[row] = row < kNumbers    ? random >> 12 | uint64_t{0x3FF} << 52
                   : random % 2 == 0 ? kNan
                                     : kNegativeNan;
    floats[row] = row < kNumbers
                    ? static_cast<uint32_t>(random >> 41) | uint32_t{0x7F} << 23
                  : random % 2 == 0 ? 0x7FC00000
                                    : 0xFFC00000;
  }
  ExpectBitsKept<double, uint64_t>(duckdb::LogicalType::DOUBLE, kRows, doubles);
  ExpectBitsKept<float, uint32_t>(duckdb::LogicalType::FLOAT, kRows, floats);
}

void ExpectSameGeometry(const duckdb::Value& want, const duckdb::Value& got,
                        uint64_t row) {
  ASSERT_EQ(want.IsNull(), got.IsNull()) << "row " << row;
  if (!want.IsNull()) {
    EXPECT_EQ(duckdb::StringValue::Get(want), duckdb::StringValue::Get(got))
      << "row " << row;
  }
}

void SetGeometryShreddingSize(int64_t value) {
  duckdb::Connection con;
  auto r =
    con.Query("SET geometry_minimum_shredding_size = " + std::to_string(value));
  ASSERT_FALSE(r->HasError()) << r->GetError();
}

struct GeometryPart {
  size_t index = 0;
  uint64_t first_row = 0;
  duckdb::LogicalType type;

  bool operator==(const GeometryPart&) const = default;
};

std::vector<GeometryPart> GeometryParts(const irs::ColumnReader& col) {
  std::vector<GeometryPart> parts;
  col.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    parts.push_back({sub.index, sub.first_row, sub.column.Type()});
  });
  return parts;
}

duckdb::LogicalType ShapeType(
  uint8_t lists, duckdb::VertexType vertex = duckdb::VertexType::XY) {
  return irs::geo::ShapeType({.lists = lists, .vertex = vertex});
}

// Row groups of 128: points and lines, points with NULLs, a few shapes repeated
// in WKB, points with EMPTY ones and collections, two of LINESTRING Z and a
// tail of MULTIPOLYGON ZM.
constexpr std::string_view kGeometryRowGroups = R"(
SELECT CASE
  WHEN i < 128 THEN (CASE WHEN i % 2 = 0 THEN printf('POINT (%d 1)', i)
                          ELSE printf('LINESTRING (0 0, %d 1)', i) END)::GEOMETRY
  WHEN i < 256 THEN CASE WHEN i % 7 = 0 THEN NULL
                         ELSE printf('POINT (%d %d)', i, -i)::GEOMETRY END
  WHEN i < 384 THEN (CASE WHEN i % 3 = 0 THEN 'POLYGON ((0 0, 1 0, 1 1, 0 0))'
                          ELSE printf('POINT (%d 2)', i % 16) END)::GEOMETRY
  WHEN i < 512 THEN (CASE WHEN i % 5 = 0 THEN 'POINT EMPTY'
                          WHEN i % 7 = 0 THEN
                            printf('GEOMETRYCOLLECTION (POINT (%d 1))', i)
                          ELSE printf('POINT (%d 3)', i) END)::GEOMETRY
  WHEN i < 768 THEN
    printf('LINESTRING Z (0 0 %d, 1 1 %d, 2 2 %d)', i, i, i)::GEOMETRY
  ELSE printf('MULTIPOLYGON ZM (((0 0 %d 1, %d 0 0 1, %d %d 0 1, 0 0 %d 1)))',
              i, i, i, i, i)::GEOMETRY
END FROM range(800) t(i))";

constexpr irs::field_id kGeometryId = 40;

TEST_F(ColumnValuesTest, GeometryRowGroupsShredInTheirWidestLayout) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              std::string{kGeometryRowGroups}, /*rg_size=*/128, expected);
  ASSERT_EQ(expected.size(), 800u);

  irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
  const auto* col = r.Column(kGeometryId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 800u);
  using duckdb::GeometryType;
  using duckdb::VertexType;
  const auto wkb = duckdb::LogicalType::GEOMETRY();
  const std::vector<GeometryPart> parts{
    {2, 0, ShapeType(1)},
    {3, 0, duckdb::LogicalType::UTINYINT},
    {2, 128, ShapeType(0)},
    {1, 256, wkb},
    {1, 384, wkb},
    {2, 384, ShapeType(0)},
    {2, 512, ShapeType(1, VertexType::XYZ)},
    {2, 640, ShapeType(1, VertexType::XYZ)},
    {2, 768, ShapeType(3, VertexType::XYZM)},
  };
  EXPECT_EQ(GeometryParts(*col), parts);

  const auto actual = ScanValues(*col, r.Ctx());
  ASSERT_EQ(actual.size(), expected.size());
  for (uint64_t i = 0; i < expected.size(); ++i) {
    ExpectSameGeometry(expected[i], actual[i], i);
  }
  for (const bool whole : {false, true}) {
    ExpectGathered(*col, r.Ctx(), expected,
                   Rows{{0, 127, 128, 133, 300, 384, 511, 512, 700, 799}},
                   whole);
    ExpectGathered(*col, r.Ctx(), expected, Rows{{130, 131, 132, 134}}, whole);
  }

  const auto& stats = col->MergedStatistics();
  EXPECT_TRUE(stats.CanHaveNull());
  const auto& types = duckdb::GeometryStats::GetTypes(stats);
  EXPECT_TRUE(types.Has(GeometryType::POINT));
  EXPECT_TRUE(types.Has(GeometryType::LINESTRING));
  EXPECT_TRUE(types.Has(GeometryType::MULTIPOLYGON));
  EXPECT_TRUE(types.Has(VertexType::XYZM));
}

TEST_F(ColumnValuesTest, GeometryRowGroupsBelowTheThresholdStayBinary) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const std::string points =
    "SELECT printf('POINT (%d %d)', i, i)::GEOMETRY FROM range(300) t(i)";
  SetGeometryShreddingSize(100);
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "partial", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              points, /*rg_size=*/128, expected);
  SetGeometryShreddingSize(-1);
  std::vector<duckdb::Value> plain;
  WriteViaSql(dir, "plain", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              points, /*rg_size=*/128, plain);

  irs::SegmentReader partial = tests::OpenColReader(dir, "partial");
  const std::vector<GeometryPart> parts{
    {2, 0, ShapeType(0)},
    {2, 128, ShapeType(0)},
    {1, 256, duckdb::LogicalType::GEOMETRY()},
  };
  EXPECT_EQ(GeometryParts(*partial.Column(kGeometryId)), parts);
  irs::SegmentReader unsplit = tests::OpenColReader(dir, "plain");
  EXPECT_TRUE(GeometryParts(*unsplit.Column(kGeometryId)).empty());
  const auto actual = ScanValues(*partial.Column(kGeometryId), partial.Ctx());
  for (uint64_t i = 0; i < expected.size(); ++i) {
    ExpectSameGeometry(expected[i], actual[i], i);
  }
}

TEST_F(ColumnValuesTest, GeometryPointReadsCrossShreddedAndBinaryRowGroups) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              std::string{kGeometryRowGroups}, /*rg_size=*/128, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
  const auto& col = *r.Column(kGeometryId);

  irs::ColumnReader::PointReader reader{r, col};
  duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
  for (const uint64_t row : {5, 130, 133, 140, 300, 520, 515, 700, 799, 800}) {
    const bool valid = reader.FetchRow(row, out, 0);
    if (row >= expected.size()) {
      EXPECT_FALSE(valid);
      continue;
    }
    EXPECT_EQ(valid, !expected[row].IsNull()) << "row " << row;
    if (valid) {
      ExpectSameGeometry(expected[row], out.GetValue(0), row);
    }
  }
  duckdb::Vector scratch{col.Type(), STANDARD_VECTOR_SIZE};
  for (const uint64_t row : {0, 129, 133, 300, 769, 800}) {
    EXPECT_EQ(reader.ValidRow(row, scratch),
              row < expected.size() && !expected[row].IsNull())
      << "row " << row;
  }
  const std::vector<irs::doc_id_t> ids{1, 129, 133, 260, 513, 769};
  duckdb::Vector batch{col.Type(), STANDARD_VECTOR_SIZE};
  reader.FetchRows(ids, batch, 0);
  for (size_t i = 0; i < ids.size(); ++i) {
    ExpectSameGeometry(expected[ids[i]], batch.GetValue(i), ids[i]);
  }
  const auto shredded = col.ZoneAt(130, {});
  EXPECT_EQ(shredded.begin, 128u);
  EXPECT_EQ(shredded.end, 256u);
  const auto& extent = duckdb::GeometryStats::GetExtent(*shredded.statistics);
  EXPECT_EQ(extent.x_min, 128.0);
  EXPECT_EQ(extent.x_max, 255.0);
  EXPECT_EQ(extent.y_min, -255.0);
  EXPECT_EQ(extent.y_max, -128.0);
  const auto binary = col.ZoneAt(300, {});
  EXPECT_LE(binary.begin, 300u);
  EXPECT_GT(binary.end, 300u);
  EXPECT_GE(binary.begin, 256u);
  EXPECT_LE(binary.end, 512u);
  EXPECT_EQ(binary.statistics->GetStatsType(),
            duckdb::StatisticsType::GEOMETRY_STATS);
}

TEST_F(ColumnValuesTest, GeometryFiltersAndPatchesOverShreddedRowGroups) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              std::string{kGeometryRowGroups}, /*rg_size=*/128, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
  const auto& col = *r.Column(kGeometryId);
  const auto type = duckdb::LogicalType::GEOMETRY();
  const ValueOf stored = [&](uint64_t row) { return expected[row]; };
  CheckPatchedFilter(col, r.Ctx(), stored, tests::NullChecked(true),
                     irs::NullCheckKind::IsNull,
                     [](const duckdb::Value& v) { return v.IsNull(); });
  ASSERT_FALSE(HasFatalFailure());

  const auto patched_value = [](uint64_t row) {
    const auto wkb =
      duckdb::Value{absl::StrCat("POINT (", row, " 9)")}.DefaultCastAs(
        duckdb::LogicalType::GEOMETRY());
    return row % 2 == 0 ? wkb : duckdb::Value{duckdb::LogicalType::GEOMETRY()};
  };
  const std::vector<uint64_t> rows{10, 131, 140, 300, 641};
  const irs::PatchedColumnReader patched{
    col, MergePatch(nullptr, type, rows, patched_value)};
  const ValueOf model = [&](uint64_t row) {
    return absl::c_linear_search(rows, row) ? patched_value(row)
                                            : expected[row];
  };
  const auto shredded = patched.ZoneAt(130, {});
  EXPECT_EQ(shredded.begin, 128u);
  EXPECT_EQ(shredded.end, 256u);
  EXPECT_EQ(duckdb::GeometryStats::GetExtent(*shredded.statistics).y_max, 9.0);
  const auto binary = patched.ZoneAt(300, shredded);
  EXPECT_LE(binary.begin, 300u);
  EXPECT_GT(binary.end, 300u);
  EXPECT_GE(binary.begin, 256u);
  EXPECT_LE(binary.end, 512u);
  EXPECT_EQ(duckdb::GeometryStats::GetExtent(*binary.statistics).y_max, 9.0);
  const auto actual = ScanValues(patched, r.Ctx());
  for (uint64_t i = 0; i < expected.size(); ++i) {
    ExpectSameGeometry(model(i), actual[i], i);
  }
  irs::ColumnReader::PointReader reader{r, patched};
  duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
  for (const uint64_t row : {10, 129, 131, 300, 641, 642}) {
    reader.FetchRow(row, out, 0);
    ExpectSameGeometry(model(row), out.GetValue(0), row);
  }
  CheckPatchedFilter(patched, r.Ctx(), model, tests::NullChecked(true),
                     irs::NullCheckKind::IsNull,
                     [](const duckdb::Value& v) { return v.IsNull(); });
}

TEST_F(ColumnValuesTest, GeometryZonesSplitShreddedRowGroups) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              R"(SELECT CASE
                   WHEN i < 2048 THEN NULL
                   WHEN i < 10240 THEN printf('POINT (%d %d)', i, i)::GEOMETRY
                   WHEN i % 11 = 0 THEN NULL
                   WHEN i % 2 = 0 THEN printf('POINT (%d 1)', i)::GEOMETRY
                   ELSE printf('LINESTRING (0 0, %d 1)', i)::GEOMETRY
                 END FROM range(20480) t(i) ORDER BY i)",
              /*rg_size=*/10240, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
  const auto& col = *r.Column(kGeometryId);
  const std::vector<GeometryPart> parts{
    {2, 0, ShapeType(0)},
    {2, 10240, ShapeType(1)},
    {3, 10240, duckdb::LogicalType::UTINYINT},
  };
  EXPECT_EQ(GeometryParts(col), parts);

  const auto first = col.ZoneAt(100, {});
  EXPECT_EQ(first.begin, 0u);
  EXPECT_EQ(first.end, 8192u);
  EXPECT_TRUE(first.statistics->CanHaveNull());
  const auto& first_extent =
    duckdb::GeometryStats::GetExtent(*first.statistics);
  EXPECT_EQ(first_extent.x_min, 2048.0);
  EXPECT_EQ(first_extent.x_max, 8191.0);
  const auto second = col.ZoneAt(9000, first);
  EXPECT_EQ(second.begin, 8192u);
  EXPECT_EQ(second.end, 10240u);
  const auto& second_extent =
    duckdb::GeometryStats::GetExtent(*second.statistics);
  EXPECT_EQ(second_extent.x_min, 8192.0);
  EXPECT_EQ(second_extent.x_max, 10239.0);
  EXPECT_EQ(col.ZoneAt(8192, second).statistics, second.statistics);
  const auto mixed = col.ZoneAt(15000, {});
  EXPECT_EQ(mixed.begin, 10240u);
  EXPECT_EQ(mixed.end, 18432u);
  const auto& mixed_extent =
    duckdb::GeometryStats::GetExtent(*mixed.statistics);
  EXPECT_EQ(mixed_extent.x_min, 0.0);
  EXPECT_EQ(mixed_extent.x_max, 18431.0);

  const auto actual = ScanValues(col, r.Ctx());
  ASSERT_EQ(actual.size(), expected.size());
  for (uint64_t i = 0; i < expected.size(); ++i) {
    ExpectSameGeometry(expected[i], actual[i], i);
  }

  const ValueOf stored = [&](uint64_t row) { return expected[row]; };
  CheckPatchedFilter(col, r.Ctx(), stored, tests::NullChecked(true),
                     irs::NullCheckKind::IsNull,
                     [](const duckdb::Value& v) { return v.IsNull(); });
  ASSERT_FALSE(HasFatalFailure());
  CheckPatchedFilter(col, r.Ctx(), stored, tests::NullChecked(false),
                     irs::NullCheckKind::None,
                     [](const duckdb::Value& v) { return !v.IsNull(); });
}

void AddStoredBlocks(const irs::ColumnReader& col, std::string_view path,
                     std::vector<std::string>& out) {
  for (size_t b = 0; b != col.DataBlocks().size(); ++b) {
    const auto& block = col.DataBlocks()[b];
    out.push_back(
      absl::StrCat(path, " ", col.DataBlockFirstRow(b), "+", block.tuple_count,
                   " ", block.byte_size, " bytes ",
                   duckdb::CompressionTypeToString(block.codec->type), " ",
                   block.statistics.ToStruct().ToString()));
  }
  col.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    AddStoredBlocks(
      sub.column, absl::StrCat(path, "/", sub.first_row, ":", sub.index), out);
  });
}

std::vector<std::string> StoredLayout(const irs::ColumnReader& col) {
  std::vector<std::string> out;
  AddStoredBlocks(col, "", out);
  col.ForEachZone(0, col.RowCount(), [&](const auto& zone) {
    out.push_back(absl::StrCat("zone ", zone.index, " ", zone.begin, "-",
                               zone.end, " ",
                               zone.statistics->ToStruct().ToString()));
  });
  return out;
}

TEST_F(ColumnValuesTest, GeometryMergeShredsDecodedRowsBeforeCopyingBlocks) {
  SetGeometryShreddingSize(-1);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "points", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              "SELECT printf('POINT (%d 1)', i)::GEOMETRY FROM range(101) t(i)",
              /*rg_size=*/2048, expected);
  expected.erase(expected.begin());
  WriteViaSql(dir, "mixed", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              "SELECT (CASE WHEN i % 2 = 0 THEN printf('POINT (%d 2)', i) "
              "ELSE printf('LINESTRING (0 0, %d 2)', i) END)::GEOMETRY "
              "FROM range(4000) t(i) ORDER BY i",
              /*rg_size=*/4096, expected);
  irs::SegmentReader points = tests::OpenColReader(dir, "points");
  irs::SegmentReader mixed = tests::OpenColReader(dir, "mixed");
  const auto* points_col = points.Column(kGeometryId);
  const auto* mixed_col = mixed.Column(kGeometryId);
  ASSERT_NE(points_col, nullptr);
  ASSERT_NE(mixed_col, nullptr);
  ASSERT_FALSE(mixed_col->DataBlocks().empty());

  SetGeometryShreddingSize(0);
  {
    irs::ColWriter w{dir.Tracker("dst")};
    auto& cw = w.OpenColumn(kGeometryId, duckdb::LogicalType::GEOMETRY(),
                            {.row_group_size = 8192});
    irs::ColumnSource from_points{*points_col, points.Ctx()};
    ASSERT_TRUE(cw.CopyRows(0, from_points, 1, 100, [] { return true; }));
    irs::ColumnSource from_mixed{*mixed_col, mixed.Ctx()};
    ASSERT_TRUE(cw.CopyRows(100, from_mixed, 0, 4000, [] { return true; }));
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }

  irs::SegmentReader dst = tests::OpenColReader(dir, "dst");
  const auto* col = dst.Column(kGeometryId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 4100u);
  const std::vector<GeometryPart> parts{
    {2, 0, ShapeType(0)},
    {1, 100, duckdb::LogicalType::GEOMETRY()},
  };
  EXPECT_EQ(GeometryParts(*col), parts);
  col->VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    if (sub.index == 1) {
      EXPECT_EQ(StoredLayout(sub.column), StoredLayout(*mixed_col));
    }
  });
  const auto actual = ScanValues(*col, dst.Ctx());
  ASSERT_EQ(actual.size(), expected.size());
  for (uint64_t i = 0; i < expected.size(); ++i) {
    ExpectSameGeometry(expected[i], actual[i], i);
  }
}

void CopyGeometry(const tests::IndexDir& dir, std::string_view segment,
                  const irs::ColumnReader& col, irs::ReadContext& ctx,
                  uint64_t first, uint64_t count) {
  irs::ColWriter w{dir.Tracker(segment)};
  auto& cw = w.OpenColumn(kGeometryId, col.Type(), {.row_group_size = 128});
  irs::ColumnSource from{col, ctx};
  ASSERT_TRUE(cw.CopyRows(0, from, first, count, [] { return true; }));
  w.Commit(0);
  dir.Seal(segment, *w.TakeReader());
}

TEST_F(ColumnValuesTest, GeometryMergeCopiesFinishedRowGroups) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "src", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              std::string{kGeometryRowGroups}, /*rg_size=*/128, expected);
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto& col = *src.Column(kGeometryId);
  const auto expect_rows = [&](const irs::ColumnReader& copy,
                               irs::ReadContext& ctx, uint64_t first,
                               uint64_t count) {
    const auto actual = ScanValues(copy, ctx);
    ASSERT_EQ(actual.size(), count);
    for (uint64_t i = 0; i < count; ++i) {
      ExpectSameGeometry(expected[first + i], actual[i], first + i);
    }
  };

  CopyGeometry(dir, "whole", col, src.Ctx(), 0, 800);
  irs::SegmentReader whole = tests::OpenColReader(dir, "whole");
  EXPECT_EQ(StoredLayout(*whole.Column(kGeometryId)), StoredLayout(col));
  expect_rows(*whole.Column(kGeometryId), whole.Ctx(), 0, 800);

  CopyGeometry(dir, "part", col, src.Ctx(), 130, 570);
  irs::SegmentReader part = tests::OpenColReader(dir, "part");
  expect_rows(*part.Column(kGeometryId), part.Ctx(), 130, 570);

  SetGeometryShreddingSize(-1);
  CopyGeometry(dir, "off", col, src.Ctx(), 0, 800);
  irs::SegmentReader off = tests::OpenColReader(dir, "off");
  EXPECT_EQ(StoredLayout(*off.Column(kGeometryId)), StoredLayout(col));
  expect_rows(*off.Column(kGeometryId), off.Ctx(), 0, 800);

  SetGeometryShreddingSize(0);
  duckdb::Connection con;
  ASSERT_FALSE(con.Query("SET force_compression = 'uncompressed'")->HasError());
  CopyGeometry(dir, "forced", col, src.Ctx(), 0, 800);
  con.Query("SET force_compression = 'auto'");
  irs::SegmentReader forced = tests::OpenColReader(dir, "forced");
  EXPECT_EQ(GeometryParts(*forced.Column(kGeometryId)), GeometryParts(col));
  for (const auto& block : StoredLayout(*forced.Column(kGeometryId))) {
    EXPECT_TRUE(block.contains("Uncompressed") || block.contains("Constant") ||
                block.contains("Empty") || block.contains("zone"))
      << block;
  }
  expect_rows(*forced.Column(kGeometryId), forced.Ctx(), 0, 800);
}

TEST_F(ColumnValuesTest, GeometryCopyStopsWhenAMergeIsCancelled) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "src", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              std::string{kGeometryRowGroups}, /*rg_size=*/128, expected);
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto& col = *src.Column(kGeometryId);
  struct Rows {
    uint64_t first;
    uint64_t count;
    int steps;
  };
  for (const auto& rows :
       {Rows{0, 800, 20}, Rows{300, 212, 2}, Rows{0, 100, 1}}) {
    SCOPED_TRACE(rows.first);
    int allowed = 0;
    for (bool done = false; !done; ++allowed) {
      int calls = 0;
      irs::ColWriter w{dir.Tracker(absl::StrCat("stop", allowed))};
      auto& cw = w.OpenColumn(kGeometryId, col.Type(), {.row_group_size = 256});
      irs::ColumnSource from{col, src.Ctx()};
      done = cw.CopyRows(0, from, rows.first, rows.count,
                         [&] { return calls++ < allowed; });
      EXPECT_EQ(calls, done ? allowed : allowed + 1);
    }
    EXPECT_GT(allowed, rows.steps);
  }
}

TEST_F(ColumnValuesTest, GeometryBlocksAreCopiedOnlyWhenNothingChanges) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto type = duckdb::LogicalType::GEOMETRY();
  std::vector<duckdb::Value> ignored;
  WriteViaSql(dir, "nulls", kGeometryId, type,
              "SELECT CASE WHEN i % 3 > 0 THEN printf('POINT (%d 1)', i) "
              "END::GEOMETRY FROM range(256) t(i)",
              /*rg_size=*/128, ignored);
  irs::SegmentReader nulls = tests::OpenColReader(dir, "nulls");
  const auto& col = *nulls.Column(kGeometryId);
  const auto copies = [&](irs::ColumnWriterOptions options) {
    return irs::ColumnWriter::CopiesBlocks(col, type, options);
  };
  EXPECT_TRUE(copies({}));
  EXPECT_FALSE(copies({.skip_validity = true}));
  EXPECT_FALSE(copies({.distinct = irs::DistinctStats::Exact}));

  WriteViaSql(dir, "full", kGeometryId, type,
              "SELECT printf('POINT (%d 1)', i)::GEOMETRY FROM range(256) t(i)",
              /*rg_size=*/128, ignored);
  irs::SegmentReader full = tests::OpenColReader(dir, "full");
  EXPECT_TRUE(irs::ColumnWriter::CopiesBlocks(*full.Column(kGeometryId), type,
                                              {.skip_validity = true}));
}

TEST_F(ColumnValuesTest, GeometryRowGroupsOfRepeatedShapesStayBinary) {
  SetGeometryShreddingSize(0);
  struct Case {
    std::string_view name;
    std::string_view shape;
    uint32_t rows;
    bool shreds;
  };
  constexpr std::array kCases = {
    Case{"every shape once", "printf('POINT (%d 1)', i)", 128, true},
    Case{"every shape twice", "printf('POINT (%d 1)', i // 2)", 128, false},
    Case{"two of three", "printf('POINT (%d 1)', i - (i % 3 = 1)::INT)", 128,
         true},
    Case{"one shape", "'LINESTRING (0 0, 1 1)'", 128, false},
    Case{"one row", "'LINESTRING (0 0, 1 1)'", 1, true},
    Case{"NULLs and one shape", "CASE WHEN i = 7 THEN 'POINT (1 1)' END", 128,
         false},
    Case{"mostly NULL",
         "CASE WHEN i % 3 = 0 THEN printf('POINT (%d 1)', i) END", 128, false},
    Case{"a third NULL",
         "CASE WHEN i % 3 > 0 THEN printf('POINT (%d 1)', i) END", 128, true},
    Case{"a chunk of NULLs first",
         "CASE WHEN i >= 2048 THEN printf('POINT (%d 1)', i) END", 10240, true},
    Case{"distinct shapes first", "printf('POINT (%d 1)', least(i, 2047))",
         10240, false},
    Case{"distinct collections",
         "printf('GEOMETRYCOLLECTION (POINT (%d 1))', i)", 128, false},
    Case{"many, every shape once", "printf('POINT (%d 1)', i)", 30000, true},
    Case{"many, in batches of the same 20000",
         "printf('POINT (%d 1)', i % 20000)", 30000, true},
    Case{"many, in batches of the same 8000",
         "printf('POINT (%d 1)', i % 8000)", 30000, false},
    Case{"many, in runs of four", "printf('POINT (%d 1)', i // 4)", 30000,
         false},
    Case{
      "many, a fifth of them the same",
      "CASE WHEN i % 5 = 0 THEN 'POINT (0 0)' ELSE printf('POINT (%d 1)', i) "
      "END",
      30000, true},
    Case{"many, whole coordinates",
         "printf('LINESTRING (%d %d, %d %d, %d %d, %d %d)', i % 1000, "
         "i // 1000, i % 1000 + 1, i // 1000, i % 1000 + 1, i // 1000 + 1, "
         "i % 1000, i // 1000 + 1)",
         100000, true},
    Case{"many, ten shapes", "printf('LINESTRING (0 0, %d 1)', i % 10)", 30000,
         false},
  };
  for (const auto& c : kCases) {
    SCOPED_TRACE(c.name);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::vector<duckdb::Value> expected;
    WriteViaSql(dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
                absl::StrCat("SELECT (", c.shape, ")::GEOMETRY FROM range(",
                             c.rows, ") t(i)"),
                /*rg_size=*/c.rows, expected);
    irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
    const auto& col = *r.Column(kGeometryId);
    EXPECT_EQ(col.ShreddedGeometry() != nullptr, c.shreds);
    const auto actual = ScanValues(col, r.Ctx());
    ASSERT_EQ(actual.size(), expected.size());
    for (uint64_t i = 0; i < expected.size(); ++i) {
      ExpectSameGeometry(expected[i], actual[i], i);
    }
  }
}

TEST_F(ColumnValuesTest, GeometryMergesOfLayoutsShareTheWidestOne) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  const std::array kSources = {
    "printf('POINT (%d 1)', i)",
    "printf('POLYGON ((0 0, %d 0, 1 1, 0 0))', i)",
    "CASE WHEN i % 2 = 0 THEN printf('LINESTRING Z (0 0 1, %d 1 2)', i) END",
    "CASE WHEN i % 2 = 0 THEN printf('GEOMETRYCOLLECTION (POINT (%d 1))', i) "
    "ELSE printf('MULTIPOLYGON (((0 0, %d 0, 2 2, 0 0)))', i) END",
  };
  irs::ColWriter w{dir.Tracker("dst")};
  auto& cw = w.OpenColumn(kGeometryId, duckdb::LogicalType::GEOMETRY(), {});
  uint64_t at = 0;
  for (size_t i = 0; i != kSources.size(); ++i) {
    const auto name = absl::StrCat("src", i);
    WriteViaSql(dir, name, kGeometryId, duckdb::LogicalType::GEOMETRY(),
                absl::StrCat("SELECT (", kSources[i],
                             ")::GEOMETRY FROM range(100) t(i) ORDER BY i"),
                /*rg_size=*/128, expected);
    irs::SegmentReader src = tests::OpenColReader(dir, name);
    const auto& col = *src.Column(kGeometryId);
    ASSERT_NE(col.ShreddedGeometry(), nullptr) << name;
    auto state = col.InitScan(src.Ctx());
    duckdb::Vector rows{col.Type(), STANDARD_VECTOR_SIZE};
    col.Scan(state, rows, 100);
    EXPECT_EQ(rows.GetVectorType(), duckdb::VectorType::SHREDDED_VECTOR);
    cw.Append(at, rows, 100);
    at += 100;
  }
  w.Commit(0);
  dir.Seal("dst", *w.TakeReader());
  irs::SegmentReader dst = tests::OpenColReader(dir, "dst");
  const auto& col = *dst.Column(kGeometryId);
  const std::vector<GeometryPart> parts{
    {1, 0, duckdb::LogicalType::GEOMETRY()},
    {2, 0, ShapeType(3, duckdb::VertexType::XYZ)},
    {3, 0, duckdb::LogicalType::UTINYINT},
  };
  EXPECT_EQ(GeometryParts(col), parts);
  const auto actual = ScanValues(col, dst.Ctx());
  ASSERT_EQ(actual.size(), expected.size());
  for (size_t i = 0; i != actual.size(); ++i) {
    ExpectSameGeometry(expected[i], actual[i], i);
  }
}

TEST_F(ColumnValuesTest, GeometryMergesOfShapesKeepRepeatedOnesBinary) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "src", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              "SELECT printf('LINESTRING (0 0, %d 1)', i)::GEOMETRY "
              "FROM range(100) t(i)",
              /*rg_size=*/128, expected);
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto& lines = *src.Column(kGeometryId);
  ASSERT_NE(lines.ShreddedGeometry(), nullptr);
  for (const size_t copies : {1, 2}) {
    SCOPED_TRACE(copies);
    const auto name = absl::StrCat("copies", copies);
    {
      irs::ColWriter w{dir.Tracker(name)};
      auto& cw = w.OpenColumn(kGeometryId, duckdb::LogicalType::GEOMETRY(), {});
      for (size_t i = 0; i != copies; ++i) {
        auto state = lines.InitScan(src.Ctx());
        duckdb::Vector rows{lines.Type(), STANDARD_VECTOR_SIZE};
        lines.Scan(state, rows, 100);
        ASSERT_EQ(rows.GetVectorType(), duckdb::VectorType::SHREDDED_VECTOR);
        cw.Append(rows, 100);
      }
      w.Commit(0);
      dir.Seal(name, *w.TakeReader());
    }
    irs::SegmentReader r = tests::OpenColReader(dir, name);
    const auto& col = *r.Column(kGeometryId);
    EXPECT_EQ(col.ShreddedGeometry() != nullptr, copies == 1);
    const auto actual = ScanValues(col, r.Ctx());
    ASSERT_EQ(actual.size(), 100 * copies);
    for (size_t i = 0; i < actual.size(); ++i) {
      ExpectSameGeometry(expected[i % 100], actual[i], i);
    }
  }
}

TEST_F(ColumnValuesTest, EmptyListsFarApartGatherNothing) {
  struct Case {
    std::string_view list;
    std::vector<uint64_t> rows;
  };
  const std::vector<Case> cases{
    {"CASE WHEN i % 4096 = 5 THEN [] ELSE [i, i + 1] END", {5, 4101, 8197}},
    {"CASE WHEN i = 5000 THEN [] ELSE range(i, i + 100) END",
     {0, 1000, 5000, 9000}},
  };
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);
  for (const auto& c : cases) {
    SCOPED_TRACE(c.list);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::vector<duckdb::Value> expected;
    WriteViaSql(dir, "lists", 40, type,
                absl::StrCat("SELECT (", c.list,
                             ")::BIGINT[] FROM range(12000) t(i) ORDER BY i"),
                /*rg_size=*/4096, expected);
    ASSERT_FALSE(HasFatalFailure());
    irs::SegmentReader r = tests::OpenColReader(dir, "lists");
    const auto& col = *r.Column(40);
    auto state = col.InitScan(r.Ctx());
    duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (size_t i = 0; i != c.rows.size(); ++i) {
      sel.set_index(i, c.rows[i] - c.rows[0]);
    }
    col.GatherScatter(state, c.rows[0], sel, c.rows.size(), out, 0);
    for (size_t i = 0; i != c.rows.size(); ++i) {
      EXPECT_EQ(expected[c.rows[i]].ToString(), out.GetValue(i).ToString());
    }
  }
}

TEST_F(ColumnValuesTest, ListsFarApartGatherOneByOne) {
  const auto number = duckdb::LogicalType::BIGINT;
  const auto real = duckdb::LogicalType::DOUBLE;
  const auto text = duckdb::LogicalType::VARCHAR;
  struct Case {
    std::string_view name;
    duckdb::LogicalType element;
    std::string_view list;
  };
  const std::vector<Case> cases{
    {"short", number, "[i, -i, i * 7]"},
    {"empty and short", number, "range(i, i + i % 4)"},
    {"long", number, "range(i, i + 100 + i % 50)"},
    {"text", text, "['row ' || i, 'a longer value of row ' || i]"},
    {"nested", duckdb::LogicalType::LIST(real),
     "[[i / 8, i], [], [i * 3.25, i + 0.5, -i]]"},
    {"structs", duckdb::LogicalType::STRUCT({{"x", real}, {"y", text}}),
     "[{'x': i / 4, 'y': 'name ' || i}, {'x': -i, 'y': NULL}]"},
    {"some NULL", number, "CASE WHEN i % 3 > 0 THEN [i, NULL, 5] END"},
    {"some repeated", number,
     "CASE WHEN i % 7 = 0 THEN [1, 2, 3] ELSE [i, i + 1] END"},
  };
  constexpr uint64_t kRows = 40000;
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::vector<duckdb::Value> expected;
    const auto type = duckdb::LogicalType::LIST(c.element);
    WriteViaSql(dir, "lists", 40, type,
                absl::StrCat("SELECT (", c.list, ")::", type.ToString(),
                             " FROM range(", kRows, ") t(i) ORDER BY i"),
                /*rg_size=*/kRows, expected);
    ASSERT_FALSE(HasFatalFailure());
    irs::SegmentReader r = tests::OpenColReader(dir, "lists");
    const auto& col = *r.Column(40);
    std::mt19937 rng{3};
    for (const uint32_t gap : {17, 40, 1000, 9000}) {
      SCOPED_TRACE(gap);
      auto state = col.InitScan(r.Ctx());
      for (uint64_t row = rng() % gap; row < kRows;) {
        std::vector<uint64_t> rows;
        const auto hits = 1 + rng() % 60;
        for (; rows.size() != hits && row < kRows;
             row += rng() % 9 == 0 ? 1 : gap + rng() % gap) {
          rows.push_back(row);
        }
        const auto half = static_cast<duckdb::idx_t>(rows.size() / 2);
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        for (size_t i = 0; i != rows.size(); ++i) {
          sel.set_index(i, rows[i] - rows[0]);
        }
        duckdb::SelectionVector rest{STANDARD_VECTOR_SIZE};
        for (size_t i = half; i != rows.size(); ++i) {
          rest.set_index(i - half, rows[i] - rows[0]);
        }
        duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
        if (half != 0) {
          col.GatherScatter(state, rows[0], sel, half, out, 0);
        }
        col.GatherScatter(state, rows[0], rest, rows.size() - half, out, half);
        for (size_t i = 0; i != rows.size(); ++i) {
          ASSERT_EQ(expected[rows[i]].ToString(), out.GetValue(i).ToString())
            << "row " << rows[i];
        }
      }
    }
  }
}

// Row groups of 3000: lines with NULLs of which a third repeat the line before
// them, ten points and lines in WKB, and points.
constexpr std::string_view kNumbersBesideBlobs = R"(
SELECT (CASE
  WHEN i % 11 = 5 THEN NULL
  WHEN i < 3000 THEN printf('LINESTRING (0 0, %d 1)', i - (i % 3 = 1)::INT)
  WHEN i < 6000 THEN
    printf(CASE WHEN i % 2 = 0 THEN 'POINT (%d 1)'
                ELSE 'LINESTRING (0 0, %d 1)' END, i % 10)
  ELSE printf('POINT (%d %d)', i, -i)
END)::GEOMETRY FROM range(9000) t(i) ORDER BY i)";

TEST_F(ColumnValuesTest, GeometryPointReadsInAnyOrder) {
  struct Case {
    std::string_view name;
    std::string_view sql;
    uint32_t rg_size;
  };
  const std::vector<Case> cases{
    {"every shape", kGeometryRowGroups, 128},
    {"lines beside blobs", kNumbersBesideBlobs, 3000},
    {"long lines",
     "SELECT CASE WHEN i % 5 = 4 THEN NULL ELSE ('LINESTRING (' || "
     "(SELECT string_agg((i * 7 + v) || ' ' || (v / 4), ', ' ORDER BY v) "
     "FROM range(2 + (i % 3) * 3000) p(v)) || ')')::GEOMETRY END "
     "FROM range(40) t(i)",
     40},
    {"polygons with holes",
     "SELECT CASE WHEN i % 6 = 0 THEN "
     "'POLYGON ((0 0, 9 0, 9 9, 0 0), (1 1, 2 1, 2 2, 1 1))' "
     "ELSE printf('POLYGON ((0 0, %d 0, 9 9, 0 0), (1 1, 2 1, %d 2, 1 1))', "
     "i, i) END::GEOMETRY FROM range(6000) t(i) ORDER BY i",
     3000},
  };
  SetGeometryShreddingSize(0);
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::vector<duckdb::Value> expected;
    WriteViaSql(dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
                std::string{c.sql}, c.rg_size, expected);
    ASSERT_FALSE(HasFatalFailure());
    irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
    const auto& col = *r.Column(kGeometryId);
    ASSERT_NE(col.ShreddedGeometry(), nullptr);

    std::vector<uint64_t> rows(expected.size());
    absl::c_iota(rows, 0);
    std::mt19937 rng{5};
    absl::c_shuffle(rows, rng);
    irs::ColumnReader::PointReader reader{r, col, true};
    irs::ColumnReader::PointReader nulls{r, col, true};
    duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
    duckdb::Vector scratch{col.Type(), STANDARD_VECTOR_SIZE};
    for (size_t i = 0; i != rows.size(); ++i) {
      const auto row = rows[i];
      const auto at = i % 3;
      const bool valid = !expected[row].IsNull();
      ASSERT_EQ(nulls.ValidRow(row, scratch), valid) << "row " << row;
      ASSERT_EQ(reader.FetchRow(row, out, at), valid) << "row " << row;
      if (valid) {
        ExpectSameGeometry(expected[row], out.GetValue(at), row);
      }
    }
    for (const uint32_t gap : {1, 7, 300}) {
      SCOPED_TRACE(gap);
      constexpr size_t kAt = 2;
      std::vector<irs::doc_id_t> docs;
      for (uint64_t row = 1; row < expected.size() + 5;) {
        docs.clear();
        for (; docs.size() != 100 && row < expected.size() + 5;
             row += 1 + rng() % gap) {
          docs.push_back(row);
        }
        duckdb::Vector batch{col.Type(), STANDARD_VECTOR_SIZE};
        reader.FetchRows(docs, batch, kAt);
        for (size_t i = 0; i != docs.size(); ++i) {
          const auto value = batch.GetValue(kAt + i);
          if (static_cast<size_t>(docs[i]) >= expected.size()) {
            EXPECT_TRUE(value.IsNull());
          } else {
            ExpectSameGeometry(expected[docs[i]], value, docs[i]);
          }
        }
      }
    }
  }
}

TEST_F(ColumnValuesTest, GeometryGathersMatchScansAtEveryDensity) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              std::string{kNumbersBesideBlobs}, /*rg_size=*/3000, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
  const auto& col = *r.Column(kGeometryId);
  ASSERT_EQ(GeometryParts(col).size(), 3u);

  const auto type = duckdb::LogicalType::GEOMETRY();
  std::mt19937 rng{11};
  for (const uint32_t one_in : {1, 2, 5, 40, 300}) {
    SCOPED_TRACE(one_in);
    for (const bool dense : {false, true}) {
      SCOPED_TRACE(dense);
      auto state = col.InitScan(r.Ctx());
      for (uint64_t anchor = 0; anchor < 9000; anchor += STANDARD_VECTOR_SIZE) {
        const auto span =
          std::min<duckdb::idx_t>(9000 - anchor, STANDARD_VECTOR_SIZE);
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        duckdb::idx_t hits = 0;
        for (duckdb::idx_t i = 0; i != span; ++i) {
          if (rng() % one_in == 0) {
            sel.set_index(hits++, i);
          }
        }
        if (hits == 0) {
          continue;
        }
        duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
        const duckdb::idx_t at =
          dense ? 0 : (hits + 3 <= STANDARD_VECTOR_SIZE ? 3 : 0);
        if (dense) {
          col.GatherDense(state, anchor, sel, hits, span, out);
        } else {
          col.GatherScatter(state, anchor, sel, hits, out, at);
        }
        for (duckdb::idx_t i = 0; i != hits; ++i) {
          const auto row = anchor + sel.get_index(i);
          ExpectSameGeometry(expected[row], out.GetValue(at + i), row);
        }
      }
    }
  }
}

TEST_F(ColumnValuesTest, BinaryGeometryBesideShreddedKeepsItsDictionary) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              std::string{kNumbersBesideBlobs}, /*rg_size=*/3000, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
  const auto& col = *r.Column(kGeometryId);
  ASSERT_NE(col.ShreddedGeometry(), nullptr);
  auto state = col.InitScan(r.Ctx());
  col.Skip(state, 3000);
  duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
  col.Scan(state, out, STANDARD_VECTOR_SIZE);
  EXPECT_EQ(out.GetVectorType(), duckdb::VectorType::DICTIONARY_VECTOR);
  for (duckdb::idx_t i = 0; i != STANDARD_VECTOR_SIZE; ++i) {
    ExpectSameGeometry(expected[3000 + i], out.GetValue(i), 3000 + i);
  }
}

TEST_F(ColumnValuesTest, GeometryNullChecksReadNoCoordinates) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
    "SELECT CASE WHEN i % 10 > 0 OR i // 2048 = 1 THEN "
    "printf('LINESTRING (0 0, %d 1)', i - (i % 3 = 1)::INT)::GEOMETRY "
    "END FROM range(8192) t(i) ORDER BY i",
    /*rg_size=*/2048, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
  const auto& col = *r.Column(kGeometryId);
  ASSERT_EQ(GeometryParts(col).size(), 4u);

  for (const auto kind :
       {irs::NullCheckKind::IsNull, irs::NullCheckKind::IsNotNull}) {
    const bool wants_null = kind == irs::NullCheckKind::IsNull;
    SCOPED_TRACE(wants_null);
    const auto filter = tests::NullChecked(wants_null);
    const auto filter_state = filter.State();
    auto state = col.InitScan(r.Ctx());
    for (uint64_t anchor = 0; anchor < 8192; anchor += STANDARD_VECTOR_SIZE) {
      SCOPED_TRACE(anchor);
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::Vector scratch{col.Type(), STANDARD_VECTOR_SIZE};
      const auto kept =
        col.GatherFilter(state, anchor, STANDARD_VECTOR_SIZE, sel,
                         STANDARD_VECTOR_SIZE, *filter_state, kind, scratch);
      std::vector<uint64_t> actual;
      for (duckdb::idx_t i = 0; i != kept; ++i) {
        actual.push_back(anchor + sel.get_index(i));
      }
      std::vector<uint64_t> wanted;
      for (auto row = anchor; row != anchor + STANDARD_VECTOR_SIZE; ++row) {
        if (expected[row].IsNull() == wants_null) {
          wanted.push_back(row);
        }
      }
      EXPECT_EQ(actual, wanted);
      const auto rg = anchor / 2048;
      EXPECT_EQ(state.row_groups->rgs[rg].shredded, nullptr);
      for (size_t passed = 0; passed != rg; ++passed) {
        EXPECT_EQ(state.row_groups->rgs[passed].nulls, nullptr);
      }
    }
  }
}

struct ListedBlocks {
  uint64_t end;
  std::vector<std::pair<uint64_t, uint64_t>> ranges;
  bool operator==(const ListedBlocks&) const = default;
};

ListedBlocks BlocksOfRows(const irs::ColumnReader& col, uint64_t first,
                          uint64_t last) {
  std::vector<duckdb::FileRange> ranges;
  ListedBlocks out{.end = col.CollectBlocks(first, last, ranges)};
  for (const auto& range : ranges) {
    out.ranges.emplace_back(range.offset, range.size);
  }
  return out;
}

TEST_F(ColumnValuesTest, GeometryBlocksOfARangeEndWithTheirLastBlock) {
  SetGeometryShreddingSize(0);
  constexpr uint64_t kRows = 40000;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
    absl::StrCat("SELECT printf('POINT (%d %d)', i, -i)::GEOMETRY FROM range(",
                 kRows, ") t(i) ORDER BY i"),
    /*rg_size=*/40960, expected, {.compression = COMPRESSION_UNCOMPRESSED});
  irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
  const auto& col = *r.Column(kGeometryId);
  ASSERT_NE(col.ShreddedGeometry(), nullptr);
  const auto all = BlocksOfRows(col, 0, kRows - 1);
  EXPECT_EQ(all.end, kRows);
  const auto some = BlocksOfRows(col, 0, 99);
  EXPECT_GT(some.end, 99);
  EXPECT_LT(some.end, kRows);
  EXPECT_FALSE(some.ranges.empty());
  EXPECT_LT(some.ranges.size(), all.ranges.size());
  EXPECT_TRUE(BlocksOfRows(col, kRows, kRows + 99).ranges.empty());

  auto state = col.InitScan(r.Ctx());
  duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
  EXPECT_EQ(col.Scan(state, out, 0), 0);
  EXPECT_EQ(col.GatherCursor(state), 0);
}

void AddStoredBlocks(const irs::ColumnReader& col,
                     std::vector<std::pair<uint64_t, uint64_t>>& out) {
  for (const auto& block : col.DataBlocks()) {
    if (block.byte_size != 0) {
      out.emplace_back(block.file_offset, block.byte_size);
    }
  }
  col.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    AddStoredBlocks(sub.column, out);
  });
}

TEST_F(ColumnValuesTest, WholeRowGroupsOfShapesListTheirCoordinates) {
  SetGeometryShreddingSize(0);
  constexpr uint32_t kRgSize = 2048;
  constexpr uint64_t kRows = 2 * kRgSize;
  for (const std::string_view shape :
       {"LINESTRING (%d 0, 1 %d)", "MULTIPOINT (%d 0, 1 %d)",
        "POLYGON ((0 0, 1 %d, %d 2, 0 0))",
        "MULTIPOLYGON (((0 0, 1 %d, %d 2, 0 0)))"}) {
    SCOPED_TRACE(shape);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::vector<duckdb::Value> expected;
    WriteViaSql(dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
                absl::StrCat("SELECT CASE WHEN i % 7 > 0 THEN printf('", shape,
                             "', i, i)::GEOMETRY END FROM range(", kRows,
                             ") t(i) ORDER BY i"),
                kRgSize, expected, {.compression = COMPRESSION_UNCOMPRESSED});
    irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
    const auto& col = *r.Column(kGeometryId);
    ASSERT_NE(col.ShreddedGeometry(), nullptr);
    std::vector<std::pair<uint64_t, uint64_t>> stored;
    AddStoredBlocks(col, stored);
    absl::c_sort(stored);
    auto all = BlocksOfRows(col, 0, kRows - 1);
    EXPECT_EQ(all.end, kRows);
    absl::c_sort(all.ranges);
    EXPECT_EQ(all.ranges, stored);

    const auto first = BlocksOfRows(col, 0, kRgSize - 1);
    const auto second = BlocksOfRows(col, kRgSize, kRows - 1);
    EXPECT_EQ(first.end, kRgSize);
    EXPECT_EQ(second.end, kRows);
    auto both = first.ranges;
    both.append_range(second.ranges);
    irs::containers::SortUnique(both);
    EXPECT_EQ(both, stored);

    EXPECT_LT(BlocksOfRows(col, 0, 99).ranges.size(), first.ranges.size());
    EXPECT_LT(BlocksOfRows(col, 1, kRgSize - 1).ranges.size(),
              first.ranges.size());
  }
}

TEST_F(ColumnValuesTest, UpdatedColumnsListTheBlocksOfTheirBase) {
  SetGeometryShreddingSize(0);
  struct Case {
    duckdb::LogicalType type;
    std::string sql;
    uint32_t rg_size;
  };
  const std::vector<Case> cases{
    {duckdb::LogicalType::GEOMETRY(), std::string{kGeometryRowGroups}, 128},
    {duckdb::LogicalType::BIGINT,
     "SELECT CASE WHEN hash(i) % 3 > 0 THEN i END FROM range(10000) t(i) ORDER "
     "BY i",
     4096},
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.type.ToString());
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::vector<duckdb::Value> expected;
    WriteViaSql(dir, "seg", kGeometryId, c.type, c.sql, c.rg_size, expected);
    irs::SegmentReader r = tests::OpenColReader(dir, "seg");
    const auto& col = *r.Column(kGeometryId);
    const irs::PatchedColumnReader patched{
      col, MergePatch(nullptr, c.type, {140},
                      [&](uint64_t) { return duckdb::Value{c.type}; })};
    EXPECT_EQ(patched.PointReadsDecodeFrames(), col.PointReadsDecodeFrames());
    for (const auto& [first, last] :
         {std::pair<uint64_t, uint64_t>{0, 799},
          std::pair<uint64_t, uint64_t>{100, 600},
          std::pair<uint64_t, uint64_t>{140, 140}}) {
      SCOPED_TRACE(first);
      const auto listed = BlocksOfRows(col, first, last);
      EXPECT_FALSE(listed.ranges.empty());
      EXPECT_EQ(BlocksOfRows(patched, first, last), listed);
    }
  }
}

TEST_F(ColumnValuesTest, GeometryReadsReleasePassedRowGroups) {
  SetGeometryShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "gseg", kGeometryId, duckdb::LogicalType::GEOMETRY(),
              "SELECT printf('POINT (%d %d)', i, -i)::GEOMETRY "
              "FROM range(4096) t(i) ORDER BY i",
              /*rg_size=*/256, expected);
  irs::SegmentReader r = tests::OpenColReader(dir, "gseg");
  const auto& col = *r.Column(kGeometryId);
  const auto open = [](const irs::ColumnReader::ScanState& state) {
    return absl::c_count_if(state.row_groups->rgs, [](const auto& rg) {
      return rg.shredded != nullptr;
    });
  };
  duckdb::Vector scanned{col.Type(), STANDARD_VECTOR_SIZE};
  duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
  auto scan = col.InitScan(r.Ctx());
  auto gather = col.InitScan(r.Ctx());
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  sel.set_index(0, 7);
  irs::ColumnReader::PointReader reader{r, col};
  for (uint64_t first = 0; first != 4096; first += 128) {
    col.Scan(scan, scanned, 128);
    EXPECT_EQ(open(scan), 1);
    col.GatherScatter(gather, first, sel, 1, out, 0);
    EXPECT_LE(open(gather), 2);
    ExpectSameGeometry(expected[first + 7], out.GetValue(0), first + 7);
    ASSERT_TRUE(reader.FetchRow(first, out, 0));
    ExpectSameGeometry(expected[first], out.GetValue(0), first);
  }
}

TEST_F(ColumnValuesTest, RowGroupColumnsWithoutTheirOwnZonesAnswerForAllRows) {
  SetShreddingSize(0);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> ignored;
  WriteVariantViaSql(dir, "vseg", /*id=*/37,
                     "SELECT {'a': i}::VARIANT FROM range(300) t(i)",
                     /*rg_size=*/128, ignored);
  irs::SegmentReader r = tests::OpenColReader(dir, "vseg");
  const auto& col = *r.Column(37);
  const auto zone = col.ZoneAt(200, {});
  EXPECT_EQ(zone.begin, 0u);
  EXPECT_EQ(zone.end, 300u);
  EXPECT_EQ(zone.statistics, &col.MergedStatistics());
}

TEST_F(ColumnValuesTest, PartOfARowGroupCopiesTheBlocksInsideIt) {
  constexpr irs::field_id kId = 1;
  constexpr uint32_t kRgSize = 102400;
  constexpr uint64_t kRows = kRgSize + 5000;
  constexpr uint64_t kFirst = 100;
  constexpr uint64_t kCount = 99000;
  const auto type = duckdb::LogicalType::BIGINT;
  const irs::ColumnWriterOptions options{
    .row_group_size = kRgSize, .compression = COMPRESSION_UNCOMPRESSED};
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  WriteViaSql(dir, "src", kId, type,
              absl::StrCat("SELECT CASE WHEN i < ", kRgSize,
                           " OR i % 3 > 0 THEN (i * 5 + 1)::BIGINT END "
                           "FROM range(",
                           kRows, ") t(i) ORDER BY i"),
              kRgSize, expected, options);
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto& source = *src.Column(kId);
  const auto blocks = source.DataBlocks();
  ASSERT_EQ(blocks.size(), 5);
  ASSERT_NE(source.Validity(), nullptr);
  ASSERT_EQ(source.Validity()->DataBlocks().size(), 2);
  int allowed = 0;
  std::string last;
  for (bool done = false; !done; ++allowed) {
    last = absl::StrCat("dst", allowed);
    int calls = 0;
    irs::ColWriter w{dir.Tracker(last)};
    auto& cw = w.OpenColumn(kId, type, options);
    irs::ColumnSource from{source, src.Ctx()};
    done =
      cw.CopyRows(0, from, kFirst, kCount, [&] { return calls++ < allowed; });
    EXPECT_EQ(calls, done ? allowed : allowed + 1);
    if (done) {
      w.Commit(0);
      dir.Seal(last, *w.TakeReader());
    }
  }
  irs::SegmentReader dst = tests::OpenColReader(dir, last);
  const auto& col = *dst.Column(kId);
  ASSERT_EQ(col.RowCount(), kCount);
  EXPECT_FALSE(col.MergedStatistics().CanHaveNull());
  const auto copied = col.DataBlocks();
  ASSERT_EQ(copied.size(), 4);
  for (const size_t b : {1, 2}) {
    EXPECT_EQ(copied[b].tuple_count, blocks[b].tuple_count);
    EXPECT_EQ(copied[b].byte_size, blocks[b].byte_size);
  }
  const auto values = ScanValues(col, dst.Ctx());
  for (uint64_t row = 0; row != kCount; ++row) {
    ASSERT_EQ(values[row], expected[kFirst + row]) << row;
  }
}

TEST_F(ColumnValuesTest, ArraysCopyOnlyElementBlocksThatHoldTheirValues) {
  constexpr irs::field_id kId = 1;
  const auto type = duckdb::LogicalType::ARRAY(duckdb::LogicalType::VARCHAR, 2);
  for (const auto& [compression, copies] :
       {std::pair{COMPRESSION_AUTO, true},
        std::pair{COMPRESSION_UNCOMPRESSED, false}}) {
    SCOPED_TRACE(copies);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::vector<duckdb::Value> expected;
    WriteViaSql(dir, "src", kId, type,
                "SELECT ['long-enough-' || i, 'b' || i]::VARCHAR[2] "
                "FROM range(5000) t(i) ORDER BY i",
                /*rg_size=*/4096, expected, {.compression = compression});
    irs::SegmentReader src = tests::OpenColReader(dir, "src");
    EXPECT_EQ(irs::ColumnWriter::CopiesBlocks(*src.Column(kId), type,
                                              {.compression = compression}),
              copies);
  }
}

}  // namespace
