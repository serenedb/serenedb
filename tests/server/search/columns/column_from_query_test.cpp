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
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/dictionary_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/formats/column/codecs/numeric/numeric_layout.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/internal/gather_arms.hpp>
#include <iresearch/formats/column/merge.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/merge/merge_item.hpp>
#include <iresearch/index/merge/merge_memory.hpp>
#include <iresearch/index/merge/merge_order.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <memory>
#include <numeric>
#include <random>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "app/embedded.h"
#include "database_dir.h"
#include "formats/column/support/column_values.hpp"
#include "index/merge/support/parallel_merge.hpp"

namespace sdb::test {
namespace {

using namespace ::tests::column_values;
using enum duckdb::CompressionType;

class ColumnFromQueryTest : public ::testing::Test {
 protected:
  duckdb::DatabaseInstance& Db() { return *_db.instance; }
  duckdb::DuckDB _db = app::NewInstance();
};

void WriteViaSql(duckdb::DatabaseInstance& db, const tests::IndexDir& dir,
                 std::string_view segment, irs::field_id id,
                 const duckdb::LogicalType& type, const std::string& sql,
                 uint32_t rg_size, std::vector<duckdb::Value>& expected,
                 irs::ColumnWriterOptions options = {},
                 irs::CodecPolicy policy = {}) {
  irs::ColWriter w{dir.Buffers(), dir.Tracker(segment),
                   options.codec_params.tier, std::move(policy)};
  options.row_group_size = rg_size;
  auto& cw = w.OpenColumn(id, type, options);
  duckdb::Connection con{db};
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

void WriteSparseViaSql(duckdb::DatabaseInstance& db, const tests::IndexDir& dir,
                       std::string_view segment, irs::field_id id,
                       const duckdb::LogicalType& type, const std::string& sql,
                       uint32_t rg_size, uint64_t gap,
                       std::vector<duckdb::Value>& expected) {
  irs::ColWriter w{dir.Buffers(), dir.Tracker(segment)};
  auto& cw = w.OpenColumn(id, type, {.row_group_size = rg_size});
  duckdb::Connection con{db};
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

TEST_F(ColumnFromQueryTest, RepeatedMapsAreStoredOnce) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "mseg", 40, type,
              "SELECT CASE WHEN i % 11 = 0 THEN NULL WHEN i % 17 = 0 THEN "
              "map([], [])::MAP(VARCHAR, VARCHAR) ELSE MAP {'service': 'svc-' "
              "|| (i // 997 % 7), 'host': 'h-' || (i % 13), 'env': 'prod'} END "
              "FROM range(20000) t(i)",
              4096, expected);
  ASSERT_EQ(expected.size(), 20000u);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "mseg");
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

TEST_F(ColumnFromQueryTest, RepeatedListsGatherAndSkip) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "lseg", 41, type,
              "SELECT CASE WHEN i % 9 = 0 THEN NULL ELSE ['a' || (i % 5), 'b' "
              "|| (i % 3), repeat('x', (i % 4) * 20)] END FROM range(12000) "
              "t(i)",
              1024, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "lseg");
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

TEST_F(ColumnFromQueryTest, OneRepeatedListAmongUniqueListsScans) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "lseg", 41, type,
              "SELECT CASE WHEN i % 2 = 0 THEN [] ELSE ['value-' || i, 'tail-' "
              "|| (i * 7)] END FROM range(40000) t(i)",
              40000, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "lseg");
  const auto* col = r.Column(41);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  Rows sparse;
  for (uint64_t g = 1; g < 40000; g += 61) {
    sparse.v.push_back(g);
  }
  ExpectGathered(*col, r.Ctx(), expected, sparse, false);
}

TEST_F(ColumnFromQueryTest, RepeatedNestedLists) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT));
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "nseg", 42, type,
              "SELECT CASE WHEN i % 13 = 0 THEN NULL ELSE [[i % 3, i % 2], "
              "[i % 4], []] END FROM range(9000) t(i)",
              2048, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "nseg");
  const auto* col = r.Column(42);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{1, 2, 13, 2047, 2048, 2049, 4500, 8999}}, false);
}

TEST_F(ColumnFromQueryTest, UniqueNestedListsKeepEveryRow) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT));
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "unseg", 47, type,
              "SELECT CASE WHEN i % 11 = 0 THEN NULL ELSE [[i, i * 7], [], "
              "[i % 5]] END FROM range(12000) t(i)",
              4096, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "unseg");
  const auto* col = r.Column(47);
  ASSERT_NE(col, nullptr);
  EXPECT_EQ(col->Child()->RowCount(), ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 11, 4095, 4096, 8191, 11999}}, false);
}

TEST_F(ColumnFromQueryTest, NestedListsKeepEqualComparingIntervalsApart) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::LIST(duckdb::LogicalType::INTERVAL));
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "iseg", 61, type,
              "SELECT CASE i % 3 WHEN 0 THEN [[INTERVAL '1 month']] WHEN 1 "
              "THEN [[INTERVAL '30 days']] ELSE [[INTERVAL '720 hours']] END "
              "FROM range(300) t(i)",
              4096, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "iseg");
  const auto* col = r.Column(61);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnFromQueryTest, ListsInsideStructs) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)},
     {"attrs", duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                        duckdb::LogicalType::VARCHAR)}});
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "sseg", 48, type,
              "SELECT CASE WHEN i % 17 = 0 THEN NULL ELSE {'tags': CASE WHEN "
              "i % 9 = 0 THEN NULL WHEN i < 10000 THEN ['t' || (i % 5), 'x'] "
              "ELSE ['u' || i] END, 'attrs': map_from_entries(list_transform("
              "range(3), lambda k: {'key': 'a' || k, 'value': CASE WHEN i < "
              "10000 THEN 'v' || ((i // 50) % 7) ELSE 'w' || i || k END}))} "
              "END FROM range(20000) t(i)",
              4096, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "sseg");
  const auto* col = r.Column(48);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 20000u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 9, 17, 4095, 4096, 9999, 10000, 19999}}, false);
}

TEST_F(ColumnFromQueryTest, RepeatedMapsWithDistinctStatistics) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::INTEGER);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "hseg", 49, type,
              "SELECT CASE WHEN i % 17 = 0 THEN NULL ELSE map_from_entries("
              "list_transform(range(4), lambda k: {'key': 'k' || k, 'value': "
              "((i // 25) % 40)::INTEGER})) END FROM range(20000) t(i)",
              4096, expected, {.distinct = irs::DistinctStats::Exact});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "hseg");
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

TEST_F(ColumnFromQueryTest, SparseRepeatedMapsPadNulls) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteSparseViaSql(Db(), dir, "pseg", 50, type,
                    "SELECT CASE WHEN i % 29 = 0 THEN NULL ELSE "
                    "map_from_entries(list_transform(range(3), lambda k: "
                    "{'key': 'a' || k, 'value': 'v' || ((i // 40) % 6) || k}))"
                    " END FROM range(12000) t(i)",
                    4096, 1500, expected);
  ASSERT_GT(expected.size(), 12000u);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "pseg");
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

TEST_F(ColumnFromQueryTest, RewrittenRepeatedListsKeepTheirValues) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> source;
  WriteViaSql(Db(), dir, "rsrc", 51, type,
              "SELECT CASE WHEN i % 23 = 0 THEN NULL WHEN i % 31 = 0 THEN "
              "map([], [])::MAP(VARCHAR, VARCHAR) ELSE map_from_entries("
              "list_transform(range(3), lambda k: {'key': 'attr.' || k, "
              "'value': 'v' || ((i // 7) % 50) || '-' || k})) END "
              "FROM range(30000) t(i)",
              8192, source);
  irs::SegmentReader src = irs::tests::OpenColReader(dir, "rsrc");
  const auto* col = src.Column(51);
  ASSERT_NE(col, nullptr);
  for (const bool sliced : {false, true}) {
    SCOPED_TRACE(sliced ? "every other row" : "every row");
    const std::string segment = sliced ? "rdst_sliced" : "rdst";
    std::vector<duckdb::Value> expected;
    {
      irs::ColWriter w{dir.Buffers(), dir.Tracker(segment)};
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
    irs::SegmentReader r = irs::tests::OpenColReader(dir, segment);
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

TEST_F(ColumnFromQueryTest, RewrittenStructsKeepTheirListFieldsDeduplicated) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"id", duckdb::LogicalType::BIGINT},
     {"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)},
     {"attrs", duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                        duckdb::LogicalType::VARCHAR)}});
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> source;
  WriteViaSql(Db(), dir, "ssrc", 51, type,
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
  irs::SegmentReader src = irs::tests::OpenColReader(dir, "ssrc");
  const auto* col = src.Column(51);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->StructFieldCount(), 3u);
  EXPECT_LT(col->StructField(1).Child()->RowCount() * 10, tag_count(source));
  for (const bool sliced : {false, true}) {
    SCOPED_TRACE(sliced ? "every other row" : "every row");
    const std::string segment = sliced ? "sdst_sliced" : "sdst";
    std::vector<duckdb::Value> expected;
    {
      irs::ColWriter w{dir.Buffers(), dir.Tracker(segment)};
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
    irs::SegmentReader r = irs::tests::OpenColReader(dir, segment);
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

TEST_F(ColumnFromQueryTest, RepeatedListsStayDeduplicatedAcrossSplitAppends) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteSparseViaSql(Db(), dir, "split", 51, type,
                    "SELECT CASE WHEN i % 17 = 0 THEN NULL ELSE ['tag.' || (i "
                    "% 3), 'env'] END FROM range(40000) t(i)",
                    8192, 1, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "split");
  const auto* col = r.Column(51);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), expected.size());
  EXPECT_LT(col->Child()->RowCount() * 10, ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnFromQueryTest,
       RewrittenListsKeepTheirValuesAcrossReaderDictionaries) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> source;
  WriteViaSql(Db(), dir, "lsrc", 51, type,
              "SELECT CASE WHEN i % 29 = 0 THEN NULL ELSE ['loc' || (i // 4), "
              "'z'] END FROM range(40000) t(i)",
              8192, source);
  irs::SegmentReader src = irs::tests::OpenColReader(dir, "lsrc");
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
      irs::ColWriter w{dir.Buffers(), dir.Tracker(arm.segment)};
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
    irs::SegmentReader r = irs::tests::OpenColReader(dir, arm.segment);
    const auto* out = r.Column(52);
    ASSERT_NE(out, nullptr);
    ASSERT_EQ(out->RowCount(), source.size());
    ExpectVariantValuesEqual(source, ScanValues(*out, r.Ctx()));
  }
}

TEST_F(ColumnFromQueryTest,
       UncompressedListElementsKeepTheirValuesAcrossScans) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    Db(), dir, "lseg", 41, type,
    "SELECT ['first-' || l || repeat('x', 40), 'second-' || l || repeat('y', "
    "40)] FROM (SELECT 100 * (i // 1024) + i % 100 AS l FROM range(6144) t(i))",
    1024, expected, {.compression = COMPRESSION_UNCOMPRESSED});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "lseg");
  const auto* col = r.Column(41);
  ASSERT_NE(col, nullptr);
  EXPECT_LT(col->Child()->RowCount() * 10, ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnFromQueryTest, RowGroupsWithoutListElementsWriteNoLz4Segment) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "lseg", 41, type,
              "SELECT CASE WHEN i % 3 = 0 THEN NULL WHEN i < 2048 THEN [] ELSE "
              "['tag-' || (i % 7), 'value-' || i] END FROM range(3072) t(i)",
              1024, expected, {.compression = COMPRESSION_LZ4});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "lseg");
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

TEST_F(ColumnFromQueryTest,
       UncompressedNestedListElementsKeepTheirValuesAcrossRereads) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR));
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    Db(), dir, "nseg", 42, type,
    "SELECT [['v-' || (CASE WHEN o < 500 THEN o ELSE (o - 500) * 7 % 500 END) "
    "|| repeat('p', 40)], ['u-' || o || repeat('q', 40)]] FROM (SELECT CASE "
    "WHEN i < 1000 THEN i WHEN i % 2 = 0 THEN i // 2 % 50 ELSE 500 + i // 2 % "
    "50 END AS o FROM range(8192) t(i))",
    8192, expected, {.compression = COMPRESSION_UNCOMPRESSED});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "nseg");
  const auto* col = r.Column(42);
  ASSERT_NE(col, nullptr);
  EXPECT_LT(col->Child()->RowCount() * 4, ElementCount(expected));
  irs::ReadContext ctx{r};
  ctx.SetReadAhead(false);
  ExpectVariantValuesEqual(expected, ScanValues(*col, ctx));
}

TEST_F(ColumnFromQueryTest, SparseListsInsideStructsPadNulls) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)}});
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteSparseViaSql(
    Db(), dir, "sps", 51, type,
    "SELECT CASE WHEN i % 31 = 0 THEN NULL ELSE {'tags': CASE "
    "WHEN i % 11 = 0 THEN NULL WHEN i < 6000 THEN ['t' || (i "
    "% 4), 'x'] ELSE ['u' || i] END} END FROM range(12000) t(i)",
    4096, 1500, expected);
  ASSERT_GT(expected.size(), 12000u);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "sps");
  const auto* col = r.Column(51);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), expected.size());
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1499, 1500, 4095, 4096, 7643, 7644, 8191, 8192, 9143,
                       9144, 12287, 12288, expected.size() - 1}},
                 false);
}

TEST_F(ColumnFromQueryTest, LongListsInsideStructs) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)}});
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "lls", 52, type,
              "SELECT {'tags': CASE WHEN i < 4096 THEN CASE WHEN i % 50 = 0 "
              "THEN list_transform(range(2500), lambda k: 'e' || k) ELSE ['r' "
              "|| (i % 3)] END WHEN i % 7 = 0 THEN list_transform(range(2100 + "
              "i % 5), lambda k: 'u' || i || '-' || k) ELSE ['s' || i] END} "
              "FROM range(8192) t(i)",
              4096, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "lls");
  const auto* col = r.Column(52);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 8192u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(
    *col, r.Ctx(), expected,
    Rows{{0, 1, 50, 51, 2050, 4095, 4096, 4102, 4103, 6146, 8189, 8191}},
    false);
}

TEST_F(ColumnFromQueryTest, UniqueListsKeepEveryRow) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "useg", 43, type,
              "SELECT CASE WHEN i % 7 = 0 THEN NULL ELSE ['u' || i, 'v' || (i "
              "* 31)] END FROM range(10000) t(i)",
              4096, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "useg");
  const auto* col = r.Column(43);
  ASSERT_NE(col, nullptr);
  EXPECT_EQ(col->Child()->RowCount(), ElementCount(expected));
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected, Rows{{1, 7, 8, 4096, 9999}}, false);
}

TEST_F(ColumnFromQueryTest, UniqueListRowGroupsStoreTheirCodesAsSteps) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "sseg", 62, type,
              "SELECT CASE WHEN i % 7 = 0 THEN NULL WHEN i = 11 THEN "
              "[]::VARCHAR[] ELSE ['u' || i, 'v' || (i * 31)] END FROM "
              "range(10000) t(i)",
              4096, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "sseg");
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

TEST_F(ColumnFromQueryTest, ListRowGroupsOfRunsRunLengthEncodeTheirCodes) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "sseg", 62, type,
              "SELECT CASE WHEN i % 500 = 0 THEN NULL WHEN i // 37 = 11 THEN "
              "[]::VARCHAR[] ELSE ['u' || (i // 37), 'v' || ((i // 37) * 31)] "
              "END FROM range(10000) t(i)",
              4096, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "sseg");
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

TEST_F(ColumnFromQueryTest, ListCodesStayConsecutiveOnceDedupTurnsOff) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  irs::ListIngest ingest{type, /*borrow=*/false};
  duckdb::Connection con{Db()};
  auto result = con.Query(
    "SELECT CASE WHEN i % 7 = 0 THEN NULL WHEN i % 13 = 0 THEN "
    "[]::VARCHAR[] ELSE ['u' || i, 'v' || (i * 31)] END FROM range(8192) "
    "t(i)");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  while (auto chunk = result->Fetch()) {
    ingest.Add(chunk->data[0], 0, chunk->size());
    ingest.CheckDistinct();
  }
  const auto parts = ingest.Take();
  const auto& codes = parts.codes;
  ASSERT_EQ(codes.size(), 8192u);
  for (size_t i = STANDARD_VECTOR_SIZE + 1; i < codes.size(); ++i) {
    ASSERT_EQ(codes[i], codes[i - 1] + 1) << "row " << i;
  }
}

TEST_F(ColumnFromQueryTest, RepeatedListRowGroupsKeepTheirCodes) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "kseg", 63, type,
              "SELECT CASE WHEN i < 4096 THEN ['u' || i] ELSE ['r' || (i % 5)] "
              "END FROM range(8192) t(i)",
              4096, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "kseg");
  const auto* col = r.Column(63);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->DataBlocks().size(), 2u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected, Rows{{0, 4095, 4096, 4097, 8191}},
                 false);
}

void WriteCorruptedLists(duckdb::DatabaseInstance& db,
                         const tests::IndexDir& dir, std::string_view segment,
                         irs::field_id id, const duckdb::LogicalType& type,
                         const std::string& sql, uint32_t rg_size,
                         std::span<const uint64_t> stored, size_t word,
                         uint64_t value) {
  std::vector<duckdb::Value> expected;
  WriteViaSql(db, dir, segment, id, type, sql, rg_size, expected, {},
              {.forced = COMPRESSION_UNCOMPRESSED});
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

void ScanCorruptedLists(duckdb::DatabaseInstance& db, std::string_view segment,
                        std::span<const uint64_t> stored, size_t word,
                        uint64_t value, std::string_view error,
                        duckdb::idx_t count = STANDARD_VECTOR_SIZE,
                        duckdb::idx_t offset = 0) {
  constexpr irs::field_id kId = 71;
  const auto dir = DatabaseDir(db, TestEnv::MemoryRoot());
  ASSERT_NO_FATAL_FAILURE(
    WriteCorruptedLists(db, dir, segment, kId,
                        duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
                        "SELECT ['r' || (i % 5), 'x'] FROM range(4096) t(i)",
                        4096, stored, word, value));
  irs::SegmentReader r = irs::tests::OpenColReader(dir, segment);
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  auto state = col->InitScan(r.Ctx());
  duckdb::Vector result{col->Type(), STANDARD_VECTOR_SIZE};
  col->Skip(state, offset);
  try {
    col->Scan(state, result, count);
    ADD_FAILURE() << "the scan accepted a corrupted list";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, ERRCODE_INDEX_CORRUPTED) << e.what();
    EXPECT_EQ(e.message(), error);
  }
}

TEST_F(ColumnFromQueryTest, CorruptedListCodesAreRejected) {
  constexpr uint64_t kCodes[] = {0, 1, 2, 3, 4, 0, 1, 2, 3, 4};
  ScanCorruptedLists(Db(), "cseg", kCodes, 7, 1000,
                     "Corrupted list segment: code out of range");
}

TEST_F(ColumnFromQueryTest, ConsecutiveListCodesPastTheEndsAreRejected) {
  constexpr uint64_t kCodes[] = {0, 1, 2, 3, 4, 0, 1, 2, 3, 4};
  ScanCorruptedLists(Db(), "rseg", kCodes, 5, 5,
                     "Corrupted list segment: code out of range", 6);
}

TEST_F(ColumnFromQueryTest, ListCodeAtTheLimitIsRejected) {
  constexpr uint64_t kCodes[] = {0, 1, 2, 3, 4, 0, 1, 2, 3, 4};
  ScanCorruptedLists(Db(), "lseg", kCodes, 0, UINT64_MAX,
                     "Corrupted list segment: code out of range", 1);
}

TEST_F(ColumnFromQueryTest, CorruptedListEndsAreRejected) {
  constexpr uint64_t kEnds[] = {2, 4, 6, 8, 10};
  ScanCorruptedLists(Db(), "eseg", kEnds, 2, 1,
                     "Corrupted list segment: ends out of order");
}

TEST_F(ColumnFromQueryTest, ListEndsPastTheElementsAreRejected) {
  constexpr uint64_t kEnds[] = {2, 4, 6, 8, 10};
  ScanCorruptedLists(Db(), "pseg", kEnds, 4, 1000,
                     "Corrupted list segment: end out of range");
}

void ReadCorruptedDistinctLists(duckdb::DatabaseInstance& db,
                                std::string_view segment,
                                std::span<const uint64_t> stored, size_t word,
                                uint64_t value, bool gather,
                                std::string_view error) {
  constexpr irs::field_id kId = 71;
  const auto dir = DatabaseDir(db, TestEnv::MemoryRoot());
  ASSERT_NO_FATAL_FAILURE(WriteCorruptedLists(
    db, dir, segment, kId,
    duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER),
    "SELECT range(i * 80, i * 80 + 80)::INTEGER[] FROM range(8192) t(i)", 8192,
    stored, word, value));
  irs::SegmentReader r = irs::tests::OpenColReader(dir, segment);
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  auto state = col->InitScan(r.Ctx());
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  for (duckdb::idx_t i = 0; i < 10; ++i) {
    sel.set_index(i, i * 600);
  }
  duckdb::Vector result{col->Type(), STANDARD_VECTOR_SIZE};
  try {
    if (gather) {
      col->GatherScatter(state, 0, sel, 10, result, 0);
    } else {
      col->Scan(state, result, STANDARD_VECTOR_SIZE);
    }
    ADD_FAILURE() << "the read accepted corrupted list ends";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, ERRCODE_INDEX_CORRUPTED) << e.what();
    EXPECT_EQ(e.message(), error);
  }
}

TEST_F(ColumnFromQueryTest, GatheredListEndsOutOfOrderAreRejected) {
  constexpr uint64_t kEnds[] = {47920, 48000, 48080, 48160, 48240};
  ReadCorruptedDistinctLists(Db(), "gseg", kEnds, 2, 1, true,
                             "Corrupted list segment: ends out of order");
}

TEST_F(ColumnFromQueryTest, GatheredListEndPastTheElementsIsRejected) {
  constexpr uint64_t kEnds[] = {655040, 655120, 655200, 655280, 655360};
  ReadCorruptedDistinctLists(Db(), "hseg", kEnds, 4, uint64_t{1} << 36, true,
                             "Corrupted list segment: end out of range");
}

TEST_F(ColumnFromQueryTest, ScannedDistinctListEndsOutOfOrderAreRejected) {
  constexpr uint64_t kEnds[] = {47920, 48000, 48080, 48160, 48240};
  ReadCorruptedDistinctLists(Db(), "dseg", kEnds, 2, 1, false,
                             "Corrupted list segment: ends out of order");
}

TEST_F(ColumnFromQueryTest, ScannedDistinctListEndPastTheElementsIsRejected) {
  constexpr uint64_t kEnds[] = {163520, 163600, 163680, 163760, 163840};
  ReadCorruptedDistinctLists(Db(), "oseg", kEnds, 4, uint64_t{1} << 36, false,
                             "Corrupted list segment: end out of range");
}

TEST_F(ColumnFromQueryTest, ListEndingBeforeItsStartIsRejected) {
  constexpr uint64_t kEnds[] = {2, 4, 6, 8, 10};
  ScanCorruptedLists(Db(), "sseg", kEnds, 2, 1,
                     "Corrupted list segment: end out of range", 1, 2);
}

TEST_F(ColumnFromQueryTest, ListFooterWithoutEndsIsRejected) {
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "fseg", 1,
              duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER),
              "SELECT [1, 2]", 4096, expected);
  OpenWithCorruptedFooter(dir,
                          "Corrupted list segment: expected elements and ends",
                          [](irs::ColumnMeta& meta) {
                            ASSERT_EQ(meta.children.size(), 2);
                            meta.children.pop_back();
                          });
}

TEST_F(ColumnFromQueryTest, ListsTurningRepetitiveAreDeduplicatedAgain) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    Db(), dir, "aseg", 64, type,
    "SELECT CASE WHEN i % 17 = 0 THEN NULL WHEN i < 4096 THEN ['u' || "
    "i] ELSE ['r' || (i % 5), 'x'] END FROM range(65536) t(i)",
    32768, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "aseg");
  const auto* col = r.Column(64);
  ASSERT_NE(col, nullptr);
  EXPECT_LT(col->Child()->RowCount(), 40000u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 4095, 4096, 4097, 9000, 40000, 65535}}, false);
}

TEST_F(ColumnFromQueryTest, StructListsTurningRepetitiveAreDeduplicatedAgain) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)}});
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "bseg", 65, type,
              "SELECT {'tags': CASE WHEN i % 17 = 0 THEN NULL WHEN i < 4096 "
              "THEN ['u' || i] ELSE ['r' || (i % 5), 'x'] END} FROM "
              "range(32768) t(i)",
              32768, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "bseg");
  const auto* col = r.Column(65);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 4095, 4096, 4097, 9000, 20000, 32767}}, false);
}

TEST_F(ColumnFromQueryTest, RepeatedWideMapsAcrossRowGroups) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "wseg", 44, type,
              "SELECT CASE WHEN i % 101 = 0 THEN NULL WHEN i % 13 = 0 THEN "
              "map([], [])::MAP(VARCHAR, VARCHAR) ELSE map_from_entries("
              "list_transform(range(8), lambda k: {'key': 'attribute.' || k, "
              "'value': 'v' || ((i // 37) % 300) || '-' || k})) END "
              "FROM range(30000) t(i)",
              12288, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "wseg");
  const auto* col = r.Column(44);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 30000u);
  EXPECT_LT(col->Child()->RowCount(), ElementCount(expected) / 10);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 36, 37, 12287, 12288, 29999}}, false);
}

TEST_F(ColumnFromQueryTest, ListsLongerThanAVector) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    Db(), dir, "lseg", 45, type,
    "SELECT CASE WHEN i % 9 = 0 THEN list_transform(range(3000 + i "
    "% 5), lambda k: 'e' || k) WHEN i % 9 = 1 THEN NULL ELSE ['a' || (i "
    "% 4), 'b'] END FROM range(20000) t(i)",
    8192, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "lseg");
  const auto* col = r.Column(45);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected, Rows{{0, 1, 2, 9, 8191, 19998}},
                 false);
}

TEST_F(ColumnFromQueryTest, EmptyMapsOnly) {
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "eseg", 46, type,
              "SELECT CASE WHEN i % 5 = 0 THEN NULL ELSE map([], "
              "[])::MAP(VARCHAR, VARCHAR) END FROM range(10000) t(i)",
              4096, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "eseg");
  const auto* col = r.Column(46);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 10000u);
  EXPECT_EQ(col->Child()->RowCount(), 0u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected, Rows{{0, 1, 4095, 4096, 9999}},
                 false);
}

TEST_F(ColumnFromQueryTest, CollectedBlocksNameEachSharedSymbolTableOnce) {
  constexpr uint32_t kRgSize = 4 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kS = 1;
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    Db(), dir, "seg", kS, duckdb::LogicalType::VARCHAR,
    absl::StrCat("SELECT 'https://example.org/' || (i % 977) || '/item/' || "
                 "(i * 7919 % 100003) || '?ref=' || i FROM range(",
                 kRows, ") t(i)"),
    kRgSize, expected,
    {.compression = COMPRESSION_COL_FSST12,
     .codec_params = {.segment_target = 32 * 1024}});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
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

TEST_F(ColumnFromQueryTest,
       UncompressedStringsScannedForARewriteKeepTheirValues) {
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kS = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "src", kS, type,
              "SELECT CASE WHEN i % 7 = 0 THEN NULL ELSE 'borrowed-' || i || "
              "'-' || repeat('b', 30) END FROM range(10000) t(i)",
              kRgSize, expected, {.compression = COMPRESSION_UNCOMPRESSED});
  irs::SegmentReader src = irs::tests::OpenColReader(dir, "src");
  const auto* col = src.Column(kS);
  ASSERT_NE(col, nullptr);
  ASSERT_TRUE(absl::c_all_of(col->DataBlocks(), [](const auto& block) {
    return block.codec->type == COMPRESSION_UNCOMPRESSED;
  }));
  {
    irs::ColWriter w{dir.Buffers(), dir.Tracker("dst")};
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
    ASSERT_TRUE(w.Commit(0));
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "dst");
  const auto* out = r.Column(kS);
  ASSERT_NE(out, nullptr);
  ExpectVariantValuesEqual(expected, ScanValues(*out, r.Ctx()));
}

TEST_F(ColumnFromQueryTest, GathersOfWindowsPastTheColumnEndKeepItsRows) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 5000;
  constexpr uint64_t kWindows = 4;
  constexpr irs::field_id kS = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "seg", kS, type,
              absl::StrCat("SELECT CASE WHEN i % 11 = 0 THEN NULL ELSE "
                           "'stored-' || (i * 7919 % 1000) || '-' || i END "
                           "FROM range(",
                           kRows, ") t(i)"),
              kRgSize, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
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

TEST_F(ColumnFromQueryTest,
       SelectionsOfDictionaryBlocksIgnoreTheColumnValidity) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 2 * kRgSize;
  constexpr irs::field_id kS = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  const auto values =
    [&](std::string_view segment, duckdb::CompressionType codec,
        std::vector<duckdb::Value>& expected, tests::IndexDir& dir) {
      WriteViaSql(Db(), dir, segment, kS, type,
                  absl::StrCat("SELECT CASE WHEN i % 9 = 0 THEN NULL ELSE "
                               "'tenant-' || (i * 7919 % 40) END FROM range(",
                               kRows, ") t(i)"),
                  kRgSize, expected, {.compression = codec});
    };
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  values("dict", COMPRESSION_DICT_FSST, expected, dir);
  values("plain", COMPRESSION_FSST, expected, dir);
  irs::SegmentReader dict = irs::tests::OpenColReader(dir, "dict");
  irs::SegmentReader plain = irs::tests::OpenColReader(dir, "plain");
  {
    irs::ColWriter w{dir.Buffers(), dir.Tracker("dst")};
    auto& cw = w.OpenColumn(kS, type, {.row_group_size = kRgSize});
    irs::ColumnSource from_dict{*dict.Column(kS), dict.Ctx()};
    ASSERT_TRUE(cw.CopyRows(0, from_dict, 0, kRows, [] { return true; }));
    irs::ColumnSource from_plain{*plain.Column(kS), plain.Ctx()};
    ASSERT_TRUE(cw.CopyRows(kRows, from_plain, 0, kRows, [] { return true; }));
    ASSERT_TRUE(w.Commit(0));
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "dst");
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

TEST_F(ColumnFromQueryTest, NestedListRowGroupsWithoutInnerListsReadBack) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER));
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "nseg", 44, type,
              "SELECT CASE WHEN i >= 4096 THEN [[i::INTEGER], [], [(i % "
              "7)::INTEGER, NULL]] WHEN i % 5 = 0 THEN NULL ELSE "
              "[]::INTEGER[][] END FROM range(10000) t(i)",
              4096, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "nseg");
  const auto* col = r.Column(44);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 10000u);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  ExpectGathered(*col, r.Ctx(), expected,
                 Rows{{0, 1, 5, 4095, 4096, 4097, 8191, 8192, 9999}}, false);
}

TEST_F(ColumnFromQueryTest, ColumnsWithoutValidityCopyTheirBlocksWithoutIt) {
  constexpr irs::field_id kId = 1;
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 3 * kRgSize;
  const auto type = duckdb::LogicalType::BIGINT;
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    Db(), dir, "src", kId, type,
    absl::StrCat("SELECT (i * 5 + 1)::BIGINT FROM range(", kRows, ") t(i)"),
    kRgSize, expected, {.skip_validity = true});
  irs::SegmentReader src = irs::tests::OpenColReader(dir, "src");
  const auto* source = src.Column(kId);
  ASSERT_NE(source, nullptr);
  ASSERT_FALSE(source->HasValidity());
  {
    irs::ColWriter w{dir.Buffers(), dir.Tracker("rows")};
    auto& cw = w.OpenColumn(kId, type,
                            {.skip_validity = true, .row_group_size = kRgSize});
    irs::ReadContext context{src};
    irs::ColumnSource from{*source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    ASSERT_TRUE(w.Commit(0));
    dir.Seal("rows", *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "rows");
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

TEST_F(ColumnFromQueryTest, PermutedMergesGatherEveryRowThroughThePermutation) {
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
    auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
    std::vector<duckdb::Value> live;
    std::vector<duckdb::Value> second;
    WriteViaSql(
      Db(), dir, "first", kId, type,
      absl::StrCat("SELECT ", expr, " FROM range(", kFirstRows, ") t(i)"),
      DEFAULT_ROW_GROUP_SIZE, live);
    WriteViaSql(
      Db(), dir, "second", kId, type,
      absl::StrCat("SELECT ", expr, " FROM range(", kSecondRows, ") t(i)"),
      DEFAULT_ROW_GROUP_SIZE, second);
    live.insert(live.end(), second.begin(), second.end());
    live.resize(kRows, duckdb::Value{type});
    const auto first_written = tests::MakeSegment(
      1, kFirstRows, kFirstRows, 0, irs::tests::MakeCsReader(dir, "first"));
    const auto second_written = tests::MakeSegment(
      2, kSecondDocs, kSecondDocs, 0, irs::tests::MakeCsReader(dir, "second"));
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
      irs::ColWriter out{dir.Buffers(), dir.Tracker("merged")};
      irs::ColumnMerger merger{sources, nullptr, &order, Db().GetObjectCache()};
      for (const auto id : merger.Columns()) {
        merger.Open(id, out);
        ASSERT_TRUE(tests::merge::RunSteps(*merger.MergeColumn(id, out),
                                           [] { return true; }));
      }
      ASSERT_TRUE(out.Commit(kRows));
      dir.Seal("merged", *out.TakeReader());
    }
    irs::SegmentReader merged = irs::tests::OpenColReader(dir, "merged");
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

TEST_F(ColumnFromQueryTest, MergeItemsAdvanceTheirColumnBoundedPerStep) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kPad = irs::ColumnMerger::kPadRowsPerStep;
  constexpr uint64_t kFirstRows = 5000;
  constexpr uint64_t kGapDocs = 3 * kPad + 77;
  constexpr uint64_t kSecondRows = 3000;
  constexpr uint64_t kRows = kFirstRows + kGapDocs + kSecondRows;
  const auto type = duckdb::LogicalType::VARCHAR;
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> live;
  std::vector<duckdb::Value> second;
  WriteViaSql(Db(), dir, "first", kId, type,
              absl::StrCat("SELECT 'bounded-first-' || i FROM range(",
                           kFirstRows, ") t(i)"),
              DEFAULT_ROW_GROUP_SIZE, live);
  WriteViaSql(Db(), dir, "second", kId, type,
              absl::StrCat("SELECT 'bounded-second-' || i FROM range(",
                           kSecondRows, ") t(i)"),
              DEFAULT_ROW_GROUP_SIZE, second);
  live.resize(kFirstRows + kGapDocs, duckdb::Value{type});
  live.insert(live.end(), second.begin(), second.end());
  const auto first_written = tests::MakeSegment(
    1, kFirstRows, kFirstRows, 0, irs::tests::MakeCsReader(dir, "first"));
  const auto second_written = tests::MakeSegment(
    2, kSecondRows, kSecondRows, 0, irs::tests::MakeCsReader(dir, "second"));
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
      irs::ColWriter out{dir.Buffers(), dir.Tracker(std::string{c.name})};
      irs::ColumnMerger merger{sources, nullptr, c.order,
                               Db().GetObjectCache()};
      merger.Open(kId, out);
      const auto item = merger.MergeColumn(kId, out);
      auto& cw = out.OpenedColumn(kId);
      for (auto before = cw.NextRow(); item->Step(); before = cw.NextRow()) {
        const auto advanced = cw.NextRow() - before;
        ASSERT_LE(advanced, kPad);
        pads += advanced > STANDARD_VECTOR_SIZE ? 1 : 0;
      }
      ASSERT_TRUE(out.Commit(kRows));
      dir.Seal(c.name, *out.TakeReader());
    }
    if (c.order == nullptr) {
      EXPECT_EQ(3, pads);
    }
    irs::SegmentReader merged =
      irs::tests::OpenColReader(dir, std::string{c.name});
    const auto values = ScanValues(*merged.Column(kId), merged.Ctx());
    ASSERT_EQ(kRows, values.size());
    for (uint64_t row = 0; row != kRows; ++row) {
      ASSERT_TRUE(
        duckdb::Value::NotDistinctFrom(values[row], live[(*c.ranks)[row]]))
        << "row " << row << " got " << values[row].ToString();
    }
  }
}

TEST_F(ColumnFromQueryTest, ARefusedStagingGrowthSealsShorterRowGroups) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 20000;
  constexpr uint64_t kAllChunks =
    (kRows + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
  constexpr uint64_t kChunks = 3;
  const auto type = duckdb::LogicalType::VARCHAR;
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "src", kId, type,
              absl::StrCat("SELECT CASE WHEN i % 7 = 0 THEN NULL ELSE "
                           "'staged-value-longer-than-inline-' || (i + 10000) "
                           "END FROM range(",
                           kRows, ") t(i)"),
              DEFAULT_ROW_GROUP_SIZE, expected);
  const auto written = tests::MakeSegment(1, kRows, kRows, 0,
                                          irs::tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const std::array sources{
    irs::MergeSource{.reader = &segment,
                     .col_reader = &written.segment->Reader(),
                     .alive_count = kRows},
  };
  const auto merge = [&](std::string_view name, irs::MergeMemory& memory) {
    std::atomic_uint64_t row_bytes{0};
    irs::ColWriter out{dir.Buffers(), dir.Tracker(name)};
    irs::ColumnMerger merger{sources, nullptr, nullptr, Db().GetObjectCache()};
    merger.Open(kId, out);
    const auto item =
      merger.MergeColumn(kId, out, irs::StagingBudget{memory, row_bytes, 0});
    while (item->Step()) {
    }
    ASSERT_TRUE(out.Commit(kRows));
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
  irs::SegmentReader plain = irs::tests::OpenColReader(dir, "plain");
  irs::SegmentReader sealed = irs::tests::OpenColReader(dir, "capped");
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

TEST_F(ColumnFromQueryTest, MergedListElementsCountInTheStagingBudget) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 20000;
  constexpr uint64_t kElementBytes = 3 * 100;
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "src", kId, type,
              absl::StrCat("SELECT [repeat('a', 100) || i, repeat('b', 100) "
                           "|| i, repeat('c', 100) || i] FROM range(",
                           kRows, ") t(i)"),
              DEFAULT_ROW_GROUP_SIZE, expected);
  const auto written = tests::MakeSegment(1, kRows, kRows, 0,
                                          irs::tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const std::array sources{
    irs::MergeSource{.reader = &segment,
                     .col_reader = &written.segment->Reader(),
                     .alive_count = kRows},
  };
  std::atomic_uint64_t row_bytes{0};
  irs::MergeMemory memory;
  irs::ColWriter out{dir.Buffers(), dir.Tracker("merged")};
  irs::ColumnMerger merger{sources, nullptr, nullptr, Db().GetObjectCache()};
  merger.Open(kId, out);
  const auto item =
    merger.MergeColumn(kId, out, irs::StagingBudget{memory, row_bytes, 0});
  while (item->Step()) {
  }
  ASSERT_TRUE(out.Commit(kRows));
  dir.Seal("merged", *out.TakeReader());
  EXPECT_LE(kRows * kElementBytes, memory.Peak());
  EXPECT_LE(kElementBytes, row_bytes.load());
  EXPECT_EQ(0, memory.Held());
  irs::SegmentReader merged = irs::tests::OpenColReader(dir, "merged");
  const auto values = ScanValues(*merged.Column(kId), merged.Ctx());
  ASSERT_EQ(kRows, values.size());
  for (uint64_t row = 0; row != kRows; ++row) {
    ASSERT_TRUE(duckdb::Value::NotDistinctFrom(values[row], expected[row]))
      << "row " << row << " got " << values[row].ToString();
  }
}

TEST_F(ColumnFromQueryTest, ARowGroupShorterThanAChunkLeavesTheRowEstimate) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = STANDARD_VECTOR_SIZE / 2;
  constexpr uint64_t kEstimate = 77;
  const auto type = duckdb::LogicalType::VARCHAR;
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "src", kId, type,
              absl::StrCat("SELECT 'short-row-group-value-' || i FROM range(",
                           kRows, ") t(i)"),
              DEFAULT_ROW_GROUP_SIZE, expected);
  const auto written = tests::MakeSegment(1, kRows, kRows, 0,
                                          irs::tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const std::array sources{
    irs::MergeSource{.reader = &segment,
                     .col_reader = &written.segment->Reader(),
                     .alive_count = kRows},
  };
  std::atomic_uint64_t row_bytes{kEstimate};
  irs::MergeMemory memory;
  irs::ColWriter out{dir.Buffers(), dir.Tracker("merged")};
  irs::ColumnMerger merger{sources, nullptr, nullptr, Db().GetObjectCache()};
  merger.Open(kId, out);
  const auto item =
    merger.MergeColumn(kId, out, irs::StagingBudget{memory, row_bytes, 0});
  while (item->Step()) {
  }
  ASSERT_TRUE(out.Commit(kRows));
  EXPECT_EQ(kEstimate, row_bytes.load());
  EXPECT_EQ(0, memory.Held());
}

TEST_F(ColumnFromQueryTest, TextColumnsDeclaredUncompressedDecodeCopiedRows) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kId = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "src", kId, type,
              absl::StrCat("SELECT CASE WHEN i % 5 = 0 THEN NULL ELSE "
                           "'declared-' || (i % 37) END FROM range(",
                           kRows, ") t(i)"),
              kRgSize, expected);
  irs::SegmentReader src = irs::tests::OpenColReader(dir, "src");
  const auto& source = *src.Column(kId);
  ASSERT_TRUE(absl::c_none_of(source.DataBlocks(), [](const auto& block) {
    return block.codec->type == COMPRESSION_UNCOMPRESSED;
  }));
  {
    irs::ColWriter w{dir.Buffers(), dir.Tracker("dst")};
    auto& cw = w.OpenColumn(
      kId, type,
      {.row_group_size = kRgSize, .compression = COMPRESSION_UNCOMPRESSED});
    irs::ReadContext context{src};
    irs::ColumnSource from{source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    ASSERT_TRUE(w.Commit(0));
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader dst = irs::tests::OpenColReader(dir, "dst");
  const auto* column = dst.Column(kId);
  ASSERT_NE(nullptr, column);
  for (const auto& block : column->DataBlocks()) {
    EXPECT_EQ(COMPRESSION_UNCOMPRESSED, block.codec->type);
  }
  ExpectVariantValuesEqual(expected, ScanValues(*column, dst.Ctx()));
}

TEST_F(ColumnFromQueryTest, SparseStructsWithAListFieldPadNulls) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"id", duckdb::LogicalType::BIGINT},
     {"tags", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)}});
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteSparseViaSql(
    Db(), dir, "sps", 53, type,
    "SELECT CASE WHEN i % 31 = 0 THEN NULL ELSE {'id': i, 'tags': CASE "
    "WHEN i % 11 = 0 THEN NULL ELSE ['t' || (i % 4), 'x'] END} END FROM "
    "range(9000) t(i)",
    4096, 1500, expected);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "sps");
  const auto* col = r.Column(53);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), expected.size());
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnFromQueryTest,
       CopiedBlocksOfARowGroupSplitIntoSeveralKeepTheirValidity) {
  constexpr uint32_t kRgSize = 4 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kS = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  const irs::ColumnWriterOptions options{
    .row_group_size = kRgSize,
    .compression = COMPRESSION_COL_FSST12,
    .codec_params = {.segment_target = 32 * 1024}};
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(
    Db(), dir, "src", kS, type,
    absl::StrCat("SELECT CASE WHEN i < ", kRgSize,
                 " AND i % 7 = 0 THEN NULL ELSE 'https://example.org/' || (i % "
                 "977) || '/item/' || (i * 7919 % 100003) || '?ref=' || i END "
                 "FROM range(",
                 kRows, ") t(i)"),
    kRgSize, expected, options);
  irs::SegmentReader src = irs::tests::OpenColReader(dir, "src");
  const auto& source = *src.Column(kS);
  ASSERT_GT(source.DataBlocks().size(), 6);
  ASSERT_NE(source.Validity(), nullptr);
  ASSERT_LT(source.Validity()->DataBlocks().size(), source.DataBlocks().size());
  {
    irs::ColWriter w{dir.Buffers(), dir.Tracker("dst"), irs::WriteTier::Merge};
    auto& cw = w.OpenColumn(kS, type, options);
    irs::ReadContext context{src};
    irs::ColumnSource from{source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    ASSERT_TRUE(w.Commit(0));
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "dst");
  const auto* col = r.Column(kS);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnFromQueryTest, SmallListGathersWidenToTheirBlockOnlyWhileItFits) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
  const auto check = [&](uint32_t rg_size, uint64_t elems,
                         const std::vector<std::vector<uint64_t>>& gathers) {
    SCOPED_TRACE(absl::StrCat(rg_size, " lists of ", elems));
    auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
    std::vector<duckdb::Value> expected;
    WriteViaSql(Db(), dir, "lseg", 45, type,
                absl::StrCat("SELECT list_transform(range(", elems,
                             "), lambda k: (i * 7 + k)::INTEGER) FROM range(",
                             rg_size, ") t(i)"),
                rg_size, expected);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, "lseg");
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

TEST_F(ColumnFromQueryTest, ColumnsWithoutValidityDecodeASourceThatHasIt) {
  constexpr irs::field_id kId = 1;
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 2 * kRgSize;
  const auto type = duckdb::LogicalType::BIGINT;
  auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteViaSql(Db(), dir, "src", kId, type,
              absl::StrCat("SELECT CASE WHEN i % 7 = 0 THEN NULL ELSE i * 5 + "
                           "1 END::BIGINT FROM range(",
                           kRows, ") t(i)"),
              kRgSize, expected);
  irs::SegmentReader src = irs::tests::OpenColReader(dir, "src");
  const auto* source = src.Column(kId);
  ASSERT_NE(source, nullptr);
  ASSERT_TRUE(source->HasValidity());
  {
    irs::ColWriter w{dir.Buffers(), dir.Tracker("rows")};
    auto& cw = w.OpenColumn(kId, type,
                            {.skip_validity = true, .row_group_size = kRgSize});
    irs::ReadContext context{src};
    irs::ColumnSource from{*source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    ASSERT_TRUE(w.Commit(0));
    dir.Seal("rows", *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "rows");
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

// Same as the sparse-prefix repro, but uses the PROCESS-WIDE serenedb engine DB
// (irs::Runtime::Get) exactly like the failing index tests -- its
// compression config may differ from the fixture's vanilla duckdb::DuckDB and
// select a codec the read path mishandles.
TEST_F(ColumnFromQueryTest, SparsePrefixEngineDbRepro) {
  auto& edb = ::irs::Runtime::Get().Db();
  constexpr irs::field_id kPrefix = 1;
  const auto dir = DatabaseDir(edb, TestEnv::MemoryRoot());
  {
    irs::ColWriter w{dir.Buffers(), dir.Tracker("seg")};
    auto& cw0 =
      w.OpenColumn(0, duckdb::LogicalType::BLOB, {.row_group_size = 1024});
    const char* names[] = {"A", "B", "C", "D"};
    for (uint64_t i = 0; i < 4; ++i) {
      duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
        duckdb::StringVector::AddStringOrBlob(v, names[i], 1);
      duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
      duckdb::FlatVector::SetSize(v, 1);
      cw0.Append(i, v, 1);
    }
    auto& cwPrefix = w.OpenColumn(kPrefix, duckdb::LogicalType::BLOB,
                                  {.row_group_size = 1024});
    auto put = [&](uint64_t row, const std::string& s) {
      duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
        duckdb::StringVector::AddStringOrBlob(v, s.data(), s.size());
      duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
      duckdb::FlatVector::SetSize(v, 1);
      cwPrefix.Append(row, v, 1);
    };
    auto put_null = [&](uint64_t row) {
      duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
      duckdb::FlatVector::SetNull(v, 0, true);
      cwPrefix.Append(row, v, 1);
    };
    put(0, "abcd");
    put_null(1);
    put_null(2);
    put(3, "abcde");
    w.Commit(4);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
  const auto* pc = r.Column(kPrefix);
  ASSERT_NE(pc, nullptr);
  irs::ColumnReader::BlobPointReader p0{r, *pc};
  EXPECT_EQ((std::string{reinterpret_cast<const char*>(p0.FetchRow(0).data()),
                         p0.FetchRow(0).size()}),
            "abcd");
  irs::ColumnReader::BlobPointReader p3{r, *pc};
  EXPECT_EQ((std::string{reinterpret_cast<const char*>(p3.FetchRow(3).data()),
                         p3.FetchRow(3).size()}),
            "abcde");
}

}  // namespace
}  // namespace sdb::test
