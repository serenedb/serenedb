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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/internal/gather_arms.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/column/variant_column_reader.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/scalar/variant_utils.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/index/column_extract.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "app/embedded.h"
#include "database_dir.h"
#include "formats/column/support/column_values.hpp"

namespace sdb::test {
namespace {

using namespace ::tests::column_values;
using enum duckdb::CompressionType;

class VariantColumnTest : public ::testing::Test {
 protected:
  duckdb::DatabaseInstance& Db() { return *_db.instance; }
  duckdb::DuckDB _db = app::NewInstance();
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

void AppendVariantViaSql(duckdb::DatabaseInstance& db, irs::ColumnWriter& cw,
                         const std::string& sql,
                         std::vector<duckdb::Value>* values = nullptr) {
  duckdb::ScalarFunction sink{"sink_variant",
                              {duckdb::LogicalType::VARIANT()},
                              duckdb::LogicalType::BOOLEAN,
                              SinkVariant};
  sink.SetVolatile();
  duckdb::BuiltinFunctions{db}.AddFunction(std::move(sink));
  duckdb::Connection con{db};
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

void WriteVariantViaSql(duckdb::DatabaseInstance& db,
                        const tests::IndexDir& dir, std::string_view segment,
                        irs::field_id id, const std::string& sql,
                        uint32_t rg_size, irs::CodecPolicy policy,
                        std::vector<duckdb::Value>& expected) {
  irs::ColWriter w{dir.Buffers(), dir.Tracker(segment), irs::WriteTier::Merge,
                   std::move(policy)};
  auto& cw = w.OpenColumn(id, duckdb::LogicalType::VARIANT(),
                          {.row_group_size = rg_size});
  AppendVariantViaSql(db, cw, sql, &expected);
  w.Commit(0);
  dir.Seal(segment, *w.TakeReader());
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

// VARIANT, shredding disabled: many unshredded row groups round-trip.
TEST_F(VariantColumnTest, VariantRoundTripUnshredded) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(Db(), dir, "vseg", /*id=*/30,
                     "SELECT i::VARIANT FROM range(200) t(i)", /*rg_size=*/64,
                     {.shredded_rows_min = -1}, expected);
  ASSERT_EQ(expected.size(), 200u);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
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

TEST_F(VariantColumnTest,
       VariantRowGroupsRepeatTheirStringChoiceUntilTheTextGrows) {
  constexpr irs::field_id kId = 31;
  constexpr uint32_t kRowGroup = 16384;
  irs::CodecPolicy policy{.shredded_rows_min = -1};
  for (const auto disabled : {COMPRESSION_FSST, COMPRESSION_DICT_FSST}) {
    policy.disabled.set(std::to_underlying(disabled));
  }
  const std::string clustered =
    "repeat(md5(((hash(i) % 4000) // 4)::VARCHAR), 6) || '/' || "
    "((hash(i) % 4000) % 4)";
  const std::string tenants = "'tenant-' || ((i * 7919) % 3000) || '/item'";
  const auto choices = [&](const std::string& first, const std::string& then,
                           uint64_t groups) {
    const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
    std::vector<duckdb::Value> expected;
    WriteVariantViaSql(
      Db(), dir, "vtune", kId,
      absl::StrCat("SELECT (CASE WHEN i < ", kRowGroup, " THEN ", first,
                   " ELSE ", then, " END)::VARIANT FROM range(",
                   groups * kRowGroup, ") t(i)"),
      kRowGroup, policy, expected);
    EXPECT_EQ(expected.size(), groups * kRowGroup);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, "vtune");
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

TEST_F(VariantColumnTest, VariantRowGroupsOfOneShapeShredOnOneType) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  irs::ColWriter w{dir.Buffers(),
                   dir.Tracker("vshape"),
                   irs::WriteTier::Merge,
                   {.shredded_rows_min = 0}};
  auto& cw = w.OpenColumn(/*id=*/36, duckdb::LogicalType::VARIANT(),
                          {.row_group_size = 256});
  AppendVariantViaSql(
    Db(), cw,
    "SELECT {'f': i, 'e': 'e' || i, 'd': i % 7, 'c': 'c' || (i % 13), "
    "'b': i * 3, 'a': 'a' || i}::VARIANT FROM range(8192) t(i)");
  const auto& rgs = cw.Meta().variant_rgs;
  ASSERT_GT(rgs.size(), 16u);
  for (const auto& rg : rgs) {
    ASSERT_TRUE(rg.shredded);
    EXPECT_EQ(rg.shredded->type, rgs.front().shredded->type)
      << rg.shredded->type.ToString();
  }
  ASSERT_TRUE(w.Commit(0));
}

// VARIANT, shredding forced on: shredded row groups reconstruct via unshred.
TEST_F(VariantColumnTest, VariantRoundTripShredded) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(Db(), dir, "vseg", /*id=*/31,
                     "SELECT {'a': i, 'b': ('v' || i)}::VARIANT "
                     "FROM range(500) t(i)",
                     /*rg_size=*/256, {.shredded_rows_min = 0}, expected);
  ASSERT_EQ(expected.size(), 500u);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(31);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 500u);
  ExpectVariantValuesEqual(expected, ScanVariantAll(*col, r.Ctx()));
}

TEST_F(VariantColumnTest, SubColumnsOfAVariantAreVisitedRowGroupByRowGroup) {
  constexpr irs::field_id kId = 34;
  constexpr uint32_t kRowGroup = 256;
  constexpr uint64_t kRows = 600;
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(Db(), dir, "vseg", kId,
                     absl::StrCat("SELECT md5(i::VARCHAR)::VARIANT FROM range(",
                                  kRows, ") t(i)"),
                     kRowGroup, {.shredded_rows_min = kRowGroup}, expected);
  ASSERT_EQ(expected.size(), kRows);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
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
TEST_F(VariantColumnTest, VariantNullAndLeftover) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(Db(), dir, "vseg", /*id=*/32,
                     "SELECT CASE WHEN i % 3 = 0 THEN NULL "
                     "WHEN i % 7 = 0 THEN ('str_' || i)::VARIANT "
                     "ELSE i::VARIANT END FROM range(500) t(i)",
                     /*rg_size=*/128, {.shredded_rows_min = 0}, expected);
  ASSERT_EQ(expected.size(), 500u);
  ASSERT_TRUE(expected[0].IsNull());

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(32);
  ASSERT_NE(col, nullptr);
  ExpectVariantValuesEqual(expected, ScanVariantAll(*col, r.Ctx()));
}

// Sparse Gather of a VARIANT column across row-group boundaries (forces the
// SeekVariantRg skip-to-position path), with shredding on.
TEST_F(VariantColumnTest, VariantGatherSparse) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(
    Db(), dir, "vseg", /*id=*/33,
    "SELECT CASE WHEN i % 5 = 0 THEN NULL "
    "ELSE {'a': (i * 0.5)::DOUBLE, 'b': 'v' || i}::VARIANT END "
    "FROM range(600) t(i)",
    /*rg_size=*/128, {.shredded_rows_min = 0}, expected);
  ASSERT_EQ(expected.size(), 600u);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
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
  if (s.variant) {
    for (const auto& rg : s.variant->rgs) {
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

TEST_F(VariantColumnTest, VariantGathersReleaseBlocks) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(Db(), dir, "vseg", /*id=*/35,
                     "SELECT (SELECT string_agg(md5((i * 8 + j)::VARCHAR), '') "
                     "FROM range(8) u(j))::VARIANT FROM range(20000) t(i)",
                     /*rg_size=*/8192, {.shredded_rows_min = -1}, expected);
  ASSERT_EQ(expected.size(), 20000u);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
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

TEST_F(VariantColumnTest, VariantGatherDenseThenAppend) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  WriteVariantViaSql(Db(), dir, "vseg", 36,
                     "SELECT ('v' || i)::VARIANT FROM range(4000) t(i)", 1024,
                     {.shredded_rows_min = -1}, expected);
  ASSERT_EQ(expected.size(), 4000u);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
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

TEST_F(VariantColumnTest, VariantExtractPath) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  const std::string obj = "{'a': (i * 0.5)::DOUBLE, 'b': 'v' || i}::VARIANT";
  std::vector<duckdb::Value> ignored;
  WriteVariantViaSql(Db(), dir, "vseg", /*id=*/34,
                     "SELECT " + obj + " FROM range(500) t(i)",
                     /*rg_size=*/128, {.shredded_rows_min = 0}, ignored);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
  const auto* col = r.Column(34);
  ASSERT_NE(col, nullptr);

  duckdb::Connection con{Db()};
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
TEST_F(VariantColumnTest, VariantExtractPathMixedShredding) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  const std::string obj = "{'a': (i * 0.5)::DOUBLE, 'b': 'v' || i}::VARIANT";
  std::vector<duckdb::Value> ignored;
  WriteVariantViaSql(Db(), dir, "vseg", /*id=*/34,
                     "SELECT " + obj + " FROM range(500) t(i)",
                     /*rg_size=*/128, {.shredded_rows_min = 120}, ignored);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
  const auto* base = r.Column(34);
  ASSERT_NE(base, nullptr);
  ASSERT_EQ(base->Type().id(), duckdb::LogicalTypeId::VARIANT);
  const auto& col = static_cast<const irs::VariantColumnReader&>(*base);

  duckdb::Connection con{Db()};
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
    col.ForEachVariantRun(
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

TEST_F(VariantColumnTest, VariantGatherKeepsLeafOfPassedRowGroup) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  const std::string prefix(24, 'x');
  std::vector<duckdb::Value> ignored;
  WriteVariantViaSql(
    Db(), dir, "vseg", /*id=*/34,
    "SELECT {'s': repeat('x', 24) || i::VARCHAR}::VARIANT FROM range(500) t(i)",
    /*rg_size=*/128, {.shredded_rows_min = 120}, ignored);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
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

  ASSERT_NE(state.variant->rgs[2].leaf, nullptr);
  for (duckdb::idx_t k = 0; k < 128; ++k) {
    EXPECT_EQ(out.GetValue(k).ToString(), prefix + std::to_string(256 + k))
      << "row=" << k;
  }
}

TEST_F(VariantColumnTest, VariantLeavesBeforeARowAreReleased) {
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  const std::string prefix(24, 'x');
  std::vector<duckdb::Value> ignored;
  WriteVariantViaSql(
    Db(), dir, "vseg", /*id=*/36,
    "SELECT {'s': repeat('x', 24) || i::VARCHAR}::VARIANT FROM range(500) t(i)",
    /*rg_size=*/128, {.shredded_rows_min = 120}, ignored);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vseg");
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
  EXPECT_EQ(state.variant->rgs[0].leaf, nullptr);
  EXPECT_EQ(state.variant->rgs[1].leaf, nullptr);
  ASSERT_NE(state.variant->rgs[2].leaf, nullptr);

  duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  const auto [leaf, leaf_scan] = col.ShreddedLeafScan(state, 0, path);
  irs::column_internal::GatherRows(*leaf, *leaf_scan, irs::IotaRange{0, 128},
                                   out, 0);
  for (duckdb::idx_t k = 0; k < 128; ++k) {
    EXPECT_EQ(out.GetValue(k).ToString(), prefix + std::to_string(k))
      << "row=" << k;
  }
}

TEST_F(VariantColumnTest, VariantRowGroupsOfChangingShapesShredEachOnItsType) {
  constexpr irs::field_id kId = 37;
  constexpr uint32_t kRowGroup = 256;
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  std::vector<duckdb::Value> expected;
  {
    irs::ColWriter w{dir.Buffers(),
                     dir.Tracker("vshapes"),
                     irs::WriteTier::Merge,
                     {.shredded_rows_min = 0}};
    auto& cw = w.OpenColumn(kId, duckdb::LogicalType::VARIANT(),
                            {.row_group_size = kRowGroup});
    AppendVariantViaSql(
      Db(), cw,
      absl::StrCat("SELECT CASE WHEN i < ", kRowGroup,
                   " THEN i::VARIANT WHEN i < ", 2 * kRowGroup,
                   " THEN ('s-' || i)::VARIANT ELSE struct_pack()::VARIANT END "
                   "FROM range(",
                   3 * kRowGroup, ") t(i)"),
      &expected);
    const auto& rgs = cw.Meta().variant_rgs;
    ASSERT_EQ(rgs.size(), 3u);
    ASSERT_TRUE(rgs[0].shredded);
    ASSERT_TRUE(rgs[1].shredded);
    EXPECT_NE(rgs[0].shredded->type, rgs[1].shredded->type)
      << rgs[0].shredded->type.ToString();
    EXPECT_FALSE(rgs[2].shredded);
    ASSERT_TRUE(w.Commit(0));
    dir.Seal("vshapes", *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vshapes");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), 3 * kRowGroup);
  ExpectVariantValuesEqual(expected, ScanVariantAll(*col, r.Ctx()));
}

TEST_F(VariantColumnTest,
       ExtractedPathsOfRowsInSeveralVariantRowGroupsReadBack) {
  constexpr irs::field_id kId = 49;
  constexpr uint32_t kRowGroup = 256;
  constexpr uint64_t kRows = 3 * kRowGroup;
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  {
    irs::ColWriter w{dir.Buffers(),
                     dir.Tracker("vpath"),
                     irs::WriteTier::Merge,
                     {.shredded_rows_min = 0}};
    auto& cw = w.OpenColumn(kId, duckdb::LogicalType::VARIANT(),
                            {.row_group_size = kRowGroup});
    AppendVariantViaSql(Db(), cw,
                        absl::StrCat("SELECT {'a': i * 3}::VARIANT FROM range(",
                                     kRows, ") t(i)"));
    ASSERT_EQ(cw.Meta().variant_rgs.size(), 3u);
    ASSERT_TRUE(w.Commit(0));
    dir.Seal("vpath", *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "vpath");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  duckdb::Connection con{Db()};
  irs::ReadContext ctx{r};
  const std::string_view path[] = {"a"};
  irs::ExtractBinding binding;
  binding.Bind(*col, ctx, path, duckdb::LogicalType::BIGINT,
               duckdb::CastFunctionSet::Get(*con.context), con.context.get());
  const uint64_t rows[] = {10, 200, 255, 256, 300, 511, 512, 700};
  std::vector<irs::doc_id_t> docs;
  for (const auto row : rows) {
    docs.push_back(row);
  }
  duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
  binding.MaterializeRows(irs::DocRows{docs}, out, 0, false);
  for (size_t k = 0; k < std::size(rows); ++k) {
    EXPECT_EQ(out.GetValue(k).ToString(), std::to_string(rows[k] * 3))
      << "row " << rows[k];
  }
}

}  // namespace
}  // namespace sdb::test
