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
#include <absl/functional/function_ref.h>
#include <absl/hash/stable_hash.h>
#include <absl/strings/str_cat.h>
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstring>
#include <functional>
#include <iterator>
#include <latch>
#include <limits>
#include <numeric>
#include <random>
#include <set>
#include <span>
#include <string_view>
#include <thread>
#include <type_traits>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/formats/column/codecs/numeric/layout.hpp"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/codecs/text/string_tuning.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/geometry_reader.hpp"
#include "iresearch/formats/column/hot_reader.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/patch.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/run_window.hpp"
#include "iresearch/formats/column/variant_reader.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/formats/norm/column_reader.hpp"
#include "iresearch/formats/norm/column_writer.hpp"
#include "iresearch/formats/norm/reader_impl.hpp"
#include "iresearch/formats/norm/segment_reader.hpp"
#include "iresearch/formats/norm/segment_writer.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/index/merge/memory.hpp"
#include "iresearch/index/merge/order.hpp"
#include "iresearch/index/merge/run.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "tests/iresearch/formats/column/column_filter.hpp"
#include "tests/iresearch/formats/column/reader_test_utils.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/hook_file_system.hpp"
#include "tests/iresearch/index/merge/support/parallel_merge.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/io/cache/external_file_cache_test_utils.hpp"
#include "tests/iresearch/scripted_file_system.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

#ifdef SERENEDB_HAVE_JEMALLOC
#include <jemalloc/jemalloc.h>
#endif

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

std::unique_ptr<const irs::SegmentReader> OpenNorms(duckdb::FileSystem& fs,
                                                    const tests::IndexDir& dir,
                                                    std::string_view segment) {
  auto meta = dir.ReadMeta(segment);
  auto norms =
    irs::SegmentNorms{irs::format_utils::OpenInput(
                        fs, dir.Root(), irs::FileName(segment, irs::kNrmFile),
                        dir.Written(segment).Size(irs::kNrmFile), {},
                        duckdb::MappedFileAccess::RANDOM),
                      meta.norms};
  auto reader = std::make_unique<irs::SegmentReader>(
    std::vector<std::unique_ptr<irs::ColumnReader>>{});
  reader->OpenIndex(
    irs::IndexInputs{.meta = std::move(meta), .norms = std::move(norms)},
    dir.Directory()->Hnsw());
  return reader;
}

std::vector<uint8_t> BlockBytes(irs::ReadContext& ctx,
                                const irs::ColumnBlockMeta& block) {
  std::vector<uint8_t> bytes(block.byte_size);
  ctx.Read(block.file_offset, bytes.data(), bytes.size());
  return bytes;
}

bool SameBlocks(std::span<const irs::ColumnBlockMeta> from,
                irs::ReadContext& from_ctx,
                std::span<const irs::ColumnBlockMeta> to,
                irs::ReadContext& to_ctx) {
  if (from.size() != to.size()) {
    return false;
  }
  for (size_t i = 0; i != from.size(); ++i) {
    if (from[i].codec != to[i].codec ||
        BlockBytes(from_ctx, from[i]) != BlockBytes(to_ctx, to[i])) {
      return false;
    }
  }
  return true;
}

irs::WrittenSegment MergeColumnsOf(
  const tests::IndexDir& dir, std::span<const irs::SegmentView* const> segments,
  const irs::MergeProgress& progress = {}) {
  const auto options = tests::FieldOptions();
  auto doc_map = irs::MakeMergeDocMap(segments);
  const tests::merge::MergeSession session{1};
  return irs::MergeSegments(session.Context(), dir.Directory(),
                            irs::NextSegmentId(dir.SegmentIds()), doc_map,
                            {.field_options = options.get()}, progress)
    .value_or(irs::WrittenSegment{});
}

bool CopiedVerbatim(const irs::SegmentReader& source,
                    const irs::SegmentReader& target, irs::field_id id) {
  irs::ReadContext from_ctx{source};
  irs::ReadContext to_ctx{target};
  return SameBlocks(source.Column(id)->DataBlocks(), from_ctx,
                    target.Column(id)->DataBlocks(), to_ctx);
}

// Verify a BIGINT column read back through a ColumnReader matches `value_of`
// (NULL where !is_valid), scanning in vector-sized batches with a reused state.
void VerifyBigint(const irs::ColumnReader& col, irs::ReadContext& ctx,
                  uint64_t rows, const std::function<bool(uint64_t)>& is_valid,
                  const std::function<int64_t(uint64_t)>& value_of) {
  auto state = col.InitScan(ctx);
  uint64_t pos = 0;
  while (pos < rows) {
    const auto take = std::min<duckdb::idx_t>(rows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    col.Scan(state, result, take);
    result.Flatten();
    const auto* rd = duckdb::FlatVector::GetData<int64_t>(result);
    const auto& rv = duckdb::FlatVector::Validity(result);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      if (!is_valid(g)) {
        EXPECT_FALSE(rv.RowIsValid(k)) << "row " << g;
      } else {
        ASSERT_TRUE(rv.RowIsValid(k)) << "row " << g;
        EXPECT_EQ(rd[k], value_of(g)) << "row " << g;
      }
    }
    pos += take;
  }
}

// Multi-column, multi-row-group round-trip through the full segment container
// (header + per-row-group column runs + footer). Small row-group size forces
// several row-groups, exercising the multi-segment scan-crossing path.
TEST_F(ColumnReaderTest, SegmentRoundTripMultiColumnMultiRowGroup) {
  constexpr uint64_t kRows = 10000;
  constexpr uint32_t kRgSize = 4096;  // multiple of STANDARD_VECTOR_SIZE
  constexpr irs::field_id kA = 1;     // BIGINT, every 10th NULL
  constexpr irs::field_id kB = 2;     // BIGINT, every 7th NULL, value = g*3

  auto a_null = [](uint64_t g) { return g % 10 != 0; };
  auto a_val = [](uint64_t g) { return static_cast<int64_t>(g); };
  auto b_null = [](uint64_t g) { return g % 7 != 0; };
  auto b_val = [](uint64_t g) { return static_cast<int64_t>(g) * 3; };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwA = w.OpenColumn(kA, duckdb::LogicalType::BIGINT,
                             {.row_group_size = kRgSize});
    auto& cwB = w.OpenColumn(kB, duckdb::LogicalType::BIGINT,
                             {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector va{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      duckdb::Vector vb{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* da = duckdb::FlatVector::GetDataMutable<int64_t>(va);
      auto* db = duckdb::FlatVector::GetDataMutable<int64_t>(vb);
      auto& vaa = duckdb::FlatVector::ValidityMutable(va);
      auto& vbb = duckdb::FlatVector::ValidityMutable(vb);
      vaa.Reset(STANDARD_VECTOR_SIZE);
      vbb.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (a_null(g)) {
          da[k] = a_val(g);
        } else {
          vaa.SetInvalid(k);
        }
        if (b_null(g)) {
          db[k] = b_val(g);
        } else {
          vbb.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(va, take);
      duckdb::FlatVector::SetSize(vb, take);
      cwA.Append(va, take);
      cwB.Append(vb, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ca = r.Column(kA);
  const auto* cb = r.Column(kB);
  ASSERT_NE(ca, nullptr);
  ASSERT_NE(cb, nullptr);
  ASSERT_EQ(ca->RowCount(), kRows);
  ASSERT_EQ(cb->RowCount(), kRows);

  VerifyBigint(*ca, r.Ctx(), kRows, a_null, a_val);
  VerifyBigint(*cb, r.Ctx(), kRows, b_null, b_val);
}

// VARCHAR with a mix of inline-short, overflow-long, and NULL strings across
// multiple row-groups: exercises the overflow string writer + reader.
TEST_F(ColumnReaderTest, SegmentRoundTripVarcharOverflow) {
  constexpr uint64_t kRows = 6000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kS = 5;

  auto s_null = [](uint64_t g) { return g % 13 != 0; };
  auto s_val = [](uint64_t g) -> std::string {
    if (g % 3 == 0) {  // > 12 bytes -> overflow path
      return "long_string_value_" + std::to_string(g) + "_padding_padding_zzz";
    }
    return "s" + std::to_string(g % 100);  // short -> inline
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwS = w.OpenColumn(kS, duckdb::LogicalType::VARCHAR,
                             {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v);
      auto& val = duckdb::FlatVector::ValidityMutable(v);
      val.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (s_null(g)) {
          d[k] = duckdb::StringVector::AddString(v, s_val(g));
        } else {
          val.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cwS.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cs = r.Column(kS);
  ASSERT_NE(cs, nullptr);
  ASSERT_EQ(cs->RowCount(), kRows);

  auto state = cs->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    cs->Scan(state, result, take);
    result.Flatten();
    const auto* rd = duckdb::FlatVector::GetData<duckdb::string_t>(result);
    const auto& rv = duckdb::FlatVector::Validity(result);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      if (!s_null(g)) {
        EXPECT_FALSE(rv.RowIsValid(k)) << "row " << g;
      } else {
        ASSERT_TRUE(rv.RowIsValid(k)) << "row " << g;
        EXPECT_EQ(rd[k].GetString(), s_val(g)) << "row " << g;
      }
    }
    pos += take;
  }
}

TEST_F(ColumnReaderTest, CopiedBlocksReadBackBetweenAppendedRows) {
  constexpr uint64_t kRows = 10000;
  constexpr uint64_t kBefore = 50;
  constexpr uint64_t kAfter = 70;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kA = 1;
  const auto append = [](irs::ColumnWriter& cw, uint64_t rows,
                         const std::function<bool(uint64_t)>& is_valid,
                         const std::function<int64_t(uint64_t)>& value_of) {
    for (uint64_t pos = 0; pos < rows;) {
      const auto take =
        std::min<duckdb::idx_t>(rows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(v);
      auto& validity = duckdb::FlatVector::ValidityMutable(v);
      validity.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        if (is_valid(pos + k)) {
          data[k] = value_of(pos + k);
        } else {
          validity.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
      pos += take;
    }
  };
  const auto source_valid = [](uint64_t g) { return g % 10 != 0; };
  const auto source_value = [](uint64_t g) { return static_cast<int64_t>(g); };
  const auto always = [](uint64_t) { return true; };
  const auto before_value = [](uint64_t g) {
    return static_cast<int64_t>(1'000'000 + g);
  };
  const auto after_value = [](uint64_t g) {
    return static_cast<int64_t>(2'000'000 + g);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("src")};
    append(w.OpenColumn(kA, duckdb::LogicalType::BIGINT,
                        {.row_group_size = kRgSize}),
           kRows, source_valid, source_value);
    w.Commit(0);
    dir.Seal("src", *w.TakeReader());
  }
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto* source = src.Column(kA);
  ASSERT_NE(source, nullptr);
  {
    irs::ColWriter w{dir.Tracker("dst")};
    w.SetRowGroupStarts(
      {0, kBefore, kBefore + kRgSize, kBefore + 2 * kRgSize, kBefore + kRows});
    auto& cw = w.OpenColumn(kA, duckdb::LogicalType::BIGINT,
                            {.row_group_size = kRgSize});
    append(cw, kBefore, always, before_value);
    irs::ColumnSource from{*source, src.Ctx()};
    ASSERT_TRUE(cw.CopyRows(kBefore, from, 0, kRows, [] { return true; }));
    append(cw, kAfter, always, after_value);
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }

  irs::SegmentReader dst = tests::OpenColReader(dir, "dst");
  const auto* copied = dst.Column(kA);
  ASSERT_NE(copied, nullptr);
  ASSERT_EQ(copied->RowCount(), kBefore + kRows + kAfter);
  VerifyBigint(
    *copied, dst.Ctx(), kBefore + kRows + kAfter,
    [&](uint64_t g) {
      return g < kBefore || g >= kBefore + kRows || source_valid(g - kBefore);
    },
    [&](uint64_t g) {
      if (g < kBefore) {
        return before_value(g);
      }
      if (g < kBefore + kRows) {
        return source_value(g - kBefore);
      }
      return after_value(g - kBefore - kRows);
    });
  const auto source_blocks = source->DataBlocks();
  const auto copied_blocks = copied->DataBlocks();
  ASSERT_GE(copied_blocks.size(), source_blocks.size() + 2);
  for (size_t i = 0; i < source_blocks.size(); ++i) {
    EXPECT_EQ(copied_blocks[i + 1].tuple_count, source_blocks[i].tuple_count);
    EXPECT_EQ(copied_blocks[i + 1].byte_size, source_blocks[i].byte_size);
  }
}

TEST_F(ColumnReaderTest, MergeStopsCopyingBlocksOnceProgressFails) {
  constexpr uint64_t kRows = 2 * duckdb::DEFAULT_ROW_GROUP_SIZE;
  constexpr irs::field_id kA = 1;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("src")};
    auto& cw = w.OpenColumn(kA, duckdb::LogicalType::BIGINT,
                            {.row_group_size = duckdb::DEFAULT_ROW_GROUP_SIZE});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(v);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        data[k] = static_cast<int64_t>(pos + k);
      }
      duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
      cw.Append(v, STANDARD_VECTOR_SIZE);
    }
    w.Commit(kRows);
    dir.Seal("src", *w.TakeReader());
  }
  const auto written =
    tests::MakeSegment(1, kRows, kRows, 0, tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const auto& src = written.segment->Reader();
  const auto* column = src.Column(kA);
  ASSERT_NE(column, nullptr);
  ASSERT_GE(column->DataBlocks().size(), 2);
  const irs::SegmentView* const segments[] = {&segment, &segment};
  uint64_t checks = 0;
  EXPECT_FALSE(
    MergeColumnsOf(dir, segments, [&checks] { return ++checks == 1; }).segment);
  EXPECT_EQ(checks, 2);
}

TEST_F(ColumnReaderTest, MergeCopiesArrayColumnBlocks) {
  constexpr uint64_t kRows = duckdb::DEFAULT_ROW_GROUP_SIZE;
  constexpr uint64_t kWidth = 8;
  constexpr irs::field_id kId = 1;
  const auto type =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kWidth);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("src")};
    auto& cw = w.OpenColumn(kId, type,
                            {.row_group_size = duckdb::DEFAULT_ROW_GROUP_SIZE,
                             .compression = COMPRESSION_UNCOMPRESSED});
    for (uint64_t first = 0; first < kRows; first += STANDARD_VECTOR_SIZE) {
      duckdb::Vector batch{type, STANDARD_VECTOR_SIZE};
      auto* values = duckdb::FlatVector::GetDataMutable<float>(
        duckdb::ArrayVector::GetChildMutable(batch));
      for (uint64_t i = 0; i < STANDARD_VECTOR_SIZE * kWidth; ++i) {
        values[i] = static_cast<float>(first * kWidth + i) / 7;
      }
      duckdb::FlatVector::SetSize(batch, STANDARD_VECTOR_SIZE);
      cw.Append(batch, STANDARD_VECTOR_SIZE);
    }
    w.Commit(kRows);
    dir.Seal("src", *w.TakeReader());
  }
  const auto written =
    tests::MakeSegment(1, kRows, kRows, 0, tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const auto& src = written.segment->Reader();
  const irs::SegmentView* const segments[] = {&segment};
  const auto result = MergeColumnsOf(dir, segments);
  ASSERT_TRUE(result.segment);
  const auto& dst = result.segment->Reader();
  const auto* merged = dst.Column(kId);
  ASSERT_NE(merged, nullptr);
  ASSERT_EQ(merged->RowCount(), kRows);
  irs::ReadContext from_ctx{src};
  irs::ReadContext to_ctx{dst};
  EXPECT_TRUE(SameBlocks(src.Column(kId)->Child()->DataBlocks(), from_ctx,
                         merged->Child()->DataBlocks(), to_ctx));
}

TEST_F(ColumnReaderTest, MergeCopiesFullyLiveRowGroupsOfSourcesWithDeletes) {
  constexpr uint64_t kGroup = duckdb::DEFAULT_ROW_GROUP_SIZE;
  constexpr uint64_t kRows = 2 * kGroup;
  constexpr uint64_t kDeleted = 10;
  constexpr irs::field_id kA = 1;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("src")};
    auto& cw = w.OpenColumn(
      kA, duckdb::LogicalType::BIGINT,
      {.row_group_size = kGroup, .compression = COMPRESSION_UNCOMPRESSED});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(v);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        data[k] = static_cast<int64_t>(pos + k);
      }
      duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
      cw.Append(v, STANDARD_VECTOR_SIZE);
    }
    w.Commit(kRows);
    dir.Seal("src", *w.TakeReader());
  }
  const auto written = tests::MakeSegment(1, kRows, kRows - kDeleted, 0,
                                          tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const auto& src = written.segment->Reader();
  const irs::SegmentView* const segments[] = {&segment};
  const auto result = MergeColumnsOf(dir, segments);
  ASSERT_TRUE(result.segment);
  const auto& dst = result.segment->Reader();
  const auto* merged = dst.Column(kA);
  ASSERT_NE(merged, nullptr);
  irs::ReadContext dst_ctx{dst};
  VerifyBigint(
    *merged, dst_ctx, kRows - kDeleted, [](uint64_t) { return true; },
    [](uint64_t g) { return static_cast<int64_t>(g + kDeleted); });
  const auto from = [](const irs::ColumnReader& column, uint64_t row) {
    const auto blocks = column.DataBlocks();
    size_t i = 0;
    while (i != blocks.size() && column.DataBlockFirstRow(i) < row) {
      ++i;
    }
    return blocks.subspan(i);
  };
  const auto copied = from(*merged, kGroup - kDeleted);
  ASSERT_FALSE(copied.empty());
  irs::ReadContext from_ctx{src};
  EXPECT_TRUE(
    SameBlocks(from(*src.Column(kA), kGroup), from_ctx, copied, dst_ctx));
}

TEST_F(ColumnReaderTest, KeptRowsOfASourceWithDeletesGrowWithItsLiveRows) {
#ifndef SERENEDB_HAVE_JEMALLOC
  GTEST_SKIP() << "needs jemalloc's per-thread counters";
#else
  constexpr uint64_t kRows = uint64_t{1} << 20;
  constexpr uint64_t kLive = kRows / 10;
  constexpr irs::field_id kA = 1;
  const auto live_bytes = [] {
    uint64_t epoch = 1;
    size_t epoch_size = sizeof(epoch);
    mallctl("epoch", &epoch, &epoch_size, &epoch, sizeof(epoch));
    uint64_t allocated = 0;
    uint64_t deallocated = 0;
    size_t size = sizeof(uint64_t);
    mallctl("thread.allocated", &allocated, &size, nullptr, 0);
    mallctl("thread.deallocated", &deallocated, &size, nullptr, 0);
    return static_cast<int64_t>(allocated - deallocated);
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("src")};
    auto& cw = w.OpenColumn(kA, duckdb::LogicalType::BIGINT,
                            {.compression = COMPRESSION_UNCOMPRESSED});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(v);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        data[k] = static_cast<int64_t>(pos + k);
      }
      duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
      cw.Append(v, STANDARD_VECTOR_SIZE);
    }
    w.Commit(kRows);
    dir.Seal("src", *w.TakeReader());
  }
  const auto written =
    tests::MakeSegment(1, kRows, kLive, 0, tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const std::array sources{
    irs::MergeSource{.reader = &segment,
                     .col_reader = &written.segment->Reader(),
                     .alive_count = kLive},
  };
  irs::ColWriter out{dir.Tracker("merged")};
  const duckdb::GlobalObjectCache::Scope cache;
  auto merger =
    std::make_unique<irs::ColumnMerger>(sources, nullptr, nullptr, cache);
  merger->Open(kA, out);
  ASSERT_TRUE(
    tests::merge::RunSteps(*merger->MergeColumn(kA, out), [] { return true; }));
  out.Commit(kLive);
  dir.Seal("merged", *out.TakeReader());
  const auto held = live_bytes();
  merger.reset();
  EXPECT_LE(held - live_bytes(),
            static_cast<int64_t>(
              irs::ColumnMerger::KeptRowsBytes(kRows, kLive) * 5 / 4));
  irs::SegmentReader merged = tests::OpenColReader(dir, "merged");
  irs::ReadContext ctx{merged};
  VerifyBigint(
    *merged.Column(kA), ctx, kLive, [](uint64_t) { return true; },
    [](uint64_t g) { return static_cast<int64_t>(g + kRows - kLive); });
#endif
}

TEST_F(ColumnReaderTest, CopiedUncompressedOverflowStringsReadBack) {
  constexpr uint64_t kRows = 5000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kS = 5;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("src")};
    auto& cw = w.OpenColumn(
      kS, duckdb::LogicalType::VARCHAR,
      {.row_group_size = kRgSize, .compression = COMPRESSION_UNCOMPRESSED});
    for (uint64_t pos = 0; pos < kRows;) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        data[k] = duckdb::StringVector::AddString(
          v, "long_string_value_" + std::to_string(pos + k) + "_padding_zzz");
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("src", *w.TakeReader());
  }
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto* source = src.Column(kS);
  ASSERT_NE(source, nullptr);
  {
    irs::ColWriter w{dir.Tracker("dst")};
    auto& cw = w.OpenColumn(kS, duckdb::LogicalType::VARCHAR,
                            {.row_group_size = kRgSize});
    irs::ColumnSource from{*source, src.Ctx()};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader dst = tests::OpenColReader(dir, "dst");
  const auto* copied = dst.Column(kS);
  ASSERT_NE(copied, nullptr);
  ASSERT_EQ(copied->RowCount(), kRows);
  auto state = copied->InitScan(dst.Ctx());
  for (uint64_t pos = 0; pos < kRows;) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    copied->Scan(state, out, take);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      EXPECT_EQ(
        out.GetValue(k).GetValue<std::string>(),
        "long_string_value_" + std::to_string(pos + k) + "_padding_zzz");
    }
    pos += take;
  }
}

TEST_F(ColumnReaderTest, CopiedInMemoryColumnsReadBack) {
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kA = 6;
  irs::StagedColumn staged{.id = kA, .type = duckdb::LogicalType::BIGINT};
  for (uint64_t first = 0; first < 3 * kRgSize; first += STANDARD_VECTOR_SIZE) {
    duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(v);
    for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
      data[k] = static_cast<int64_t>(first + k);
    }
    staged.chunks.push_back(
      irs::WriteChunk{std::move(v), STANDARD_VECTOR_SIZE});
  }
  const auto hot = irs::HotColumnReader::Make(std::move(staged), nullptr);
  const auto rows = hot->RowCount();
  ASSERT_GE(rows, kRgSize);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("dst")};
    auto& cw = w.OpenColumn(kA, duckdb::LogicalType::BIGINT,
                            {.row_group_size = kRgSize});
    irs::ReadContext context;
    irs::ColumnSource from{*hot, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, rows, [] { return true; }));
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader dst = tests::OpenColReader(dir, "dst");
  const auto* copied = dst.Column(kA);
  ASSERT_NE(copied, nullptr);
  ASSERT_EQ(copied->RowCount(), rows);
  VerifyBigint(
    *copied, dst.Ctx(), rows, [](uint64_t) { return true; },
    [](uint64_t g) { return static_cast<int64_t>(g); });
}

TEST_F(ColumnReaderTest, CopiedRowsReadBackLikeTheirSource) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 10000;
  struct Case {
    irs::field_id id;
    duckdb::LogicalType type;
    duckdb::CompressionType compression;
    std::function<duckdb::Value(uint64_t)> value_of;
  };
  const std::vector<Case> cases = {
    {.id = 1,
     .type = duckdb::LogicalType::BIGINT,
     .compression = COMPRESSION_AUTO,
     .value_of =
       [](uint64_t g) {
         return g % 7 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                           : duckdb::Value::BIGINT(static_cast<int64_t>(g * 3));
       }},
    {.id = 2,
     .type = duckdb::LogicalType::VARCHAR,
     .compression = COMPRESSION_AUTO,
     .value_of =
       [](uint64_t g) {
         return g % 5 == 0
                  ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                  : duckdb::Value{absl::StrCat("copied_value_", g % 37)};
       }},
    {.id = 3,
     .type = duckdb::LogicalType::VARCHAR,
     .compression = COMPRESSION_ZSTD,
     .value_of =
       [](uint64_t g) {
         return g % 3 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                           : duckdb::Value{absl::StrCat("zstd_value_", g)};
       }},
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("src")};
    for (const auto& c : cases) {
      auto& cw =
        w.OpenColumn(c.id, c.type,
                     {.row_group_size = kRgSize, .compression = c.compression});
      for (uint64_t pos = 0; pos < kRows;) {
        const auto take =
          std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector v{c.type, STANDARD_VECTOR_SIZE};
        for (duckdb::idx_t k = 0; k < take; ++k) {
          v.SetValue(k, c.value_of(pos + k));
        }
        duckdb::FlatVector::SetSize(v, take);
        cw.Append(v, take);
        pos += take;
      }
    }
    w.Commit(0);
    dir.Seal("src", *w.TakeReader());
  }
  irs::SegmentReader src = tests::OpenColReader(dir, "src");

  struct Run {
    uint64_t first;
    uint64_t count;
  };
  const std::vector<Run> runs = {
    {.first = 0, .count = kRgSize},
    {.first = kRgSize + 100, .count = kRgSize - 100},
    {.first = 2 * kRgSize, .count = kRows - 2 * kRgSize},
    {.first = 50, .count = kRgSize - (kRows - 2 * kRgSize - 100)},
    {.first = 2 * kRgSize, .count = kRows - 2 * kRgSize},
  };
  std::vector<uint64_t> rows;
  for (const auto& run : runs) {
    for (uint64_t row = run.first; row < run.first + run.count; ++row) {
      rows.push_back(row);
    }
  }
  {
    irs::ColWriter w{dir.Tracker("dst")};
    for (const auto& c : cases) {
      auto& cw =
        w.OpenColumn(c.id, c.type,
                     {.row_group_size = kRgSize, .compression = c.compression});
      irs::ReadContext context{src};
      uint64_t row = 0;
      for (const auto& run : runs) {
        irs::ColumnSource from{*src.Column(c.id), context};
        ASSERT_TRUE(
          cw.CopyRows(row, from, run.first, run.count, [] { return true; }));
        row += run.count;
      }
    }
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader dst = tests::OpenColReader(dir, "dst");

  for (const auto& c : cases) {
    const auto* column = dst.Column(c.id);
    ASSERT_NE(nullptr, column);
    ASSERT_EQ(rows.size(), column->RowCount());
    auto state = column->InitScan(dst.Ctx());
    for (uint64_t pos = 0; pos < rows.size();) {
      const auto take =
        std::min<duckdb::idx_t>(rows.size() - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector batch{c.type, STANDARD_VECTOR_SIZE};
      column->Scan(state, batch, take);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto expected = c.value_of(rows[pos + k]);
        EXPECT_TRUE(duckdb::Value::NotDistinctFrom(expected, batch.GetValue(k)))
          << "column " << c.id << " row " << pos + k << ": "
          << expected.ToString() << " != " << batch.GetValue(k).ToString();
      }
      pos += take;
    }
  }

  const auto source = src.Column(1)->DataBlocks();
  const auto copied = dst.Column(1)->DataBlocks();
  ASSERT_EQ(4, copied.size());
  for (size_t block = 0; block != 3; ++block) {
    EXPECT_EQ(kRgSize, copied[block].tuple_count);
  }
  for (const auto [from, to] : {std::pair{0, 0}, std::pair{2, 3}}) {
    EXPECT_EQ(source[from].tuple_count, copied[to].tuple_count);
    EXPECT_EQ(source[from].byte_size, copied[to].byte_size);
    EXPECT_EQ(source[from].codec, copied[to].codec);
  }
}

TEST_F(ColumnReaderTest, CopiesFixedArraysAcrossEncodedBlocks) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr uint64_t kWidth = 65;
  constexpr irs::field_id kId = 1;
  const auto check = [&](auto zero, const duckdb::LogicalType& element) {
    using T = decltype(zero);
    SCOPED_TRACE(element.ToString());
    const auto type = duckdb::LogicalType::ARRAY(element, kWidth);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    {
      irs::ColWriter w{dir.Tracker("src")};
      auto& cw = w.OpenColumn(
        kId, type,
        {.row_group_size = kRgSize,
         .compression = duckdb::CompressionType::COMPRESSION_UNCOMPRESSED});
      for (uint64_t first = 0; first < kRows; first += STANDARD_VECTOR_SIZE) {
        duckdb::Vector batch{type, STANDARD_VECTOR_SIZE};
        auto* values = duckdb::FlatVector::GetDataMutable<T>(
          duckdb::ArrayVector::GetChildMutable(batch));
        for (uint64_t i = 0; i < STANDARD_VECTOR_SIZE * kWidth; ++i) {
          values[i] = static_cast<T>(first * kWidth + i);
        }
        duckdb::FlatVector::SetSize(batch, STANDARD_VECTOR_SIZE);
        cw.Append(batch, STANDARD_VECTOR_SIZE);
      }
      w.Commit(0);
      dir.Seal("src", *w.TakeReader());
    }
    irs::SegmentReader src = tests::OpenColReader(dir, "src");
    const auto* source = src.Column(kId);
    ASSERT_NE(source, nullptr);
    ASSERT_NE(source->Child(), nullptr);
    {
      irs::ColWriter w{dir.Tracker("dst")};
      auto& cw = w.OpenColumn(kId, type, {.row_group_size = kRgSize});
      irs::ReadContext context{src};
      irs::ColumnSource from{*source, context};
      ASSERT_TRUE(cw.CopyRows(1, from, 1, kRows - 2, [] { return true; }));
      w.Commit(0);
      dir.Seal("dst", *w.TakeReader());
    }
    irs::SegmentReader dst = tests::OpenColReader(dir, "dst");
    const auto* column = dst.Column(kId);
    ASSERT_NE(column, nullptr);
    ASSERT_EQ(column->RowCount(), kRows - 1);
    ASSERT_NE(column->Child(), nullptr);

    const auto& source_elements = *source->Child();
    const auto& copied_elements = *column->Child();
    const auto from = source_elements.Locate(kRgSize * kWidth);
    const auto to = copied_elements.Locate(kRgSize * kWidth);
    const auto stop = source_elements.Locate(2 * kRgSize * kWidth).block;
    ASSERT_NE(from.end % kWidth, 0);
    ASSERT_LE(to.block + stop - from.block,
              copied_elements.DataBlocks().size());
    for (size_t i = 0; i < stop - from.block; ++i) {
      const auto& original = source_elements.DataBlocks()[from.block + i];
      const auto& copied = copied_elements.DataBlocks()[to.block + i];
      EXPECT_EQ(source_elements.DataBlockFirstRow(from.block + i),
                copied_elements.DataBlockFirstRow(to.block + i));
      EXPECT_EQ(copied.tuple_count, original.tuple_count);
      EXPECT_EQ(copied.codec, original.codec);
      EXPECT_EQ(copied.byte_size, original.byte_size);
    }

    auto state = column->InitScan(dst.Ctx());
    for (uint64_t first = 0; first < column->RowCount();) {
      const auto take =
        std::min<uint64_t>(column->RowCount() - first, STANDARD_VECTOR_SIZE);
      duckdb::Vector batch{type, STANDARD_VECTOR_SIZE};
      column->Scan(state, batch, take);
      batch.Flatten();
      const auto& valid = duckdb::FlatVector::Validity(batch);
      const auto& child = duckdb::ArrayVector::GetChild(batch);
      const auto* values = duckdb::FlatVector::GetData<T>(child);
      for (uint64_t row = 0; row < take; ++row) {
        const auto source_row = first + row;
        ASSERT_EQ(valid.RowIsValid(row), source_row != 0);
        if (source_row != 0) {
          for (uint64_t i = 0; i < kWidth; ++i) {
            ASSERT_EQ(values[row * kWidth + i],
                      static_cast<T>(source_row * kWidth + i));
          }
        }
      }
      first += take;
    }
  };
  check(float{}, duckdb::LogicalType::FLOAT);
  check(double{}, duckdb::LogicalType::DOUBLE);
  check(int32_t{}, duckdb::LogicalType::INTEGER);
  check(int64_t{}, duckdb::LogicalType::BIGINT);
}

TEST_F(ColumnReaderTest, CopiesOnlyBlocksInTheForcedCodec) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kId = 1;
  const auto value_of = [](uint64_t g) {
    return g % 5 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                      : duckdb::Value{absl::StrCat("forced_value_", g % 37)};
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("src")};
    auto& cw = w.OpenColumn(kId, duckdb::LogicalType::VARCHAR,
                            {.row_group_size = kRgSize});
    for (uint64_t pos = 0; pos < kRows;) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < take; ++k) {
        v.SetValue(k, value_of(pos + k));
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("src", *w.TakeReader());
  }
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto& source = *src.Column(kId);
  ASSERT_TRUE(absl::c_none_of(source.DataBlocks(), [](const auto& block) {
    return block.codec->type == COMPRESSION_ZSTD;
  }));

  {
    irs::ColWriter w{dir.Tracker("probe")};
    auto& cw = w.OpenColumn(kId, duckdb::LogicalType::VARCHAR,
                            {.row_group_size = kRgSize});
    irs::ColumnSource from{source, src.Ctx()};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("probe", *w.TakeReader());
  }
  EXPECT_TRUE(CopiedVerbatim(src, tests::OpenColReader(dir, "probe"), kId));
  {
    irs::ColWriter w{dir.Tracker("dst")};
    auto& cw = w.OpenColumn(
      kId, duckdb::LogicalType::VARCHAR,
      {.row_group_size = kRgSize, .compression = COMPRESSION_ZSTD});
    irs::ReadContext context{src};
    irs::ColumnSource from{source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader dst = tests::OpenColReader(dir, "dst");
  const auto* column = dst.Column(kId);
  ASSERT_NE(nullptr, column);
  ASSERT_EQ(kRows, column->RowCount());
  for (const auto& block : column->DataBlocks()) {
    EXPECT_EQ(COMPRESSION_ZSTD, block.codec->type);
  }
  auto state = column->InitScan(dst.Ctx());
  for (uint64_t pos = 0; pos < kRows;) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector batch{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    column->Scan(state, batch, take);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      EXPECT_TRUE(
        duckdb::Value::NotDistinctFrom(value_of(pos + k), batch.GetValue(k)))
        << "row " << pos + k;
    }
    pos += take;
  }
}

TEST_F(ColumnReaderTest, ForcedCodecTheTypeCannotUseKeepsBlocksCopyable) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kId = 1;
  const auto value_of = [](uint64_t g) {
    return g % 5 == 0
             ? duckdb::Value{duckdb::LogicalType::BIGINT}
             : duckdb::Value::BIGINT(static_cast<int64_t>(g * 7919 % 1000));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("src")};
    auto& cw = w.OpenColumn(kId, duckdb::LogicalType::BIGINT,
                            {.row_group_size = kRgSize});
    for (uint64_t pos = 0; pos < kRows;) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < take; ++k) {
        v.SetValue(k, value_of(pos + k));
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("src", *w.TakeReader());
  }
  irs::SegmentReader src = tests::OpenColReader(dir, "src");
  const auto& source = *src.Column(kId);
  ASSERT_TRUE(absl::c_none_of(source.DataBlocks(), [](const auto& block) {
    return block.codec->type == COMPRESSION_CONSTANT;
  }));

  {
    irs::ColWriter w{dir.Tracker("dst")};
    auto& cw = w.OpenColumn(
      kId, duckdb::LogicalType::BIGINT,
      {.row_group_size = kRgSize, .compression = COMPRESSION_FSST});
    irs::ReadContext context{src};
    irs::ColumnSource from{source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }
  irs::SegmentReader dst = tests::OpenColReader(dir, "dst");
  const auto* column = dst.Column(kId);
  ASSERT_NE(nullptr, column);
  ASSERT_EQ(kRows, column->RowCount());
  const auto blocks = source.DataBlocks();
  const auto copied = column->DataBlocks();
  ASSERT_EQ(blocks.size(), copied.size());
  for (size_t b = 0; b != blocks.size(); ++b) {
    EXPECT_EQ(blocks[b].byte_size, copied[b].byte_size) << "block " << b;
    EXPECT_EQ(blocks[b].codec, copied[b].codec) << "block " << b;
  }
  auto state = column->InitScan(dst.Ctx());
  for (uint64_t pos = 0; pos < kRows;) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector batch{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    column->Scan(state, batch, take);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      EXPECT_TRUE(
        duckdb::Value::NotDistinctFrom(value_of(pos + k), batch.GetValue(k)))
        << "row " << pos + k;
    }
    pos += take;
  }
}

TEST_F(ColumnReaderTest, CopiesBlocksOfAnyTierAtItsLevel) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kId = 1;
  const auto type = duckdb::LogicalType::VARCHAR;
  const auto value_of = [](uint64_t g) {
    return g % 9 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                      : duckdb::Value{absl::StrCat("tier_value_", g)};
  };
  const auto append = [&](irs::ColumnWriter& cw, uint64_t first,
                          uint64_t rows) {
    for (uint64_t pos = 0; pos < rows;) {
      const auto take =
        std::min<duckdb::idx_t>(rows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{type, STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < take; ++k) {
        v.SetValue(k, value_of(first + pos + k));
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
      pos += take;
    }
  };
  const irs::ColumnWriterOptions plain{.row_group_size = kRgSize};
  const irs::ColumnWriterOptions zstd{
    .row_group_size = kRgSize,
    .compression = COMPRESSION_ZSTD,
    .codec_params = {.compression_level = 3},
  };
  const irs::ColumnWriterOptions zstd9{
    .row_group_size = kRgSize,
    .compression = COMPRESSION_ZSTD,
    .codec_params = {.compression_level = 9},
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto write = [&](std::string_view name, irs::WriteTier tier,
                         const irs::ColumnWriterOptions& options) {
    irs::ColWriter w{dir.Tracker(name), tier};
    append(w.OpenColumn(kId, type, options), 0, kRows);
    w.Commit(0);
    dir.Seal(name, *w.TakeReader());
  };
  write("flush", irs::WriteTier::Flush, plain);
  write("merge", irs::WriteTier::Merge, plain);
  write("merge_zstd", irs::WriteTier::Merge, zstd);
  irs::SegmentReader flush = tests::OpenColReader(dir, "flush");
  irs::SegmentReader merge = tests::OpenColReader(dir, "merge");
  irs::SegmentReader merge_zstd = tests::OpenColReader(dir, "merge_zstd");
  EXPECT_EQ(0, flush.Column(kId)->CompressionLevel());
  EXPECT_EQ(0, merge.Column(kId)->CompressionLevel());
  EXPECT_EQ(3, merge_zstd.Column(kId)->CompressionLevel());

  const auto copies = [&](std::string_view name, irs::WriteTier tier,
                          const irs::ColumnWriterOptions& options,
                          const irs::SegmentReader& source) {
    {
      irs::ColWriter w{dir.Tracker(name), tier};
      auto& cw = w.OpenColumn(kId, type, options);
      irs::ReadContext context{source};
      irs::ColumnSource from{*source.Column(kId), context};
      EXPECT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
      w.Commit(0);
      dir.Seal(name, *w.TakeReader());
    }
    return CopiedVerbatim(source, tests::OpenColReader(dir, name), kId);
  };
  EXPECT_TRUE(copies("merge_from_flush", irs::WriteTier::Merge, plain, flush));
  EXPECT_TRUE(copies("merge_from_merge", irs::WriteTier::Merge, plain, merge));
  EXPECT_FALSE(
    copies("merge_from_zstd", irs::WriteTier::Merge, plain, merge_zstd));
  EXPECT_TRUE(copies("flush_from_flush", irs::WriteTier::Flush, plain, flush));
  EXPECT_TRUE(copies("flush_from_merge", irs::WriteTier::Flush, plain, merge));
  EXPECT_TRUE(
    copies("zstd_from_zstd", irs::WriteTier::Merge, zstd, merge_zstd));
  EXPECT_FALSE(
    copies("zstd9_from_zstd", irs::WriteTier::Merge, zstd9, merge_zstd));

  const auto expect_rows = [&](const irs::SegmentReader& reader, uint64_t rows,
                               const std::function<uint64_t(uint64_t)>& row) {
    const auto* column = reader.Column(kId);
    ASSERT_NE(nullptr, column);
    ASSERT_EQ(rows, column->RowCount());
    irs::ReadContext context{reader};
    auto state = column->InitScan(context);
    for (uint64_t pos = 0; pos < rows;) {
      const auto take =
        std::min<duckdb::idx_t>(rows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector batch{type, STANDARD_VECTOR_SIZE};
      column->Scan(state, batch, take);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        EXPECT_TRUE(duckdb::Value::NotDistinctFrom(value_of(row(pos + k)),
                                                   batch.GetValue(k)))
          << "row " << pos + k;
      }
      pos += take;
    }
  };
  {
    irs::ColWriter w{dir.Tracker("copied"), irs::WriteTier::Flush};
    auto& cw = w.OpenColumn(kId, type, plain);
    irs::ReadContext context{merge};
    irs::ColumnSource from{*merge.Column(kId), context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("copied", *w.TakeReader());
  }
  {
    irs::ColWriter w{dir.Tracker("mixed"), irs::WriteTier::Flush};
    auto& cw = w.OpenColumn(kId, type, plain);
    append(cw, 0, 100);
    irs::ReadContext context{merge};
    irs::ColumnSource from{*merge.Column(kId), context};
    ASSERT_TRUE(cw.CopyRows(100, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("mixed", *w.TakeReader());
  }
  {
    irs::ColWriter w{dir.Tracker("merged"), irs::WriteTier::Merge};
    auto& cw = w.OpenColumn(kId, type, plain);
    irs::ReadContext context{flush};
    irs::ColumnSource from{*flush.Column(kId), context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("merged", *w.TakeReader());
  }
  {
    irs::ColWriter w{dir.Tracker("reencoded"), irs::WriteTier::Merge};
    auto& cw = w.OpenColumn(kId, type, zstd9);
    irs::ReadContext context{merge_zstd};
    irs::ColumnSource from{*merge_zstd.Column(kId), context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("reencoded", *w.TakeReader());
  }
  irs::SegmentReader copied = tests::OpenColReader(dir, "copied");
  irs::SegmentReader mixed = tests::OpenColReader(dir, "mixed");
  irs::SegmentReader merged = tests::OpenColReader(dir, "merged");
  irs::SegmentReader reencoded = tests::OpenColReader(dir, "reencoded");
  EXPECT_EQ(9, reencoded.Column(kId)->CompressionLevel());
  expect_rows(copied, kRows, [](uint64_t g) { return g; });
  expect_rows(mixed, kRows + 100,
              [](uint64_t g) { return g < 100 ? g : g - 100; });
  expect_rows(merged, kRows, [](uint64_t g) { return g; });
  expect_rows(reencoded, kRows, [](uint64_t g) { return g; });
  const auto expect_same_blocks = [&](const irs::SegmentReader& source,
                                      const irs::SegmentReader& target) {
    const auto source_blocks = source.Column(kId)->DataBlocks();
    const auto target_blocks = target.Column(kId)->DataBlocks();
    ASSERT_EQ(source_blocks.size(), target_blocks.size());
    for (size_t i = 0; i < source_blocks.size(); ++i) {
      EXPECT_EQ(source_blocks[i].byte_size, target_blocks[i].byte_size);
      EXPECT_EQ(source_blocks[i].codec, target_blocks[i].codec);
    }
  };
  expect_same_blocks(merge, copied);
  expect_same_blocks(flush, merged);
}

struct HotLayout {
  std::vector<duckdb::idx_t> chunks;
  uint64_t rows;
};

void ExpectConcatReadsItsParts(
  const duckdb::LogicalType& type,
  const std::function<duckdb::Value(uint64_t)>& value_of) {
  constexpr irs::field_id kId = 7;
  const std::vector<HotLayout> layouts = {
    {.chunks = {100, STANDARD_VECTOR_SIZE}, .rows = 100 + STANDARD_VECTOR_SIZE},
    {.chunks = {}, .rows = 30},
    {.chunks = {STANDARD_VECTOR_SIZE, 5}, .rows = STANDARD_VECTOR_SIZE + 9},
    {.chunks = {1}, .rows = 1},
    {.chunks = {7, 3}, .rows = 10},
  };
  std::vector<duckdb::Value> expected;
  std::vector<std::unique_ptr<irs::ColumnReader>> sources;
  std::vector<irs::HotColumnPart> parts;
  irs::StagedColumn all{
    .id = kId, .type = type, .distinct = irs::DistinctStats::Exact};
  irs::HotChunkStats stats;
  for (const auto& layout : layouts) {
    const auto first = expected.size();
    const irs::ColumnReader* column = nullptr;
    if (!layout.chunks.empty()) {
      irs::StagedColumn staged{
        .id = kId, .type = type, .distinct = irs::DistinctStats::Exact};
      for (const auto count : layout.chunks) {
        duckdb::Vector v{type, count};
        for (duckdb::idx_t k = 0; k < count; ++k) {
          expected.push_back(value_of(expected.size()));
          v.SetValue(k, expected.back());
        }
        duckdb::FlatVector::SetSize(v, count);
        all.chunks.push_back(irs::WriteChunk{duckdb::Vector::Ref(v), count});
        staged.chunks.push_back(irs::WriteChunk{std::move(v), count});
      }
      column =
        sources
          .emplace_back(irs::HotColumnReader::Make(std::move(staged), &stats))
          .get();
    }
    expected.resize(first + layout.rows, duckdb::Value{type});
    parts.push_back({.column = column, .rows = layout.rows});
  }
  irs::HotChunkStats all_stats;
  const auto reference = irs::HotColumnReader::Make(std::move(all), &all_stats);

  std::vector<std::unique_ptr<irs::ColumnReader>> columns;
  columns.push_back(
    irs::HotColumnReader::Concat(kId, type, irs::DistinctStats::Exact, parts));
  irs::SegmentReader reader{std::move(columns)};
  const auto* concat = reader.Column(kId);
  ASSERT_NE(nullptr, concat);
  ASSERT_EQ(expected.size(), concat->RowCount());

  auto state = concat->InitScan(reader.Ctx());
  for (uint64_t pos = 0; pos < expected.size();) {
    const auto take =
      std::min<duckdb::idx_t>(expected.size() - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector batch{type, STANDARD_VECTOR_SIZE};
    concat->Scan(state, batch, take);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      EXPECT_TRUE(
        duckdb::Value::NotDistinctFrom(expected[pos + k], batch.GetValue(k)))
        << "row " << pos + k << ": " << expected[pos + k].ToString()
        << " != " << batch.GetValue(k).ToString();
    }
    pos += take;
  }

  if (type.id() == duckdb::LogicalTypeId::VARCHAR) {
    const auto blocks = concat->DataBlocks();
    for (size_t i = 0; i < blocks.size(); ++i) {
      const auto first = concat->DataBlockFirstRow(i);
      const auto& block = concat->DataBlocks()[i].statistics;
      for (uint64_t row = first; row < first + blocks[i].tuple_count; ++row) {
        if (expected[row].IsNull()) {
          EXPECT_TRUE(block.CanHaveNull()) << "row " << row;
          continue;
        }
        const auto text = expected[row].GetValue<std::string>();
        EXPECT_NE(duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE,
                  duckdb::StringStats::CheckZonemap(
                    block, duckdb::ExpressionType::COMPARE_EQUAL,
                    duckdb::string_t{text}))
          << "row " << row;
      }
    }
  }

  ASSERT_NE(nullptr, reference->Distinct());
  ASSERT_NE(nullptr, concat->Distinct());
  EXPECT_EQ(reference->Distinct()->GetCount(), concat->Distinct()->GetCount());
}

TEST_F(ColumnReaderTest, ConcatenatedHotStringsReadAsTheirParts) {
  ExpectConcatReadsItsParts(
    duckdb::LogicalType::VARCHAR, [](uint64_t g) -> duckdb::Value {
      if (g % 11 == 0) {
        return duckdb::Value{duckdb::LogicalType::VARCHAR};
      }
      return duckdb::Value{absl::StrCat("concatenated_value_", g % 97)};
    });
}

TEST_F(ColumnReaderTest, ConcatenatedHotStructsReadAsTheirParts) {
  const auto type = duckdb::LogicalType::STRUCT(
    {{"a", duckdb::LogicalType::BIGINT}, {"b", duckdb::LogicalType::VARCHAR}});
  ExpectConcatReadsItsParts(type, [&](uint64_t g) -> duckdb::Value {
    if (g % 11 == 0) {
      return duckdb::Value{type};
    }
    duckdb::child_list_t<duckdb::Value> children;
    children.emplace_back("a", duckdb::Value::BIGINT(static_cast<int64_t>(g)));
    children.emplace_back(
      "b", g % 7 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                      : duckdb::Value{absl::StrCat("nested_value_", g % 13)});
    return duckdb::Value::STRUCT(std::move(children));
  });
}

// A nullable VARCHAR column compresses with dict_fsst, which self-carries nulls
// (dict slot 0 == NULL) and reconstructs them in-band on scan; the validity
// stream is therefore absorbed to a single EMPTY segment (mirror DuckDB
// ValidityCoveredByBasedata). NullsInData() reports this, and a normal Scan
// still yields the correct null mask + values.
TEST_F(ColumnReaderTest, DictFsstValidityAbsorbed) {
  constexpr uint64_t kRows = 6000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kS = 5;
  auto s_valid = [](uint64_t g) { return g % 7 != 0; };
  auto s_val = [](uint64_t g) -> std::string {
    static const char* const vals[] = {"cat", "dog", "bird", "fish", "owl"};
    return vals[g % 5];
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwS = w.OpenColumn(kS, duckdb::LogicalType::VARCHAR,
                             {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v);
      auto& vv = duckdb::FlatVector::ValidityMutable(v);
      vv.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (s_valid(g)) {
          d[k] = duckdb::StringVector::AddString(v, s_val(g));
        } else {
          vv.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cwS.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cs = r.Column(kS);
  ASSERT_NE(cs, nullptr);
  // dict_fsst self-carries nulls -> validity absorbed to EMPTY; NullsInData()
  // reports it so readers scan the data (not the empty validity) for nullness.
  ASSERT_TRUE(tests::NullsInData(*cs));

  auto state = cs->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    cs->Scan(state, result, take);
    result.Flatten();
    const auto* rd = duckdb::FlatVector::GetData<duckdb::string_t>(result);
    const auto& rv = duckdb::FlatVector::Validity(result);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      if (s_valid(g)) {
        ASSERT_TRUE(rv.RowIsValid(k)) << "row " << g;
        EXPECT_EQ(rd[k].GetString(), s_val(g)) << "row " << g;
      } else {
        EXPECT_FALSE(rv.RowIsValid(k)) << "row " << g;
      }
    }
    pos += take;
  }
}

// An all-NULL column's merged stats must hold no values (mirror DuckDB, which
// merges the all-null data + validity segment stats and never unconditionally
// allows values). Regression for the over-approximation that did.
TEST_F(ColumnReaderTest, AllNullColumnMergedStatsHoldNoValues) {
  constexpr uint64_t kRows = 5000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kA = 1;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwA = w.OpenColumn(kA, duckdb::LogicalType::BIGINT,
                             {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto& vv = duckdb::FlatVector::ValidityMutable(v);
      vv.Reset(STANDARD_VECTOR_SIZE);
      vv.SetAllInvalid(static_cast<duckdb::idx_t>(take));
      duckdb::FlatVector::SetSize(v, take);
      cwA.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }
  EXPECT_FALSE(dir.Has(irs::FileName("seg", irs::kColFile)));

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cs = r.Column(kA);
  ASSERT_NE(cs, nullptr);
  const auto& stats = cs->MergedStatistics();
  EXPECT_EQ(stats.NullCount(), kRows);
  EXPECT_EQ(stats.ValueCount(), 0);
}

TEST_F(ColumnReaderTest, DictFsstReusedBatchAcrossChunks) {
  constexpr uint64_t kRows = 5000;
  constexpr uint32_t kRgSize = 8192;
  constexpr irs::field_id kS = 5;
  auto s_valid = [](uint64_t g) { return g % 7 != 0; };
  auto s_val = [](uint64_t g) -> std::string {
    static const char* const v[] = {"a", "bb", "ccc", "dddd", "ee"};
    return v[g % 5];
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cw = w.OpenColumn(kS, duckdb::LogicalType::VARCHAR,
                            {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v);
      auto& vv = duckdb::FlatVector::ValidityMutable(v);
      vv.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (s_valid(g)) {
          d[k] = duckdb::StringVector::AddString(v, s_val(g));
        } else {
          vv.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cs = r.Column(kS);
  ASSERT_NE(cs, nullptr);
  ASSERT_TRUE(tests::NullsInData(*cs));
  auto state = cs->InitScan(r.Ctx());
  duckdb::Vector batch{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  batch.BufferMutable().GetValidityMask().Initialize(STANDARD_VECTOR_SIZE);
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    auto* words = batch.BufferMutable().GetValidityMask().GetData();
    std::memset(words, 0xFF, ((take + 63) / 64) * sizeof(*words));
    cs->ScanCount(state, batch, take, /*result_offset=*/0);
    const auto& m = duckdb::FlatVector::Validity(batch);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      EXPECT_EQ(m.RowIsValid(k), s_valid(g)) << "row " << g;
    }
    pos += take;
  }
}

// Gather an ascending mix of runs + isolated rows spanning several row-groups,
// including NULL rows.
TEST_F(ColumnReaderTest, GatherSparseAndDenseAcrossRowGroups) {
  constexpr uint64_t kRows = 10000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kA = 1;
  auto is_valid = [](uint64_t g) { return g % 10 != 0; };
  auto val = [](uint64_t g) { return static_cast<int64_t>(g); };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwA = w.OpenColumn(kA, duckdb::LogicalType::BIGINT,
                             {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<int64_t>(v);
      auto& vv = duckdb::FlatVector::ValidityMutable(v);
      vv.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (is_valid(g)) {
          d[k] = val(g);
        } else {
          vv.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cwA.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cs = r.Column(kA);
  ASSERT_NE(cs, nullptr);

  Rows rows{{3, 4, 5, 100, 101, 4096, 4097, 8000, 9000, 9999}};
  auto state = cs->InitScan(r.Ctx());
  duckdb::Vector result{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
  irs::column_internal::GatherRows(*cs, state, rows, result, /*out_offset=*/0);
  result.Flatten();
  const auto* rd = duckdb::FlatVector::GetData<int64_t>(result);
  const auto& rv = duckdb::FlatVector::Validity(result);
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto g = rows[i];
    if (!is_valid(g)) {
      EXPECT_FALSE(rv.RowIsValid(i)) << "gathered row " << g;
    } else {
      ASSERT_TRUE(rv.RowIsValid(i)) << "gathered row " << g;
      EXPECT_EQ(rd[i], val(g)) << "gathered row " << g;
    }
  }
}

bool CrossesBlock(const irs::ColumnReader& col, uint64_t anchor,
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

void CheckGathers(const irs::ColumnReader& col, irs::ReadContext& ctx,
                  const ValueOf& value_of, GatherMode mode, uint32_t per_mille,
                  GatherStats& stats) {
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

void ScanRuns(const irs::ColumnReader& col, irs::ColumnReader::ScanState& state,
              uint64_t& cursor, uint64_t anchor,
              const duckdb::SelectionVector& sel, duckdb::idx_t hits,
              duckdb::Vector& out) {
  for (duckdb::idx_t i = 0; i < hits;) {
    duckdb::idx_t run = 1;
    while (i + run < hits &&
           sel.get_index(i + run) == sel.get_index(i + run - 1) + 1) {
      ++run;
    }
    const auto target = anchor + sel.get_index(i);
    col.Skip(state, target - cursor);
    col.ScanCount(state, out, run, i);
    cursor = target + run;
    i += run;
  }
}

std::string RandomText(uint64_t seed, size_t len) {
  std::mt19937_64 rng{seed};
  std::string s(len, ' ');
  for (auto& c : s) {
    c = static_cast<char>('a' + rng() % 26);
  }
  return s;
}

struct GatherCase {
  std::string name;
  duckdb::LogicalType type;
  uint64_t rows;
  ValueOf value_of;
  std::vector<std::string> codecs;
};

TEST_F(ColumnReaderTest, GathersMatchScanAcrossBlocks) {
  const std::vector<GatherCase> cases{
    {"bigint_random",
     duckdb::LogicalType::BIGINT,
     30000,
     [](uint64_t g) {
       return g % 10 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                          : duckdb::Value::BIGINT(
                              static_cast<int64_t>(std::mt19937_64{g}()));
     },
     {"uncompressed"}},
    {"bigint_narrow",
     duckdb::LogicalType::BIGINT,
     30000,
     [](uint64_t g) {
       return duckdb::Value::BIGINT(static_cast<int64_t>(g % 1000));
     },
     {"bitpacking"}},
    {"bigint_runs",
     duckdb::LogicalType::BIGINT,
     30000,
     [](uint64_t g) {
       return g / 500 % 7 == 3
                ? duckdb::Value{duckdb::LogicalType::BIGINT}
                : duckdb::Value::BIGINT(static_cast<int64_t>(g / 500));
     },
     {"rle", "bitpacking"}},
    {"double",
     duckdb::LogicalType::DOUBLE,
     30000,
     [](uint64_t g) { return duckdb::Value::DOUBLE(g * 0.37); },
     {"uncompressed", "alprd"}},
    {"varchar_dict",
     duckdb::LogicalType::VARCHAR,
     30000,
     [](uint64_t g) {
       static const char* const kWords[] = {"cat", "dog", "bird", "fish",
                                            "owl"};
       return g % 9 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                         : duckdb::Value{kWords[g % 5]};
     },
     {"zstd", "uncompressed", "dict_fsst", "fsst", "lz4", "fsst12", "fsst_plus",
      "onpair"}},
    {"varchar_unique",
     duckdb::LogicalType::VARCHAR,
     30000,
     [](uint64_t g) {
       return duckdb::Value{"value_" + std::to_string(g) + "_" +
                            RandomText(g, 24)};
     },
     {"zstd", "uncompressed", "dict_fsst", "fsst", "lz4", "fsst12", "fsst_plus",
      "onpair"}},
    {"varchar_long",
     duckdb::LogicalType::VARCHAR,
     6000,
     [](uint64_t g) {
       return g % 11 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                          : duckdb::Value{RandomText(g, 500 + g % 2000)};
     },
     {"zstd", "uncompressed", "dict_fsst", "fsst", "lz4", "fsst12", "fsst_plus",
      "onpair"}},
  };
  constexpr irs::field_id kId = 1;
  for (const auto& c : cases) {
    std::vector<std::string> codecs{"auto"};
    codecs.insert(codecs.end(), c.codecs.begin(), c.codecs.end());
    for (const auto& codec : codecs) {
      SCOPED_TRACE(c.name + " " + codec);
      const tests::ScopedSetting forced{"force_compression",
                                        duckdb::Value{codec}};
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      WriteColumn(dir, kId, c.type, c.rows, 4096, c.value_of);
      irs::SegmentReader r = tests::OpenColReader(dir, "seg");
      const auto* col = r.Column(kId);
      ASSERT_NE(col, nullptr);
      ASSERT_EQ(col->RowCount(), c.rows);
      if (codec != "auto") {
        const auto forced =
          duckdb::EnumFromString<duckdb::CompressionType>(codec);
        ASSERT_TRUE(irs::codecs::IsCodec(forced));
        EXPECT_TRUE(absl::c_any_of(col->DataBlocks(), [&](const auto& b) {
          return b.codec->type == forced;
        }));
      }
      GatherStats stats;
      for (const auto mode : {GatherMode::Dense, GatherMode::Scatter,
                              GatherMode::ScatterAppend, GatherMode::Mixed}) {
        for (const uint32_t per_mille : {1u, 10u, 50u, 200u, 600u, 1000u}) {
          SCOPED_TRACE(testing::Message() << "mode " << static_cast<int>(mode)
                                          << " per_mille " << per_mille);
          CheckGathers(*col, r.Ctx(), c.value_of, mode, per_mille, stats);
          if (HasFatalFailure()) {
            return;
          }
        }
      }
      EXPECT_GT(stats.crossing, 0u) << "of " << stats.windows << " windows";
    }
  }
}

TEST_F(ColumnReaderTest, RepeatedMapGathersMatchValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 30000;
  const auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                             duckdb::LogicalType::VARCHAR);
  const auto list_of = [](uint64_t g) -> uint64_t {
    return g % 7 == 0 ? kRows + g : g * 2654435761 % 997;
  };
  const ValueOf value_of = [&](uint64_t g) {
    if (g % 23 == 0) {
      return duckdb::Value{type};
    }
    const auto list = list_of(g);
    std::vector<duckdb::Value> keys;
    std::vector<duckdb::Value> values;
    for (uint64_t k = 0; k < list % 4; ++k) {
      keys.emplace_back(absl::StrCat("key-", k));
      values.emplace_back(absl::StrCat("value-of-list-", list, "-", k));
    }
    return duckdb::Value::MAP(duckdb::LogicalType::VARCHAR,
                              duckdb::LogicalType::VARCHAR, std::move(keys),
                              std::move(values));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteColumn(dir, kId, type, kRows, 4096, value_of);
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  uint64_t elements = 0;
  for (uint64_t g = 0; g < kRows; ++g) {
    elements += g % 23 == 0 ? 0 : list_of(g) % 4;
  }
  EXPECT_LT(col->Child()->RowCount() * 2, elements);
  GatherStats stats;
  for (const auto mode : {GatherMode::Dense, GatherMode::Scatter,
                          GatherMode::ScatterAppend, GatherMode::Mixed}) {
    for (const uint32_t per_mille : {1u, 10u, 50u, 200u, 600u, 1000u}) {
      SCOPED_TRACE(testing::Message() << "mode " << static_cast<int>(mode)
                                      << " per_mille " << per_mille);
      CheckGathers(*col, r.Ctx(), value_of, mode, per_mille, stats);
      if (HasFatalFailure()) {
        return;
      }
    }
  }
  EXPECT_GT(stats.crossing, 0u) << "of " << stats.windows << " windows";
}

TEST_F(ColumnReaderTest, GathersOfAStructWithManyFieldsMatchValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 5000;
  constexpr uint64_t kFields = 70;
  duckdb::child_list_t<duckdb::LogicalType> fields;
  for (uint64_t field = 0; field != kFields; ++field) {
    fields.emplace_back(absl::StrCat("f", field),
                        field % 3 == 0 ? duckdb::LogicalType::VARCHAR
                                       : duckdb::LogicalType::BIGINT);
  }
  const auto type = duckdb::LogicalType::STRUCT(fields);
  const ValueOf value_of = [&](uint64_t row) {
    if (row % 31 == 0) {
      return duckdb::Value{type};
    }
    std::vector<duckdb::Value> values;
    for (uint64_t field = 0; field != kFields; ++field) {
      const auto number = static_cast<int64_t>(row * kFields + field);
      values.push_back(
        row % 17 == field % 17 ? duckdb::Value{fields[field].second}
        : field % 3 == 0       ? duckdb::Value{absl::StrCat("text-", number)}
                               : duckdb::Value::BIGINT(number));
    }
    return duckdb::Value::STRUCT(type, std::move(values));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteColumn(dir, kId, type, kRows, 4096, value_of);
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_TRUE(col);
  GatherStats stats;
  for (const auto mode : {GatherMode::Dense, GatherMode::Scatter,
                          GatherMode::ScatterAppend, GatherMode::Mixed}) {
    for (const uint32_t per_mille : {10u, 200u, 1000u}) {
      SCOPED_TRACE(testing::Message() << "mode " << static_cast<int>(mode)
                                      << " per_mille " << per_mille);
      CheckGathers(*col, r.Ctx(), value_of, mode, per_mille, stats);
      if (HasFatalFailure()) {
        return;
      }
    }
  }
}

TEST_F(ColumnReaderTest, FrontCodedRowsGatherForEverySmallSelectionOfAGroup) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 5 * STANDARD_VECTOR_SIZE;
  constexpr uint32_t kGroup = 16;
  constexpr uint32_t kShared[kGroup] = {0,  12, 12, 5, 9, 9,  9, 2,
                                        30, 31, 32, 1, 0, 20, 3, 20};
  constexpr std::string_view kBase =
    "the-quick-brown-fox-jumps-over-the-lazy-dog";
  const ValueOf value_of = [&](uint64_t g) {
    return duckdb::Value{
      absl::StrCat(kBase.substr(0, kShared[g % kGroup]), "#", g * 7919)};
  };
  for (const std::string codec : {"fsst", "fsst12"}) {
    SCOPED_TRACE(codec);
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{codec}};
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, 4096, value_of);
    irs::SegmentReader r = tests::OpenColReader(dir, "seg");
    const auto* col = r.Column(kId);
    ASSERT_NE(col, nullptr);
    for (uint32_t rows = 1; rows < (1u << kGroup); ++rows) {
      if (std::popcount(rows) > 3 && rows % 97 != 0) {
        continue;
      }
      SCOPED_TRACE(testing::Message() << "rows " << rows);
      auto state = col->InitScan(r.Ctx());
      duckdb::Vector out{col->Type(), STANDARD_VECTOR_SIZE};
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::idx_t hits = 0;
      for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
        if ((rows >> (i % kGroup) & 1) != 0) {
          sel.set_index(hits++, i);
        }
      }
      const uint64_t anchor = STANDARD_VECTOR_SIZE + rows % kGroup;
      col->GatherDense(state, anchor, sel, hits, STANDARD_VECTOR_SIZE, out);
      for (duckdb::idx_t i = 0; i < hits; ++i) {
        const auto row = anchor + sel.get_index(i);
        ASSERT_TRUE(
          duckdb::Value::NotDistinctFrom(out.GetValue(i), value_of(row)))
          << "row " << row << " got " << out.GetValue(i).ToString();
      }
      duckdb::Vector scanned{col->Type(), STANDARD_VECTOR_SIZE};
      const uint64_t next = anchor + STANDARD_VECTOR_SIZE;
      uint64_t cursor = next;
      ScanRuns(*col, state, cursor, next, sel, hits, scanned);
      for (duckdb::idx_t i = 0; i < hits; ++i) {
        const auto row = next + sel.get_index(i);
        ASSERT_TRUE(
          duckdb::Value::NotDistinctFrom(scanned.GetValue(i), value_of(row)))
          << "run by run: row " << row << " got "
          << scanned.GetValue(i).ToString();
      }
      duckdb::Vector appended{col->Type(), STANDARD_VECTOR_SIZE};
      const uint64_t last = next + STANDARD_VECTOR_SIZE;
      const auto half = hits / 2;
      col->GatherScatter(state, last, sel, half, appended, 0);
      const duckdb::SelectionVector rest{sel.data() + half, hits - half};
      col->GatherScatter(state, last, rest, hits - half, appended, half);
      for (duckdb::idx_t i = 0; i < hits; ++i) {
        const auto row = last + sel.get_index(i);
        ASSERT_TRUE(
          duckdb::Value::NotDistinctFrom(appended.GetValue(i), value_of(row)))
          << "appended: row " << row << " got "
          << appended.GetValue(i).ToString();
      }
    }
  }
}

TEST_F(ColumnReaderTest, AppendingGathersStopAtTheLastStoredRow) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 3 * STANDARD_VECTOR_SIZE;
  const ValueOf value_of = [](uint64_t g) {
    return duckdb::Value::BIGINT(static_cast<int64_t>(g / 100));
  };
  for (const std::string codec : {"rle", "bitpacking"}) {
    SCOPED_TRACE(codec);
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{codec}};
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteColumn(dir, kId, duckdb::LogicalType::BIGINT, kRows, 4096, value_of);
    irs::SegmentReader r = tests::OpenColReader(dir, "seg");
    const auto* col = r.Column(kId);
    ASSERT_NE(col, nullptr);
    for (const duckdb::idx_t stored : {duckdb::idx_t{10}, duckdb::idx_t{100}}) {
      SCOPED_TRACE(stored);
      auto state = col->InitScan(r.Ctx());
      duckdb::Vector out{col->Type(), STANDARD_VECTOR_SIZE};
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::idx_t hits = 0;
      for (; hits < stored; ++hits) {
        sel.set_index(hits, hits * 3);
      }
      for (duckdb::idx_t i = 0; i < 5; ++i) {
        sel.set_index(hits++, 3 * STANDARD_VECTOR_SIZE + i);
      }
      const uint64_t anchor = kRows - 3 * stored;
      col->GatherScatter(state, anchor, sel, hits, out, 0);
      for (duckdb::idx_t i = 0; i < stored; ++i) {
        const auto row = anchor + sel.get_index(i);
        ASSERT_TRUE(
          duckdb::Value::NotDistinctFrom(out.GetValue(i), value_of(row)))
          << "row " << row << " got " << out.GetValue(i).ToString();
      }
    }
  }
}

TEST_F(ColumnReaderTest, FrontCodedRunsOfEveryLengthScanRunByRun) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 6 * STANDARD_VECTOR_SIZE;
  constexpr std::string_view kBase =
    "the-quick-brown-fox-jumps-over-the-lazy-dog";
  const ValueOf value_of = [&](uint64_t g) {
    return duckdb::Value{
      absl::StrCat(kBase.substr(0, (g * 11) % 40), "#", g * 7919)};
  };
  std::vector<uint64_t> selected;
  for (uint64_t row = 3, k = 0; row < kRows; ++k) {
    const uint64_t run = 1 + (k * 7) % 70;
    for (uint64_t i = 0; i < run && row + i < kRows; ++i) {
      selected.push_back(row + i);
    }
    row += run + 1 + (k * 3) % 5;
  }
  for (const std::string codec : {"fsst", "fsst12", "fsst_plus", "onpair"}) {
    SCOPED_TRACE(codec);
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{codec}};
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, 4096, value_of);
    irs::SegmentReader r = tests::OpenColReader(dir, "seg");
    const auto* col = r.Column(kId);
    ASSERT_NE(col, nullptr);
    auto state = col->InitScan(r.Ctx());
    uint64_t cursor = 0;
    size_t at = 0;
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::idx_t hits = 0;
      for (;
           at < selected.size() && selected[at] < anchor + STANDARD_VECTOR_SIZE;
           ++at) {
        sel.set_index(hits++, selected[at] - anchor);
      }
      ASSERT_GT(hits, 64u);
      duckdb::Vector out{col->Type(), STANDARD_VECTOR_SIZE};
      ScanRuns(*col, state, cursor, anchor, sel, hits, out);
      for (duckdb::idx_t i = 0; i < hits; ++i) {
        const auto row = anchor + sel.get_index(i);
        ASSERT_TRUE(
          duckdb::Value::NotDistinctFrom(out.GetValue(i), value_of(row)))
          << "row " << row << " got " << out.GetValue(i).ToString();
      }
    }
  }
}

TEST_F(ColumnReaderTest, GatherFilterReleasesPassedBlocks) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 60000;
  const std::string bound = "https://example.com/n";
  const ValueOf value_of = [](uint64_t g) {
    return duckdb::Value{
      absl::StrCat("https://example.com/", RandomText(g % 5000, 40))};
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{"dict_fsst"}};
    WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, 4096, value_of);
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().size(), 4u);

  const auto filter = tests::Compared(
    duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO, duckdb::Value{bound});
  const auto filter_state = filter.State();
  auto state = col->InitScan(r.Ctx());
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
    const auto span = std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
    duckdb::Vector scratch{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i < span; ++i) {
      sel.set_index(i, i);
    }
    const auto approved =
      col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                        irs::NullCheckKind::None, scratch);
    std::vector<uint64_t> want;
    for (duckdb::idx_t i = 0; i < span; ++i) {
      if (value_of(anchor + i).GetValue<std::string>() >= bound) {
        want.push_back(i);
      }
    }
    ASSERT_EQ(approved, want.size()) << "span at " << anchor;
    for (duckdb::idx_t i = 0; i < approved; ++i) {
      ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
    }
    ASSERT_LE(state.segments.size(), 2u) << "span at " << anchor;
    ASSERT_LE(state.st.previous_states.size(), 1u) << "span at " << anchor;
  }
}

TEST_F(ColumnReaderTest, PatchedColumnsReadTheirPatchedValues) {
  struct PatchCase {
    std::string name;
    duckdb::LogicalType type;
    ValueOf base;
    ValueOf first;
    ValueOf second;
    duckdb::Value bound;
    std::vector<std::string> codecs;
  };
  const std::vector<PatchCase> cases{
    {"bigint",
     duckdb::LogicalType::BIGINT,
     [](uint64_t g) {
       return g % 10 == 0
                ? duckdb::Value{duckdb::LogicalType::BIGINT}
                : duckdb::Value::BIGINT(static_cast<int64_t>(g % 1000));
     },
     [](uint64_t g) {
       return g % 5 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                         : duckdb::Value::BIGINT(int64_t{1} << 40 | int64_t(g));
     },
     [](uint64_t g) { return duckdb::Value::BIGINT(-static_cast<int64_t>(g)); },
     duckdb::Value::BIGINT(500),
     {"bitpacking", "rle", "uncompressed", "missing"}},
    {"varchar",
     duckdb::LogicalType::VARCHAR,
     [](uint64_t g) {
       static const char* const kWords[] = {"cat", "dog", "bird", "fish",
                                            "owl"};
       return g % 9 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                         : duckdb::Value{kWords[g % 5]};
     },
     [](uint64_t g) {
       return g % 4 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                         : duckdb::Value{"patched_" + RandomText(g, 20)};
     },
     [](uint64_t g) { return duckdb::Value{"again_" + std::to_string(g)}; },
     duckdb::Value{"dog"},
     {"dict_fsst", "zstd", "uncompressed", "missing"}},
  };
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 30000;
  for (const auto& c : cases) {
    for (const auto& codec : c.codecs) {
      SCOPED_TRACE(c.name + " " + codec);
      const bool missing = codec == "missing";
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      {
        const tests::ScopedSetting forced{
          "force_compression", duckdb::Value{missing ? "auto" : codec}};
        WriteColumn(dir, kId, c.type, kRows, 4096, c.base);
      }
      irs::SegmentReader r = tests::OpenColReader(dir, "seg");
      const irs::NullColumnReader absent{kId, c.type, kRows};
      const auto* col = missing ? &absent : r.Column(kId);
      ASSERT_NE(col, nullptr);
      const ValueOf base =
        missing ? ValueOf{[&](uint64_t) { return duckdb::Value{c.type}; }}
                : c.base;

      std::vector<uint64_t> first_rows;
      std::vector<uint64_t> second_rows;
      for (uint64_t g = 0; g < kRows; ++g) {
        if (g % 13 == 0 || (g >= 5000 && g < 5100) || g == kRows - 1) {
          first_rows.push_back(g);
        }
        if (g % 26 == 0 || (g >= 9000 && g < 11100)) {
          second_rows.push_back(g);
        }
      }
      const auto in = [](const std::vector<uint64_t>& rows, uint64_t g) {
        return absl::c_binary_search(rows, g);
      };
      const ValueOf model = [&](uint64_t g) {
        if (in(second_rows, g)) {
          return c.second(g);
        }
        return in(first_rows, g) ? c.first(g) : base(g);
      };
      const auto first = MergePatch(nullptr, c.type, first_rows, c.first);
      const auto patch = MergePatch(first.get(), c.type, second_rows, c.second);
      std::vector<uint64_t> both;
      absl::c_set_union(first_rows, second_rows, std::back_inserter(both));
      ASSERT_EQ(first->Count(), first_rows.size());
      ASSERT_EQ(patch->Count(), both.size());

      const irs::PatchedColumnReader patched{*col, patch};
      ASSERT_EQ(patched.RowCount(), kRows);
      {
        auto state = patched.InitScan(r.Ctx());
        for (uint64_t pos = 0; pos < kRows;) {
          const auto take =
            std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
          duckdb::Vector result{c.type, STANDARD_VECTOR_SIZE};
          patched.Scan(state, result, take);
          for (duckdb::idx_t k = 0; k < take; ++k) {
            ASSERT_TRUE(duckdb::Value::NotDistinctFrom(result.GetValue(k),
                                                       model(pos + k)))
              << "scanned row " << pos + k;
          }
          pos += take;
        }
      }
      {
        auto state = patched.InitScan(r.Ctx());
        patched.Skip(state, 8990);
        duckdb::Vector result{c.type, STANDARD_VECTOR_SIZE};
        patched.ScanCount(state, result, 100, 7);
        for (duckdb::idx_t k = 0; k < 100; ++k) {
          ASSERT_TRUE(duckdb::Value::NotDistinctFrom(result.GetValue(7 + k),
                                                     model(8990 + k)))
            << "counted row " << 8990 + k;
        }
      }
      GatherStats stats;
      for (const auto mode : {GatherMode::Dense, GatherMode::Scatter,
                              GatherMode::ScatterAppend, GatherMode::Mixed}) {
        for (const uint32_t per_mille : {1u, 50u, 600u, 1000u}) {
          SCOPED_TRACE(testing::Message() << "mode " << static_cast<int>(mode)
                                          << " per_mille " << per_mille);
          CheckGathers(patched, r.Ctx(), model, mode, per_mille, stats);
          ASSERT_FALSE(HasFatalFailure());
        }
      }
      {
        std::vector<uint64_t> order(kRows);
        std::iota(order.begin(), order.end(), uint64_t{0});
        std::shuffle(order.begin(), order.end(), std::mt19937_64{7});
        irs::ColumnReader::PointReader reader{r, patched};
        duckdb::Vector out{c.type, 1};
        for (const auto g : order) {
          duckdb::FlatVector::ValidityMutable(out).Reset();
          const bool valid = reader.FetchRow(g, out, 0);
          const auto want = model(g);
          ASSERT_EQ(valid, !want.IsNull()) << "point row " << g;
          if (valid) {
            ASSERT_TRUE(duckdb::Value::NotDistinctFrom(out.GetValue(0), want))
              << "point row " << g;
          }
        }
      }
      const auto& merged = patched.MergedStatistics();
      ASSERT_TRUE(merged.CanHaveNull());
      for (uint64_t g = 0; g < kRows; g += 997) {
        const auto value = model(g);
        if (value.IsNull()) {
          continue;
        }
        const auto block = patched.Locate(g).block;
        const auto& rg = patched.DataBlocks()[block].statistics;
        const auto eq =
          tests::Compared(duckdb::ExpressionType::COMPARE_EQUAL, value);
        ASSERT_NE(eq.CheckStatistics(rg),
                  duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE)
          << "zonemap of row " << g;
        ASSERT_NE(eq.CheckStatistics(merged),
                  duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE)
          << "merged stats of row " << g;
      }
      CheckPatchedFilter(
        patched, r.Ctx(), model,
        tests::Compared(duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                        c.bound),
        irs::NullCheckKind::None,
        [&](const duckdb::Value& v) { return !v.IsNull() && v >= c.bound; });
      ASSERT_FALSE(HasFatalFailure());
      CheckPatchedFilter(patched, r.Ctx(), model, tests::NullChecked(true),
                         irs::NullCheckKind::IsNull,
                         [](const duckdb::Value& v) { return v.IsNull(); });
      ASSERT_FALSE(HasFatalFailure());
    }
  }
}

TEST_F(ColumnReaderTest, NestedGathersMatchScan) {
  duckdb::child_list_t<duckdb::LogicalType> fields;
  fields.emplace_back("a", duckdb::LogicalType::BIGINT);
  fields.emplace_back("b", duckdb::LogicalType::VARCHAR);
  const auto stype = duckdb::LogicalType::STRUCT(fields);
  const auto ltype = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);
  const auto atype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::INTEGER, 3);
  const std::vector<GatherCase> cases{
    {"struct",
     stype,
     20000,
     [stype](uint64_t g) {
       if (g % 13 == 0) {
         return duckdb::Value{stype};
       }
       return duckdb::Value::STRUCT(
         stype, {g % 10 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                             : duckdb::Value::BIGINT(static_cast<int64_t>(g)),
                 duckdb::Value{"value_" + std::to_string(g) + "_" +
                               RandomText(g, 8)}});
     },
     {"uncompressed", "dict_fsst"}},
    {"struct with a nullable field in every other vector",
     stype,
     20000,
     [stype](uint64_t g) {
       const bool null = (g / STANDARD_VECTOR_SIZE) % 2 == 0 && g % 500 == 3;
       return duckdb::Value::STRUCT(
         stype, {null ? duckdb::Value{duckdb::LogicalType::BIGINT}
                      : duckdb::Value::BIGINT(static_cast<int64_t>(g)),
                 duckdb::Value{"value_" + std::to_string(g)}});
     },
     {"uncompressed"}},
    {"list",
     ltype,
     20000,
     [](uint64_t g) {
       if (g % 17 == 0) {
         return duckdb::Value{
           duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT)};
       }
       std::vector<duckdb::Value> items;
       for (uint64_t i = 0; i < g % 5; ++i) {
         items.push_back(duckdb::Value::BIGINT(static_cast<int64_t>(g + i)));
       }
       return duckdb::Value::LIST(duckdb::LogicalType::BIGINT,
                                  std::move(items));
     },
     {"uncompressed"}},
    {"array",
     atype,
     20000,
     [atype](uint64_t g) {
       if (g % 19 == 0) {
         return duckdb::Value{atype};
       }
       return duckdb::Value::ARRAY(
         duckdb::LogicalType::INTEGER,
         {duckdb::Value::INTEGER(static_cast<int32_t>(g)),
          duckdb::Value::INTEGER(static_cast<int32_t>(g * 2)),
          g % 7 == 0 ? duckdb::Value{duckdb::LogicalType::INTEGER}
                     : duckdb::Value::INTEGER(static_cast<int32_t>(g * 3))});
     },
     {"uncompressed"}},
  };
  constexpr irs::field_id kId = 1;
  for (const auto& c : cases) {
    std::vector<std::string> codecs{"auto"};
    codecs.insert(codecs.end(), c.codecs.begin(), c.codecs.end());
    for (const auto& codec : codecs) {
      SCOPED_TRACE(c.name + " " + codec);
      const tests::ScopedSetting forced{"force_compression",
                                        duckdb::Value{codec}};
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      WriteColumn(dir, kId, c.type, c.rows, 4096, c.value_of);
      irs::SegmentReader r = tests::OpenColReader(dir, "seg");
      const auto* col = r.Column(kId);
      ASSERT_NE(col, nullptr);
      ASSERT_EQ(col->RowCount(), c.rows);
      GatherStats stats;
      for (const auto mode : {GatherMode::Dense, GatherMode::Scatter,
                              GatherMode::ScatterAppend, GatherMode::Mixed}) {
        for (const uint32_t per_mille : {1u, 10u, 50u, 200u, 1000u}) {
          SCOPED_TRACE(testing::Message() << "mode " << static_cast<int>(mode)
                                          << " per_mille " << per_mille);
          CheckGathers(*col, r.Ctx(), c.value_of, mode, per_mille, stats);
          if (HasFatalFailure()) {
            return;
          }
        }
      }
    }
  }
}

// Point fetches (FetchRow) of scattered single rows on BIGINT and VARCHAR
// (incl. overflow + NULL), across row-group boundaries.
TEST_F(ColumnReaderTest, PointFetchRow) {
  constexpr uint64_t kRows = 6000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kA = 1;  // BIGINT
  constexpr irs::field_id kS = 5;  // VARCHAR

  auto a_valid = [](uint64_t g) { return g % 10 != 0; };
  auto a_val = [](uint64_t g) { return static_cast<int64_t>(g); };
  auto s_valid = [](uint64_t g) { return g % 13 != 0; };
  auto s_val = [](uint64_t g) -> std::string {
    return g % 3 == 0 ? "long_string_value_" + std::to_string(g) + "_pad_pad_zz"
                      : "s" + std::to_string(g % 100);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwA = w.OpenColumn(kA, duckdb::LogicalType::BIGINT,
                             {.row_group_size = kRgSize});
    auto& cwS = w.OpenColumn(kS, duckdb::LogicalType::VARCHAR,
                             {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector va{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      duckdb::Vector vs{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* da = duckdb::FlatVector::GetDataMutable<int64_t>(va);
      auto* ds = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vs);
      auto& maska = duckdb::FlatVector::ValidityMutable(va);
      auto& masks = duckdb::FlatVector::ValidityMutable(vs);
      maska.Reset(STANDARD_VECTOR_SIZE);
      masks.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (a_valid(g)) {
          da[k] = a_val(g);
        } else {
          maska.SetInvalid(k);
        }
        if (s_valid(g)) {
          ds[k] = duckdb::StringVector::AddString(vs, s_val(g));
        } else {
          masks.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(va, take);
      duckdb::FlatVector::SetSize(vs, take);
      cwA.Append(va, take);
      cwS.Append(vs, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ca = r.Column(kA);
  const auto* cs = r.Column(kS);
  ASSERT_NE(ca, nullptr);
  ASSERT_NE(cs, nullptr);

  const uint64_t probes[] = {0, 1, 30, 100, 4095, 4096, 4097, 5999};
  duckdb::Vector outa{duckdb::LogicalType::BIGINT, 1};
  duckdb::Vector outs{duckdb::LogicalType::VARCHAR, 1};
  irs::ColumnReader::PointReader pa{r, *ca};
  irs::ColumnReader::PointReader ps{r, *cs};
  for (const auto g : probes) {
    duckdb::FlatVector::ValidityMutable(outa).Reset();
    pa.FetchRow(g, outa, 0);
    if (!a_valid(g)) {
      EXPECT_FALSE(duckdb::FlatVector::Validity(outa).RowIsValid(0)) << g;
    } else {
      ASSERT_TRUE(duckdb::FlatVector::Validity(outa).RowIsValid(0)) << g;
      EXPECT_EQ(duckdb::FlatVector::GetData<int64_t>(outa)[0], a_val(g)) << g;
    }

    duckdb::FlatVector::ValidityMutable(outs).Reset();
    ps.FetchRow(g, outs, 0);
    if (!s_valid(g)) {
      EXPECT_FALSE(duckdb::FlatVector::Validity(outs).RowIsValid(0)) << g;
    } else {
      ASSERT_TRUE(duckdb::FlatVector::Validity(outs).RowIsValid(0)) << g;
      EXPECT_EQ(
        duckdb::FlatVector::GetData<duckdb::string_t>(outs)[0].GetString(),
        s_val(g))
        << g;
    }
  }
}

struct PointCodecCase {
  std::string name;
  duckdb::LogicalType type;
  duckdb::CompressionType codec;
  std::function<bool(uint64_t)> valid;
  std::function<duckdb::Value(uint64_t)> value;
  std::optional<duckdb::CompressionType> validity_codec = std::nullopt;
};

void CheckPointFetch(const PointCodecCase& c) {
  constexpr uint64_t kRows = 20000;
  constexpr uint32_t kRgSize = 8192;
  constexpr irs::field_id kField = 1;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cw = w.OpenColumn(
      kField, c.type, {.row_group_size = kRgSize, .compression = c.codec});
    for (uint64_t pos = 0; pos < kRows;) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{c.type, STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        v.SetValue(k, c.valid(g) ? c.value(g) : duckdb::Value{c.type});
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr) << c.name;
  std::string codecs;
  for (const auto& block : col->DataBlocks()) {
    absl::StrAppend(&codecs, duckdb::CompressionTypeToString(block.codec->type),
                    " ");
  }
  ASSERT_TRUE(std::ranges::any_of(
    col->DataBlocks(),
    [&](const auto& block) {
      return duckdb::CompressionTypeToString(block.codec->type) ==
             duckdb::CompressionTypeToString(c.codec);
    }))
    << c.name << ": " << codecs;
  if (c.validity_codec) {
    ASSERT_NE(col->Validity(), nullptr) << c.name;
    ASSERT_TRUE(std::ranges::any_of(
      col->Validity()->DataBlocks(),
      [&](const auto& block) {
        return duckdb::CompressionTypeToString(block.codec->type) ==
               duckdb::CompressionTypeToString(*c.validity_codec);
      }))
      << c.name;
  }

  std::vector<uint64_t> order(kRows);
  std::iota(order.begin(), order.end(), uint64_t{0});
  std::shuffle(order.begin(), order.end(), std::mt19937_64{42});
  for (uint64_t g = kRows; g-- > 0;) {
    order.push_back(g);
  }
  for (uint64_t g = 0; g < kRows; ++g) {
    order.push_back(g);
  }
  irs::ColumnReader::PointReader reader{r, *col};
  duckdb::Vector out{c.type, 1};
  for (const auto g : order) {
    duckdb::FlatVector::ValidityMutable(out).Reset();
    const bool valid = reader.FetchRow(g, out, 0);
    ASSERT_EQ(valid, c.valid(g)) << c.name << " row " << g;
    if (valid) {
      const auto got = out.GetValue(0);
      const auto want = c.value(g);
      ASSERT_TRUE(duckdb::Value::NotDistinctFrom(got, want))
        << c.name << " row " << g << ": " << got.ToString()
        << " != " << want.ToString();
    }
  }
}

TEST_F(ColumnReaderTest, ReopenedBlockKeepsItsId) {
  constexpr irs::field_id kField = 1;
  constexpr uint32_t kRgSize = 2048;
  constexpr uint64_t kRows = 4 * kRgSize;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteColumn(dir, kField, duckdb::LogicalType::BIGINT, kRows, kRgSize,
              [](uint64_t g) {
                return duckdb::Value::BIGINT(static_cast<int64_t>(g * g));
              });
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  const auto blocks = col->DataBlocks().size();
  ASSERT_GT(blocks, 1);
  const auto last = [](const irs::codecs::ColumnSegment& segment) {
    irs::codecs::ColumnFetchState state;
    duckdb::Vector out{duckdb::LogicalType::BIGINT, 1};
    const duckdb::idx_t row = segment.count - 1;
    segment.function.fetch_rows(
      segment, state, &row, 1, out,
      *duckdb::FlatVector::IncrementalSelectionVector(), 0);
    return duckdb::FlatVector::GetData<int64_t>(out)[0];
  };
  irs::ReadContext ctx{r, /*random_access=*/true};
  std::set<duckdb::block_id_t> ids;
  for (int round = 0; round < 3; ++round) {
    for (size_t block = 0; block != blocks; ++block) {
      SCOPED_TRACE(absl::StrCat("round ", round, " block ", block));
      const auto segment = col->OpenSegment(block, ctx);
      ASSERT_TRUE(segment->block);
      ids.insert(segment->block->BlockId());
      const auto again = col->OpenSegment(block, ctx);
      EXPECT_EQ(again->block, segment->block);
      const auto g = col->DataBlockFirstRow(block) + segment->count - 1;
      const auto want = static_cast<int64_t>(g * g);
      EXPECT_EQ(last(*segment), want);
      EXPECT_EQ(last(*again), want);
    }
  }
  EXPECT_EQ(ids.size(), blocks);
}

TEST_F(ColumnReaderTest, PointFetchEveryCodec) {
  using duckdb::LogicalType;
  using duckdb::Value;
  const auto all = [](uint64_t) { return true; };
  const auto sparse = [](uint64_t g) { return g % 997 != 0; };
  const auto periodic = [](uint64_t g) { return g % 17 != 0; };
  const auto dense = [](uint64_t g) { return (g * 2654435761U) % 3 != 0; };
  const auto runs = [](uint64_t g) { return (g / 300) % 5 != 0; };
  const auto short_runs = [](uint64_t g) { return (g / 50) % 4 != 0; };
  const auto rare = [](uint64_t g) { return g % 50 == 0; };
  const auto mix = [](uint64_t g) { return g * 0x9E3779B97F4A7C15ULL; };
  const std::vector<PointCodecCase> cases{
    {"bigint for wide", LogicalType::BIGINT, COMPRESSION_BITPACKING, periodic,
     [&](uint64_t g) {
       return Value::BIGINT(static_cast<int64_t>(mix(g) >> 4));
     }},
    {"integer for wide", LogicalType::INTEGER, COMPRESSION_BITPACKING, all,
     [&](uint64_t g) {
       return Value::INTEGER(static_cast<int32_t>(mix(g) >> 33));
     }},
    {"smallint for", LogicalType::SMALLINT, COMPRESSION_BITPACKING, sparse,
     [](uint64_t g) {
       return Value::SMALLINT(static_cast<int16_t>((g * 31) % 30000) - 15000);
     },
     COMPRESSION_ROARING},
    {"bigint short null runs", LogicalType::BIGINT, COMPRESSION_BITPACKING,
     short_runs,
     [](uint64_t g) { return Value::BIGINT(static_cast<int64_t>(g * 3)); },
     COMPRESSION_ROARING},
    {"bigint mostly null", LogicalType::BIGINT, COMPRESSION_BITPACKING, rare,
     [](uint64_t g) { return Value::BIGINT(static_cast<int64_t>(g % 777)); },
     COMPRESSION_ROARING},
    {"double alprd exceptions", LogicalType::DOUBLE, COMPRESSION_ALPRD, all,
     [](uint64_t g) {
       return g % 97 == 0 ? Value::DOUBLE(-1e300 * static_cast<double>(g))
                          : Value::DOUBLE(std::sin(static_cast<double>(g)));
     }},
    {"bigint for", LogicalType::BIGINT, COMPRESSION_BITPACKING, periodic,
     [](uint64_t g) {
       return Value::BIGINT(static_cast<int64_t>((g * 7919) % 1000) - 500);
     }},
    {"bigint delta for", LogicalType::BIGINT, COMPRESSION_BITPACKING, all,
     [](uint64_t g) {
       return Value::BIGINT(static_cast<int64_t>(g * 3 + (g * 7919) % 5));
     }},
    {"bigint delta for nulls", LogicalType::BIGINT, COMPRESSION_BITPACKING,
     sparse,
     [](uint64_t g) {
       return Value::BIGINT(1'000'000'000'000 -
                            static_cast<int64_t>(g * 1000 + (g * 31) % 7));
     }},
    {"bigint constant delta", LogicalType::BIGINT, COMPRESSION_BITPACKING, all,
     [](uint64_t g) {
       return Value::BIGINT(1000 + static_cast<int64_t>(g) * 5);
     }},
    {"bigint constant groups", LogicalType::BIGINT, COMPRESSION_BITPACKING,
     runs,
     [](uint64_t g) { return Value::BIGINT(static_cast<int64_t>(g / 5000)); }},
    {"bigint rle", LogicalType::BIGINT, COMPRESSION_RLE, dense,
     [](uint64_t g) {
       return Value::BIGINT(static_cast<int64_t>((g / 37) % 11));
     }},
    {"bigint rle wide", LogicalType::BIGINT, COMPRESSION_RLE, all,
     [&](uint64_t g) {
       return Value::BIGINT(static_cast<int64_t>(mix(g / 9)));
     }},
    {"bigint uncompressed", LogicalType::BIGINT, COMPRESSION_UNCOMPRESSED,
     periodic,
     [&](uint64_t g) { return Value::BIGINT(static_cast<int64_t>(mix(g))); }},
    {"integer for", LogicalType::INTEGER, COMPRESSION_BITPACKING, sparse,
     [](uint64_t g) {
       return Value::INTEGER(static_cast<int32_t>(g % 3000) - 1500);
     }},
    {"smallint rle", LogicalType::SMALLINT, COMPRESSION_RLE, all,
     [](uint64_t g) {
       return Value::SMALLINT(static_cast<int16_t>((g / 13) % 200));
     }},
    {"tinyint for", LogicalType::TINYINT, COMPRESSION_BITPACKING, runs,
     [](uint64_t g) { return Value::TINYINT(static_cast<int8_t>(g % 100)); }},
    {"hugeint for", LogicalType::HUGEINT, COMPRESSION_BITPACKING, periodic,
     [](uint64_t g) {
       return Value::HUGEINT(
         duckdb::hugeint_t{static_cast<int64_t>((g * 31) % 100000)});
     }},
    {"hugeint delta for", LogicalType::HUGEINT, COMPRESSION_BITPACKING, all,
     [](uint64_t g) {
       return Value::HUGEINT(
         duckdb::hugeint_t{static_cast<int64_t>(g * 7 + g % 3)});
     }},
    {"double alp", LogicalType::DOUBLE, COMPRESSION_ALP, periodic,
     [](uint64_t g) {
       return g % 101 == 0
                ? Value::DOUBLE(std::sqrt(static_cast<double>(g)) * 1.000001)
                : Value::DOUBLE(static_cast<double>(g % 10000) / 100.0);
     }},
    {"float alp", LogicalType::FLOAT, COMPRESSION_ALP, all,
     [](uint64_t g) {
       return Value::FLOAT(static_cast<float>(g % 1000) / 10.0F);
     }},
    {"double alprd", LogicalType::DOUBLE, COMPRESSION_ALPRD, dense,
     [](uint64_t g) {
       return Value::DOUBLE(std::sin(static_cast<double>(g)) * 12345.678901234);
     }},
    {"float alprd", LogicalType::FLOAT, COMPRESSION_ALPRD, sparse,
     [](uint64_t g) {
       return Value::FLOAT(std::sin(static_cast<float>(g)) * 123.456F);
     }},
    {"double rle", LogicalType::DOUBLE, COMPRESSION_RLE, runs,
     [](uint64_t g) {
       return Value::DOUBLE(static_cast<double>((g / 50) % 7) + 0.5);
     }},
    {"varchar dictionary", LogicalType::VARCHAR, COMPRESSION_DICT_FSST,
     periodic,
     [](uint64_t g) { return Value{"category_" + std::to_string(g % 50)}; }},
    {"varchar fsst", LogicalType::VARCHAR, COMPRESSION_FSST, sparse,
     [](uint64_t g) {
       return Value{"https://example.org/items/" + std::to_string(g * 7919) +
                    "/detail"};
     }},
    {"varchar zstd", LogicalType::VARCHAR, COMPRESSION_ZSTD, dense,
     [](uint64_t g) {
       return Value{std::string(200, static_cast<char>('a' + g % 26)) +
                    std::to_string(g)};
     }},
    {"varchar uncompressed", LogicalType::VARCHAR, COMPRESSION_UNCOMPRESSED,
     runs, [](uint64_t g) { return Value{"u" + std::to_string(g)}; }},
    {"boolean rle", LogicalType::BOOLEAN, COMPRESSION_RLE, periodic,
     [](uint64_t g) { return Value::BOOLEAN((g / 100) % 2 == 0); }},
    {"boolean bitpacking", LogicalType::BOOLEAN, COMPRESSION_BITPACKING, all,
     [](uint64_t g) { return Value::BOOLEAN(g % 3 == 0); }},
    {"boolean roaring", LogicalType::BOOLEAN, COMPRESSION_ROARING, dense,
     [](uint64_t g) { return Value::BOOLEAN(g % 97 == 0); }},
    {"boolean uncompressed", LogicalType::BOOLEAN, COMPRESSION_UNCOMPRESSED,
     sparse, [](uint64_t g) { return Value::BOOLEAN(g % 5 < 2); }},
  };
  for (const auto& c : cases) {
    CheckPointFetch(c);
  }
}

TEST_F(ColumnReaderTest, BlobPointReaderHoldsOnlyTheLastValue) {
#ifndef SERENEDB_HAVE_JEMALLOC
  GTEST_SKIP() << "needs jemalloc's per-thread counters";
#else
  constexpr uint64_t kRows = 20000;
  constexpr irs::field_id kS = 1;
  const auto value = [](uint64_t g) {
    return absl::StrCat("value-", g, "-", std::string(300, 'x'));
  };
  const auto live_bytes = [] {
    uint64_t epoch = 1;
    size_t epoch_size = sizeof(epoch);
    mallctl("epoch", &epoch, &epoch_size, &epoch, sizeof(epoch));
    uint64_t allocated = 0;
    uint64_t deallocated = 0;
    size_t size = sizeof(uint64_t);
    mallctl("thread.allocated", &allocated, &size, nullptr, 0);
    mallctl("thread.deallocated", &deallocated, &size, nullptr, 0);
    return static_cast<int64_t>(allocated - deallocated);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cw =
      w.OpenColumn(kS, duckdb::LogicalType::VARCHAR, {.row_group_size = 4096});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector vs{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* ds = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vs);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        ds[k] = duckdb::StringVector::AddString(vs, value(pos + k));
      }
      duckdb::FlatVector::SetSize(vs, take);
      cw.Append(vs, take);
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  irs::ColumnReader::BlobPointReader reader{r, *r.Column(kS)};
  const auto walk = [&] {
    for (uint64_t g = 0; g != kRows; ++g) {
      const auto got = reader.FetchRow(g);
      ASSERT_EQ(value(g),
                std::string_view(reinterpret_cast<const char*>(got.data()),
                                 got.size()));
    }
  };
  ASSERT_NO_FATAL_FAILURE(walk());
  const auto before = live_bytes();
  ASSERT_NO_FATAL_FAILURE(walk());
  EXPECT_LT(live_bytes() - before, static_cast<int64_t>(kRows * 30));
#endif
}

using tests::PrefetchRange;
using tests::ScriptedFileSystem;

TEST_F(ColumnReaderTest, PointReadsPrefetchTheirBlockUnlessRandomAccess) {
  constexpr uint64_t kRows = 20000;
  constexpr irs::field_id kS = 1;
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{mem.Tracker("seg")};
    auto& cw =
      w.OpenColumn(kS, duckdb::LogicalType::VARCHAR, {.row_group_size = 4096});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector vs{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* ds = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vs);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        ds[k] = duckdb::StringVector::AddString(
          vs, absl::StrCat("value-", pos + k, "-", std::string(300, 'x')));
      }
      duckdb::FlatVector::SetSize(vs, take);
      cw.Append(vs, take);
    }
    w.Commit(0);
    mem.Seal("seg", *w.TakeReader());
  }

  ScriptedFileSystem fs{mem.Fs()};
  auto meta = mem.ReadMeta("seg");
  irs::SegmentReader r{irs::format_utils::OpenInput(
                         fs, mem.Root(), irs::FileName("seg", irs::kColFile),
                         mem.Written("seg").Size(irs::kColFile), {},
                         duckdb::MappedFileAccess::SEQUENTIAL),
                       std::move(meta)};
  ASSERT_NE(fs.mapped, nullptr);
  auto& prefetched = fs.mapped->prefetched;
  const auto& col = *r.Column(kS);
  const auto& block = col.DataBlocks().back();
  const auto covers_block = [&](const PrefetchRange& p) {
    return p.offset <= block.file_offset &&
           block.file_offset + block.byte_size <= p.offset + p.size;
  };
  duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};

  prefetched.clear();
  {
    irs::ColumnReader::PointReader reader{r, col, true};
    ASSERT_TRUE(reader.FetchRow(kRows - 1, out, 0));
  }
  EXPECT_TRUE(absl::c_none_of(prefetched, covers_block));

  prefetched.clear();
  ASSERT_NO_FATAL_FAILURE(fs.mapped->KeepUntil(0));
  irs::ColumnReader::PointReader reader{r, col};
  ASSERT_TRUE(reader.FetchRow(kRows - 1, out, 0));
  EXPECT_TRUE(absl::c_any_of(prefetched, covers_block));
}

TEST_F(ColumnReaderTest, ReadsPrefetchTheSharedBlockOfTheirRowGroup) {
  constexpr uint32_t kRgSize = 4 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kS = 1;
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{mem.Tracker("seg"), irs::WriteTier::Merge};
    auto& cw = w.OpenColumn(kS, duckdb::LogicalType::VARCHAR,
                            {.row_group_size = kRgSize,
                             .compression = COMPRESSION_COL_FSST12,
                             .codec_params = {.segment_target = 32 * 1024}});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector vs{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* ds = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vs);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        ds[k] = duckdb::StringVector::AddString(
          vs, absl::StrCat("https://example.org/", (pos + k) % 977, "/item/",
                           ((pos + k) * 7919) % 100003, "?ref=", pos + k));
      }
      duckdb::FlatVector::SetSize(vs, STANDARD_VECTOR_SIZE);
      cw.Append(vs, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    mem.Seal("seg", *w.TakeReader());
  }

  ScriptedFileSystem fs{mem.Fs()};
  auto meta = mem.ReadMeta("seg");
  irs::SegmentReader r{irs::format_utils::OpenInput(
                         fs, mem.Root(), irs::FileName("seg", irs::kColFile),
                         mem.Written("seg").Size(irs::kColFile), {},
                         duckdb::MappedFileAccess::SEQUENTIAL),
                       std::move(meta)};
  ASSERT_NE(fs.mapped, nullptr);
  auto& prefetched = fs.mapped->prefetched;
  const auto& col = *r.Column(kS);
  const auto blocks = col.DataBlocks();
  ASSERT_GT(blocks.size(), 6);
  ASSERT_TRUE(absl::c_all_of(
    blocks, [](const auto& block) { return block.shared_size != 0; }));
  ASSERT_NE(blocks.front().shared_offset, blocks.back().shared_offset);
  ASSERT_EQ(blocks[blocks.size() - 2].shared_offset,
            blocks.back().shared_offset);
  const auto prefetches = [&](const irs::ColumnBlockMeta& block) {
    return absl::c_count_if(prefetched, [&](const PrefetchRange& p) {
      return p.offset <= block.shared_offset &&
             block.shared_offset + block.shared_size <= p.offset + p.size;
    });
  };

  ASSERT_NO_FATAL_FAILURE(fs.mapped->KeepUntil(0));
  {
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
    irs::ColumnReader::PointReader reader{r, col};
    ASSERT_TRUE(reader.FetchRow(kRows - 1, out, 0));
  }
  EXPECT_EQ(prefetches(blocks.back()), 1);
  EXPECT_EQ(prefetches(blocks.front()), 0);

  prefetched.clear();
  ASSERT_NO_FATAL_FAILURE(fs.mapped->KeepUntil(0));
  auto state = col.InitScan(r.Ctx());
  for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector result{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    col.Scan(state, result, STANDARD_VECTOR_SIZE);
  }
  for (const auto& block : blocks) {
    EXPECT_NE(prefetches(block), 0);
  }
  EXPECT_EQ(prefetches(blocks.back()), 1);

  prefetched.clear();
  ASSERT_NO_FATAL_FAILURE(fs.mapped->KeepUntil(0));
  const auto nonempty = tests::Compared(
    duckdb::ExpressionType::COMPARE_GREATERTHAN, duckdb::Value::BIGINT(0));
  const auto filter_state = nonempty.State();
  const irs::ScanColumn emptiness{irs::ColumnOutput::NonZeroLength};
  auto sizes = col.InitScan(r.Ctx());
  sizes.column = emptiness;
  sizes.st.filter_only = true;
  uint64_t kept = 0;
  for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
      sel.set_index(k, k);
    }
    duckdb::Vector scratch{emptiness.Type(col.Type()), STANDARD_VECTOR_SIZE};
    kept += col.GatherFilter(sizes, pos, STANDARD_VECTOR_SIZE, sel,
                             STANDARD_VECTOR_SIZE, *filter_state,
                             irs::NullCheckKind::None, scratch);
  }
  EXPECT_EQ(kept, kRows);
  for (const auto& block : blocks) {
    EXPECT_EQ(prefetches(block), 0);
  }
}

struct UnreadCodesCase {
  duckdb::CompressionType codec;
  uint32_t row_group = 0;
  std::vector<uint64_t> different;
  irs::ScanColumn output;
  bool backwards = false;
  bool wide_apart = false;
};

template<typename T>
void CheckUnreadCodes(const UnreadCodesCase& c) {
  constexpr bool kText = std::is_same_v<T, duckdb::string_t>;
  constexpr uint64_t kPage = duckdb::PageResidency::kPageSize;
  constexpr uint64_t kNull = std::numeric_limits<uint64_t>::max();
  constexpr irs::field_id kField = 1;
  constexpr bool kWide = std::is_same_v<T, duckdb::hugeint_t>;
  const duckdb::LogicalType type = kText   ? duckdb::LogicalType::VARCHAR
                                   : kWide ? duckdb::LogicalType::HUGEINT
                                           : duckdb::LogicalType::BIGINT;
  const auto rows = c.different.size() * c.row_group;
  const auto entry_of = [&](uint64_t row) -> uint64_t {
    const auto different = c.different[row / c.row_group];
    if (const auto in_block = row % c.row_group; in_block < different) {
      return in_block;
    }
    return kText && row % 101 == 7 ? kNull : absl::HashOf(row) % different;
  };
  const auto text_of = [](uint64_t entry) {
    return absl::StrCat("a text with number ", entry * 77);
  };
  const auto number_of = [&](uint64_t entry) {
    if constexpr (kWide) {
      return duckdb::hugeint_t{
        c.wide_apart ? static_cast<int64_t>(entry) : int64_t{1} << 20,
        entry * 1000003};
    } else {
      return static_cast<int64_t>(entry) * 1000003;
    }
  };
  const auto print = [](const auto& number) {
    return duckdb::Value::CreateValue(number).ToString();
  };
  const auto expected_of = [&](uint64_t entry) -> std::string {
    if (entry == kNull) {
      return "NULL";
    }
    if (!kText) {
      return print(number_of(entry));
    }
    const auto text = text_of(entry);
    return c.output.KeepsType() ? text : absl::StrCat(text.size());
  };
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{mem.Tracker("seg"), irs::WriteTier::Merge};
    auto& writer = w.OpenColumn(
      kField, type, {.row_group_size = c.row_group, .compression = c.codec});
    for (uint64_t written = 0; written < rows;
         written += STANDARD_VECTOR_SIZE) {
      const auto block = written / c.row_group;
      const auto pos =
        written % c.row_group +
        c.row_group * (c.backwards ? c.different.size() - 1 - block : block);
      duckdb::Vector values{type, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<T>(values);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        const auto entry = entry_of(pos + k);
        if (entry == kNull) {
          duckdb::FlatVector::SetNull(values, k, true);
        } else if constexpr (kText) {
          data[k] = duckdb::StringVector::AddString(values, text_of(entry));
        } else {
          data[k] = number_of(entry);
        }
      }
      duckdb::FlatVector::SetSize(values, STANDARD_VECTOR_SIZE);
      writer.Append(values, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    mem.Seal("seg", *w.TakeReader());
  }
  ScriptedFileSystem fs{mem.Fs()};
  auto meta = mem.ReadMeta("seg");
  if (c.backwards) {
    absl::c_reverse(meta.columns.front().data);
    absl::c_reverse(meta.columns.front().validity);
  }
  irs::SegmentReader r{irs::format_utils::OpenInput(
                         fs, mem.Root(), irs::FileName("seg", irs::kColFile),
                         mem.Written("seg").Size(irs::kColFile), {},
                         duckdb::MappedFileAccess::SEQUENTIAL),
                       std::move(meta)};
  auto& mapping = *fs.mapped;
  const auto& col = *r.Column(kField);
  const auto blocks = col.DataBlocks();
  ASSERT_EQ(blocks.size(), c.different.size());
  std::vector<PrefetchRange> codes;
  uint64_t bytes = 0;
  for (size_t b = 0; b != blocks.size(); ++b) {
    ASSERT_EQ(blocks[b].codec->type, c.codec);
    const auto range =
      blocks[b]
        .codec->Functions(c.output.Output())
        .codes_range(r.File()->Data() + blocks[b].file_offset,
                     blocks[b].byte_size, blocks[b].tuple_count, c.codec);
    codes.push_back({blocks[b].file_offset + range.offset, range.size});
    bytes += blocks[b].byte_size;
  }
  const auto forget = [&] {
    ASSERT_NO_FATAL_FAILURE(mapping.DropAll());
    duckdb::PageResidency::Invalidate();
    mapping.prefetched.clear();
    mapping.faults = 0;
  };
  struct Asked {
    uint64_t pieces = 0;
    uint64_t pages = 0;
  };
  const auto asked = [&] {
    absl::c_sort(mapping.prefetched, [](const auto& lhs, const auto& rhs) {
      return lhs.offset < rhs.offset;
    });
    Asked all;
    uint64_t read_to = 0;
    for (const auto& range : mapping.prefetched) {
      const auto first = range.offset / kPage;
      const auto end = (range.offset + range.size + kPage - 1) / kPage;
      all.pieces += all.pieces == 0 || first > read_to;
      all.pages += end - std::clamp(read_to, first, end);
      read_to = std::max(read_to, end);
    }
    return all;
  };

  const auto values_of = [&](irs::ColumnReader::ScanState& state, size_t block,
                             duckdb::Vector& out) {
    const auto begin = block * c.row_group;
    return col.DistinctValues(state, begin, begin + c.row_group,
                              STANDARD_VECTOR_SIZE, nullptr, out);
  };
  irs::codecs::CodesPlace codes_place;
  const auto check_values_from = [&](size_t block, bool epochs_end = false) {
    irs::DistinctState distinct{.unread_codes = &codes_place};
    auto state = col.InitScan(r.Ctx());
    state.column = c.output;
    state.distinct = &distinct;
    uint64_t needed = 0;
    for (auto b = block; b != blocks.size(); ++b) {
      if (epochs_end) {
        duckdb::PageResidency::Invalidate();
      }
      std::multiset<std::string> found;
      for (uint64_t scanned = 0; scanned == 0;) {
        duckdb::Vector out{c.output.Type(type), STANDARD_VECTOR_SIZE};
        const auto values = values_of(state, b, out);
        ASSERT_TRUE(values);
        ASSERT_EQ(values->different, c.different[b] + kText);
        if (found.empty() && b <= block + 2) {
          needed = asked().pages;
        }
        for (duckdb::idx_t k = 0; k != values->values; ++k) {
          found.insert(out.GetValue(k).ToString());
        }
        scanned = values->rows;
      }
      EXPECT_EQ(asked().pages, needed) << "block " << b;
      std::multiset<std::string> expected;
      for (uint64_t entry = 0; entry != c.different[b]; ++entry) {
        expected.insert(expected_of(entry));
      }
      if (kText) {
        expected.insert(expected_of(kNull));
      }
      EXPECT_EQ(found, expected) << "block " << b;
    }
    EXPECT_EQ(mapping.faults, 0);
  };
  const auto unread_from = [&](size_t block) {
    uint64_t unread = 0;
    for (auto b = block; b != blocks.size(); ++b) {
      const auto end = (codes[b].offset + codes[b].size) / kPage;
      for (auto page = codes[b].offset / kPage + 1; page < end; ++page) {
        unread += !duckdb::PageResidency::IsResident(
          r.File()->Data() + page * kPage, 1);
      }
    }
    return unread;
  };

  for (size_t b = 0; b != blocks.size(); ++b) {
    ASSERT_NO_FATAL_FAILURE(forget());
    irs::codecs::CodesPlace unknown;
    irs::DistinctState distinct{.unread_codes = &unknown};
    auto state = col.InitScan(r.Ctx());
    state.column = c.output;
    state.distinct = &distinct;
    duckdb::Vector out{c.output.Type(type), STANDARD_VECTOR_SIZE};
    EXPECT_TRUE(values_of(state, b, out));
    EXPECT_EQ(mapping.faults, 0)
      << "block " << b << " at " << blocks[b].file_offset;
  }

  ASSERT_NO_FATAL_FAILURE(forget());
  ASSERT_NO_FATAL_FAILURE(check_values_from(0, true));

  ASSERT_NO_FATAL_FAILURE(forget());
  ASSERT_NO_FATAL_FAILURE(check_values_from(0));
  EXPECT_GT(unread_from(1), 0);
  EXPECT_LE(asked().pieces, bytes / duckdb::InputFile::HINT_CHUNK + 2);
  const bool leaves_out_first =
    codes.front().size * 3 / 4 >= duckdb::InputFile::HINT_CHUNK;
  if (leaves_out_first) {
    EXPECT_GT(unread_from(0), unread_from(1));
  }

  const auto middle = blocks.size() / 2;
  const std::array guesses{irs::codecs::CodesPlace{}, codes_place,
                           irs::codecs::CodesPlace{.begin = 0.5, .end = 0.6}};
  for (const auto& guess : guesses) {
    codes_place = guess;
    mapping.prefetched.clear();
    ASSERT_NO_FATAL_FAILURE(check_values_from(middle));
    EXPECT_EQ(asked().pages, 0);
  }

  const auto unread = unread_from(0);
  for (const auto& guess : guesses) {
    codes_place = guess;
    duckdb::PageResidency::Invalidate();
    ASSERT_NO_FATAL_FAILURE(check_values_from(middle, true));
    EXPECT_EQ(unread_from(0), unread);
  }

  ASSERT_NO_FATAL_FAILURE(forget());
  ASSERT_NO_FATAL_FAILURE(check_values_from(0));
  if (leaves_out_first) {
    EXPECT_GT(unread_from(0), unread_from(1));
  }

  duckdb::PageResidency::Invalidate();
  auto every_row = col.InitScan(r.Ctx());
  for (uint64_t pos = 0; pos < rows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
    col.Scan(every_row, out, STANDARD_VECTOR_SIZE);
    for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; k += 97) {
      const auto entry = entry_of(pos + k);
      const auto expected = entry == kNull ? "NULL"
                            : kText        ? text_of(entry)
                                           : print(number_of(entry));
      ASSERT_EQ(out.GetValue(k).ToString(), expected) << "row " << pos + k;
    }
  }
  EXPECT_EQ(mapping.faults, 0);
}

TEST_F(ColumnReaderTest, ValuesOfADictionaryAreReadWithoutItsCodes) {
  constexpr uint32_t kLarge = 60 * STANDARD_VECTOR_SIZE;
  constexpr uint32_t kSmall = 8 * STANDARD_VECTOR_SIZE;
  const std::vector<uint64_t> alike(6, 5000);
  const std::vector<uint64_t> jumping{600, 9000, 700, 700, 12000, 500, 8000};
  const std::vector<uint64_t> small(40, 60);
  const auto check = [&]<typename T>(duckdb::CompressionType codec) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    {
      SCOPED_TRACE("blocks alike");
      ASSERT_NO_FATAL_FAILURE(CheckUnreadCodes<T>({codec, kLarge, alike, {}}));
    }
    {
      SCOPED_TRACE("each block has other sizes");
      ASSERT_NO_FATAL_FAILURE(
        CheckUnreadCodes<T>({codec, kLarge, jumping, {}}));
    }
    {
      SCOPED_TRACE("small blocks");
      ASSERT_NO_FATAL_FAILURE(CheckUnreadCodes<T>({codec, kSmall, small, {}}));
    }
    SCOPED_TRACE("the file holds the blocks the other way round");
    ASSERT_NO_FATAL_FAILURE(
      CheckUnreadCodes<T>({codec, kLarge, jumping, {}, true}));
    ASSERT_NO_FATAL_FAILURE(
      CheckUnreadCodes<T>({codec, kSmall, small, {}, true}));
  };
  for (const auto codec :
       {COMPRESSION_DICT_FSST, COMPRESSION_COL_DICT_FSST12,
        COMPRESSION_COL_DICT_FSST_PLUS, COMPRESSION_COL_DICT_ONPAIR,
        COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD}) {
    ASSERT_NO_FATAL_FAILURE(check.template operator()<duckdb::string_t>(codec));
    SCOPED_TRACE(
      absl::StrCat("lengths, ", duckdb::CompressionTypeToString(codec)));
    ASSERT_NO_FATAL_FAILURE(CheckUnreadCodes<duckdb::string_t>(
      {codec, kLarge, alike, irs::ScanColumn{irs::ColumnOutput::ByteLength}}));
  }
  for (const auto codec :
       {COMPRESSION_COL_DICT, COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD}) {
    ASSERT_NO_FATAL_FAILURE(check.template operator()<int64_t>(codec));
    SCOPED_TRACE("16 bytes");
    ASSERT_NO_FATAL_FAILURE(
      check.template operator()<duckdb::hugeint_t>(codec));
  }
  SCOPED_TRACE("both halves differ");
  const std::vector<uint64_t> listed(6, 1200);
  ASSERT_NO_FATAL_FAILURE(CheckUnreadCodes<duckdb::hugeint_t>({
    .codec = COMPRESSION_COL_DICT,
    .row_group = kLarge,
    .different = listed,
    .wide_apart = true,
  }));
}

TEST_F(ColumnReaderTest, ScansAskForNeighboursTogether) {
  constexpr uint32_t kRowGroup = 2 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 160 * kRowGroup;
  constexpr irs::field_id kField = 1;
  const auto value_of = [](uint64_t row) {
    return static_cast<int64_t>(row * 0x9E3779B97F4A7C15ULL);
  };
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{mem.Tracker("seg"), irs::WriteTier::Merge};
    auto& writer = w.OpenColumn(
      kField, duckdb::LogicalType::BIGINT,
      {.row_group_size = kRowGroup, .compression = COMPRESSION_UNCOMPRESSED});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector values{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(values);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        data[k] = value_of(pos + k);
      }
      duckdb::FlatVector::SetSize(values, STANDARD_VECTOR_SIZE);
      writer.Append(values, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    mem.Seal("seg", *w.TakeReader());
  }
  ScriptedFileSystem fs{mem.Fs()};
  auto meta = mem.ReadMeta("seg");
  irs::SegmentReader r{irs::format_utils::OpenInput(
                         fs, mem.Root(), irs::FileName("seg", irs::kColFile),
                         mem.Written("seg").Size(irs::kColFile), {},
                         duckdb::MappedFileAccess::SEQUENTIAL),
                       std::move(meta)};
  auto& mapping = *fs.mapped;
  const auto& col = *r.Column(kField);
  ASSERT_EQ(col.DataBlocks().size(), kRows / kRowGroup);

  ASSERT_NO_FATAL_FAILURE(mapping.DropAll());
  duckdb::PageResidency::Invalidate();
  mapping.prefetched.clear();
  mapping.faults = 0;
  auto state = col.InitScan(r.Ctx());
  for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    col.Scan(state, out, STANDARD_VECTOR_SIZE);
    for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; k += 97) {
      ASSERT_EQ(duckdb::FlatVector::GetData<int64_t>(out)[k], value_of(pos + k))
        << "row " << pos + k;
    }
  }
  EXPECT_EQ(mapping.faults, 0);
  EXPECT_LT(mapping.prefetched.size() * 16, col.DataBlocks().size());
}

class RemoteColumnTest : public TestBase {
 protected:
  void Write(duckdb::CompressionType codec, const duckdb::LogicalType& type,
             uint32_t row_group, uint64_t rows,
             absl::FunctionRef<void(duckdb::Vector&, uint64_t)> fill) {
    const tests::IndexDir dir{test_dir().string()};
    irs::ColWriter w{dir.Tracker("seg"), irs::WriteTier::Merge};
    auto& writer = w.OpenColumn(
      kField, type, {.row_group_size = row_group, .compression = codec});
    for (uint64_t pos = 0; pos < rows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector values{type, STANDARD_VECTOR_SIZE};
      fill(values, pos);
      duckdb::FlatVector::SetSize(values, STANDARD_VECTOR_SIZE);
      writer.Append(values, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
    const auto path =
      (test_dir() / irs::FileName("seg", irs::kColFile)).string();
    std::shared_ptr<duckdb::FileHandle> handle =
      fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ |
                          duckdb::FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
    duckdb::ExternalFileCacheFileInfo info;
    info.validation.file_size = handle->GetFileSize();
    info.validation.version_tag = "v1";
    file = cache.OpenFile(path, info, true, std::move(handle));
    reader = std::make_unique<irs::SegmentReader>(std::shared_ptr{file},
                                                  dir.ReadMeta("seg"));
  }
  const irs::ColumnReader& Column() const { return *reader->Column(kField); }

  duckdb::cache_test::CountingSourceFileSystem fs;
  duckdb::ExternalFileCache cache;
  std::shared_ptr<duckdb::InputFile> file;
  std::unique_ptr<irs::SegmentReader> reader;

 private:
  static constexpr irs::field_id kField = 1;

  const duckdb::cache_test::SpillSize _no_files{0};
};

TEST_F(RemoteColumnTest, ScansFetchNoBlockTheyHoldACopyOf) {
  using duckdb::cache_test::BLOCK;
  constexpr uint32_t kRowGroup = 40 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 8 * kRowGroup;
  const auto value_of = [](uint64_t row) {
    return static_cast<int64_t>(row * 0x9E3779B97F4A7C15ULL);
  };
  ASSERT_NO_FATAL_FAILURE(
    Write(COMPRESSION_UNCOMPRESSED, duckdb::LogicalType::BIGINT, kRowGroup,
          kRows, [&](duckdb::Vector& values, uint64_t pos) {
            auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(values);
            for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
              data[k] = value_of(pos + k);
            }
          }));
  const auto& col = Column();
  const auto blocks = col.DataBlocks();
  const auto is_held = [&](size_t b) {
    return col.DataBlockFirstRow(b) / kRowGroup % 2 == 1;
  };

  std::vector<duckdb::FilePin> copies;
  for (size_t b = 0; b < blocks.size(); ++b) {
    if (is_held(b)) {
      copies.push_back(
        file->PinCopy(blocks[b].file_offset, blocks[b].byte_size));
    }
  }
  tests::EvictEverything();
  for (size_t b = 0; b < blocks.size(); ++b) {
    ASSERT_EQ(cache.IsHeld(*file, blocks[b].file_offset, blocks[b].byte_size),
              is_held(b));
  }
  fs.TakeReads();
  auto state = col.InitScan(reader->Ctx());
  for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    col.Scan(state, out, STANDARD_VECTOR_SIZE);
    for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; k += 97) {
      ASSERT_EQ(duckdb::FlatVector::GetData<int64_t>(out)[k], value_of(pos + k))
        << "row " << pos + k;
    }
  }
  const auto reads = fs.TakeReads();
  EXPECT_FALSE(reads.empty());
  for (size_t b = 0; b < blocks.size(); ++b) {
    if (!is_held(b)) {
      continue;
    }
    const auto begin = (blocks[b].file_offset / BLOCK + 1) * BLOCK;
    const auto end =
      (blocks[b].file_offset + blocks[b].byte_size) / BLOCK * BLOCK;
    for (const auto& [offset, size] : reads) {
      EXPECT_FALSE(offset < end && begin < offset + size)
        << "block " << b << " is read again from " << offset << ", " << size;
    }
  }
}

TEST_F(RemoteColumnTest, LengthsAskForWholeBlocksAhead) {
  constexpr uint32_t kRowGroup = 2 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 8 * kRowGroup;
  ASSERT_NO_FATAL_FAILURE(Write(
    COMPRESSION_DICT_LZ4, duckdb::LogicalType::VARCHAR, kRowGroup, kRows,
    [&](duckdb::Vector& values, uint64_t pos) {
      auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(values);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        const auto hash = (pos + k + 1) * 0x9E3779B97F4A7C15ULL;
        data[k] = duckdb::StringVector::AddString(
          values, absl::StrCat(hash, hash ^ (hash >> 7), hash * 31));
      }
    }));
  const auto& col = Column();
  const auto blocks = col.DataBlocks();
  ASSERT_GT(blocks.size(), 4);
  const auto begin = blocks[1].file_offset;
  const auto bytes =
    blocks.back().file_offset + blocks.back().byte_size - begin;
  ASSERT_GT(bytes, duckdb::InputFile::MAX_HINT / 2);
  ASSERT_LT(bytes, duckdb::InputFile::MAX_HINT);
  tests::EvictEverything();
  auto state = col.InitScan(reader->Ctx());
  state.column = irs::ScanColumn{irs::ColumnOutput::ByteLength};
  for (uint64_t pos = 0; pos <= col.DataBlockFirstRow(1);
       pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    col.Scan(state, out, STANDARD_VECTOR_SIZE);
  }
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds{10};
  while (!cache.IsCached(*file, begin, bytes) &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds{1});
  }
  EXPECT_TRUE(cache.IsCached(*file, begin, bytes));
}

TEST_F(ColumnReaderTest, LengthsWaitForNoPageAndLeaveTheTextsUnread) {
  constexpr uint32_t kRowGroup = 2 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 24 * kRowGroup;
  constexpr irs::field_id kTexts = 1;
  constexpr irs::field_id kMore = 2;
  const auto length_of = [](uint64_t row) -> uint64_t {
    return row / kRowGroup % 3 == 1 ? 0 : 40 + row % 23;
  };
  const auto value_of = [&](uint64_t row) {
    std::string text;
    for (uint64_t word = 0; text.size() < length_of(row); ++word) {
      absl::StrAppend(
        &text,
        absl::Hex((row * 31 + word) * 0x9E3779B97F4A7C15ULL, absl::kZeroPad16));
    }
    text.resize(length_of(row));
    return text;
  };
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{mem.Tracker("seg"), irs::WriteTier::Merge};
    auto& whole = w.OpenColumn(
      kTexts, duckdb::LogicalType::VARCHAR,
      {.row_group_size = kRowGroup, .compression = COMPRESSION_DICT_FSST});
    auto& parts = w.OpenColumn(
      kMore, duckdb::LogicalType::VARCHAR,
      {.row_group_size = kRowGroup, .compression = COMPRESSION_DICT_LZ4});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector values{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(values);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        data[k] = duckdb::StringVector::AddString(values, value_of(pos + k));
      }
      duckdb::FlatVector::SetSize(values, STANDARD_VECTOR_SIZE);
      whole.Append(values, STANDARD_VECTOR_SIZE);
      parts.Append(values, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    mem.Seal("seg", *w.TakeReader());
  }
  auto meta = mem.ReadMeta("seg");
  const auto append = [](auto& to, auto& from) {
    std::move(from.begin(), from.end(), std::back_inserter(to));
  };
  append(meta.columns.front().data, meta.columns.back().data);
  append(meta.columns.front().validity, meta.columns.back().validity);
  meta.columns.pop_back();
  ScriptedFileSystem fs{mem.Fs()};
  irs::SegmentReader r{irs::format_utils::OpenInput(
                         fs, mem.Root(), irs::FileName("seg", irs::kColFile),
                         mem.Written("seg").Size(irs::kColFile), {},
                         duckdb::MappedFileAccess::SEQUENTIAL),
                       std::move(meta)};
  auto& mapping = *fs.mapped;
  const auto& col = *r.Column(kTexts);
  const auto blocks = col.DataBlocks();
  const auto first_part = kRows / kRowGroup;
  ASSERT_EQ(blocks.size(), 2 * first_part);
  const irs::ScanColumn lengths{irs::ColumnOutput::ByteLength};
  const auto* base = r.File()->Data();
  std::vector<uint64_t> texts_at;
  for (const auto& b : blocks) {
    const auto& function = b.codec->Functions(lengths.Output());
    const auto codes =
      function.reads_texts
        ? duckdb::FileRange{.offset = b.byte_size}
        : function.codes_range(base + b.file_offset, b.byte_size, b.tuple_count,
                               b.codec->type);
    texts_at.push_back(codes.offset + codes.size);
  }
  ASSERT_EQ(blocks[first_part + 1].byte_size, 0);
  ASSERT_EQ(texts_at.front(), blocks.front().byte_size);
  ASSERT_LT(texts_at.back() * 8, blocks.back().byte_size);

  ASSERT_NO_FATAL_FAILURE(mapping.DropAll());
  duckdb::PageResidency::Invalidate();
  const auto epoch = duckdb::PageResidency::Epoch();
  mapping.faults = 0;
  auto state = col.InitScan(r.Ctx());
  state.column = lengths;
  for (uint64_t pos = 0; pos < 2 * kRows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    col.Scan(state, out, STANDARD_VECTOR_SIZE);
    out.Flatten();
    for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
      ASSERT_EQ(duckdb::FlatVector::GetData<int64_t>(out)[k],
                length_of((pos + k) % kRows))
        << "row " << pos + k;
    }
  }
  EXPECT_EQ(mapping.faults, 0);
  EXPECT_EQ(duckdb::PageResidency::Epoch(), epoch);
  constexpr uint64_t kPage = duckdb::PageResidency::kPageSize;
  uint64_t unread = 0;
  uint64_t texts = 0;
  for (auto b = first_part; b != blocks.size(); ++b) {
    const auto end = (blocks[b].file_offset + blocks[b].byte_size) / kPage;
    for (auto page = (blocks[b].file_offset + texts_at[b]) / kPage + 1;
         page < end; ++page) {
      ++texts;
      unread += !duckdb::PageResidency::IsResident(base + page * kPage, 1);
    }
  }
  EXPECT_GT(unread * 20, texts * 19);
}

TEST_F(ColumnReaderTest, LengthsCountOnlyWhatTheyAskForInTheirWindow) {
  constexpr uint32_t kRowGroup = 4 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 160 * kRowGroup;
  constexpr irs::field_id kField = 1;
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{mem.Tracker("seg"), irs::WriteTier::Merge};
    auto& writer = w.OpenColumn(
      kField, duckdb::LogicalType::VARCHAR,
      {.row_group_size = kRowGroup, .compression = COMPRESSION_DICT_LZ4});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector values{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(values);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        data[k] = duckdb::StringVector::AddString(
          values, absl::StrCat((pos + k + 1) * 0x9E3779B97F4A7C15ULL));
      }
      duckdb::FlatVector::SetSize(values, STANDARD_VECTOR_SIZE);
      writer.Append(values, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    mem.Seal("seg", *w.TakeReader());
  }
  ScriptedFileSystem fs{mem.Fs()};
  irs::SegmentReader r{irs::format_utils::OpenInput(
                         fs, mem.Root(), irs::FileName("seg", irs::kColFile),
                         mem.Written("seg").Size(irs::kColFile), {},
                         duckdb::MappedFileAccess::SEQUENTIAL),
                       mem.ReadMeta("seg")};
  auto& mapping = *fs.mapped;
  const auto& col = *r.Column(kField);
  ASSERT_NO_FATAL_FAILURE(mapping.DropAll());
  duckdb::PageResidency::Invalidate();
  auto state = col.InitScan(r.Ctx());
  state.column = irs::ScanColumn{irs::ColumnOutput::ByteLength};
  const auto blocks = col.DataBlocks();
  const auto bytes =
    blocks.back().file_offset + blocks.back().byte_size - blocks[0].file_offset;
  ASSERT_GT(bytes, 4 * duckdb::InputFile::MAX_HINT);
  for (uint64_t pos = 0; pos <= col.DataBlockFirstRow(1);
       pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    col.Scan(state, out, STANDARD_VECTOR_SIZE);
  }
  uint64_t asked = 0;
  for (const auto& range : mapping.prefetched) {
    asked += range.size;
  }
  EXPECT_LT(asked, duckdb::InputFile::MAX_HINT);
  EXPECT_TRUE(duckdb::PageResidency::IsResident(
    r.File()->Data() + blocks.back().file_offset, 1));
}

template<typename T>
struct RunsColumn {
  static constexpr irs::field_id kField = 1;
  static constexpr uint32_t kRowGroup = 60 * STANDARD_VECTOR_SIZE;
  static constexpr uint64_t kRows = 3 * kRowGroup;

  RunsColumn(duckdb::CompressionType codec, duckdb::LogicalType value_type,
             T (*value_of_run)(uint64_t), uint64_t null_every = 0)
    : type{std::move(value_type)}, value_of{value_of_run}, nulls{null_every} {
    {
      irs::ColWriter w{mem.Tracker("seg"), irs::WriteTier::Merge};
      auto& writer = w.OpenColumn(
        kField, type, {.row_group_size = kRowGroup, .compression = codec});
      for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
        duckdb::Vector values{type, STANDARD_VECTOR_SIZE};
        auto* data = duckdb::FlatVector::GetDataMutable<T>(values);
        for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
          data[k] = value_of(RunOf(pos + k));
          if (IsNull(pos + k)) {
            duckdb::FlatVector::SetNull(values, k, true);
          }
        }
        duckdb::FlatVector::SetSize(values, STANDARD_VECTOR_SIZE);
        writer.Append(values, STANDARD_VECTOR_SIZE);
      }
      w.Commit(0);
      mem.Seal("seg", *w.TakeReader());
    }
    reader.reset(new irs::SegmentReader(tests::OpenColReader(mem, "seg")));
  }

  static uint64_t RunOf(uint64_t row) {
    return row < kRowGroup ? row / 40 : row < 2 * kRowGroup ? row / 9 : row / 2;
  }
  bool IsNull(uint64_t row) const { return nulls != 0 && row % nulls < 3; }
  const irs::ColumnReader& Column() const { return *reader->Column(kField); }

  duckdb::LogicalType type;
  T (*value_of)(uint64_t);
  uint64_t nulls;
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  std::unique_ptr<irs::SegmentReader> reader;
};

struct DistinctScan {
  DistinctScan(const irs::ColumnReader& column, irs::ReadContext& ctx)
    : state{column.InitScan(ctx)} {
    state.distinct = &distinct;
  }

  irs::codecs::CodesPlace unread_codes;
  irs::DistinctState distinct{.unread_codes = &unread_codes};
  irs::ColumnReader::ScanState state;
};

template<typename T>
void CheckValuesOfRuns(const RunsColumn<T>& runs,
                       duckdb::CompressionType codec) {
  const auto& col = runs.Column();
  ASSERT_EQ(col.DataBlocks().size(), runs.kRows / runs.kRowGroup);
  for (const duckdb::idx_t most :
       {duckdb::idx_t{STANDARD_VECTOR_SIZE}, duckdb::idx_t{2047},
        duckdb::idx_t{700}, duckdb::idx_t{1}}) {
    DistinctScan scan{col, runs.reader->Ctx()};
    auto& state = scan.state;
    for (uint64_t begin = 0; begin != runs.kRows; begin += runs.kRowGroup) {
      ASSERT_EQ(col.DataBlocks()[begin / runs.kRowGroup].codec->type, codec);
      const auto end = begin + runs.kRowGroup;
      auto run = runs.RunOf(begin);
      const auto runs_end = runs.RunOf(end - 1) + 1;
      const auto different = static_cast<double>(runs_end - run);
      for (auto row = begin; row != end;) {
        duckdb::Vector out{runs.type, STANDARD_VECTOR_SIZE};
        const auto scanned =
          col.DistinctValues(state, row, end, most, nullptr, out);
        ASSERT_TRUE(scanned);
        if (row == begin) {
          ASSERT_NEAR(scanned->different, different, different / 100);
        }
        ASSERT_EQ(scanned->values,
                  std::min<duckdb::idx_t>(most, runs_end - run));
        for (duckdb::idx_t k = 0; k != scanned->values; ++k) {
          ASSERT_EQ(duckdb::FlatVector::GetData<T>(out)[k],
                    runs.value_of(run + k))
            << "run " << run + k << ", at most " << most;
        }
        run += scanned->values;
        row += scanned->rows;
        ASSERT_EQ(runs.RunOf(row - 1), run - 1);
        ASSERT_TRUE(row == end || runs.RunOf(row) == run);
      }
      ASSERT_EQ(run, runs_end);
    }
  }
}

template<typename T>
void CheckWindowsOfRuns(const RunsColumn<T>& runs) {
  const auto& col = runs.Column();
  std::mt19937_64 rng{runs.nulls + 7};
  DistinctScan scan{col, runs.reader->Ctx()};
  auto& state = scan.state;
  irs::RunWindow window;
  const auto same_run = [&](uint64_t row, uint64_t other) {
    return runs.IsNull(row) == runs.IsNull(other) &&
           (runs.IsNull(row) || runs.RunOf(row) == runs.RunOf(other));
  };
  uint64_t jumped = 0;
  for (uint64_t row = 0; row != runs.kRows; row = window.Next()) {
    window.Open(row, (row / runs.kRowGroup + 1) * runs.kRowGroup,
                irs::kWindowRows);
    if (rng() % 3 == 0) {
      window.CutAt(row + rng() % irs::kWindowRows + 1);
    }
    col.MarkChanges(state, window);
    ASSERT_GT(window.End(), row);
    std::vector<uint64_t> kept;
    for (auto at = row; at != window.End(); ++at) {
      if (at == row || !same_run(at - 1, at)) {
        kept.push_back(at);
      }
    }
    window.Close();
    ASSERT_TRUE(window.RunsPay());
    size_t given = 0;
    while (!window.Take(0) &&
           window.Take(rng() % 2 == 0 ? STANDARD_VECTOR_SIZE : 100)) {
      duckdb::Vector out{runs.type, STANDARD_VECTOR_SIZE};
      const auto one_run_end = col.RepeatRuns(state, window, out, 0);
      ASSERT_LE(given + window.Count(), kept.size());
      for (duckdb::idx_t i = 0; i != window.Count(); ++i) {
        const auto at = kept[given++];
        ASSERT_EQ(duckdb::FlatVector::IsNull(out, i), runs.IsNull(at))
          << "row " << at;
        if (!runs.IsNull(at)) {
          ASSERT_EQ(duckdb::FlatVector::GetData<T>(out)[i],
                    runs.value_of(runs.RunOf(at)))
            << "row " << at;
          ASSERT_TRUE(one_run_end == 0 || same_run(at, one_run_end - 1))
            << "row " << at;
        }
      }
    }
    ASSERT_EQ(given, kept.size());
    ASSERT_TRUE(window.IsGiven());
    for (auto at = window.End(); at != window.Next(); ++at) {
      ASSERT_TRUE(same_run(at, window.End() - 1)) << "row " << at;
    }
    jumped += window.Next() - window.End();
  }
  if (runs.nulls == 0) {
    EXPECT_GT(jumped, 0);
  }
}

template<typename T>
void CheckRuns(const duckdb::LogicalType& type, T (*value_of)(uint64_t)) {
  for (const auto codec :
       {COMPRESSION_RLE, COMPRESSION_COL_RLE_LZ4, COMPRESSION_COL_RLE_ZSTD}) {
    SCOPED_TRACE(absl::StrCat(duckdb::CompressionTypeToString(codec), " ",
                              type.ToString()));
    {
      const RunsColumn<T> runs{codec, type, value_of};
      ASSERT_NO_FATAL_FAILURE(CheckValuesOfRuns(runs, codec));
      if (!runs.Column().DataBlocks()[0].codec->decompression.repeat_runs) {
        continue;
      }
    }
    for (const uint64_t null_every :
         {uint64_t{0}, uint64_t{7}, uint64_t{5000}}) {
      SCOPED_TRACE(absl::StrCat("NULLs in every ", null_every, " rows"));
      const RunsColumn<T> runs{codec, type, value_of, null_every};
      ASSERT_NO_FATAL_FAILURE(CheckWindowsOfRuns(runs));
    }
  }
}

TEST_F(ColumnReaderTest, RunsAreGivenOncePerRun) {
  CheckRuns<int64_t>(duckdb::LogicalType::BIGINT, [](uint64_t run) {
    return static_cast<int64_t>(run * 7919 % 5003) * 1000;
  });
  CheckRuns<int32_t>(duckdb::LogicalType::INTEGER, [](uint64_t run) {
    return static_cast<int32_t>(run) - 70000;
  });
  CheckRuns<int16_t>(duckdb::LogicalType::SMALLINT, [](uint64_t run) {
    return static_cast<int16_t>(run % 1009);
  });
  CheckRuns<double>(duckdb::LogicalType::DOUBLE, [](uint64_t run) {
    return static_cast<double>(run % 3001) / 7;
  });
  CheckRuns<duckdb::hugeint_t>(duckdb::LogicalType::HUGEINT, [](uint64_t run) {
    return duckdb::hugeint_t{int64_t{1} << 20, run * 7919 % 5003 * 1000003};
  });
}

TEST_F(ColumnReaderTest, ScansTrustTheWarmMapBetweenTwoResidentEnds) {
  constexpr uint32_t kRgSize = STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 640 * kRgSize;
  constexpr uint64_t kRun = 256 * duckdb::PageResidency::kPageSize;
  constexpr uint64_t kEverything = std::numeric_limits<uint64_t>::max();
  constexpr irs::field_id kPlain = 1;
  constexpr irs::field_id kRuns = 2;
  const auto plain = [](uint64_t row) { return static_cast<int64_t>(row * 7); };
  const auto runs = [](uint64_t row) {
    const auto group = row / kRgSize;
    return static_cast<int64_t>(group % 2 == 0 ? row * 3 : group);
  };
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{mem.Tracker("seg"), irs::WriteTier::Merge};
    auto& plain_writer = w.OpenColumn(
      kPlain, duckdb::LogicalType::BIGINT,
      {.row_group_size = kRgSize, .compression = COMPRESSION_UNCOMPRESSED});
    auto& runs_writer = w.OpenColumn(kRuns, duckdb::LogicalType::BIGINT,
                                     {.row_group_size = kRgSize});
    for (uint64_t pos = 0; pos < kRows; pos += kRgSize) {
      duckdb::Vector plain_values{duckdb::LogicalType::BIGINT, kRgSize};
      duckdb::Vector runs_values{duckdb::LogicalType::BIGINT, kRgSize};
      auto* plain_data =
        duckdb::FlatVector::GetDataMutable<int64_t>(plain_values);
      auto* runs_data =
        duckdb::FlatVector::GetDataMutable<int64_t>(runs_values);
      for (duckdb::idx_t k = 0; k < kRgSize; ++k) {
        plain_data[k] = plain(pos + k);
        runs_data[k] = runs(pos + k);
      }
      duckdb::FlatVector::SetSize(plain_values, kRgSize);
      duckdb::FlatVector::SetSize(runs_values, kRgSize);
      plain_writer.Append(plain_values, kRgSize);
      runs_writer.Append(runs_values, kRgSize);
    }
    w.Commit(0);
    mem.Seal("seg", *w.TakeReader());
  }

  ScriptedFileSystem fs{mem.Fs()};
  auto meta = mem.ReadMeta("seg");
  irs::SegmentReader r{irs::format_utils::OpenInput(
                         fs, mem.Root(), irs::FileName("seg", irs::kColFile),
                         mem.Written("seg").Size(irs::kColFile), {},
                         duckdb::MappedFileAccess::SEQUENTIAL),
                       std::move(meta)};
  ASSERT_NE(fs.mapped, nullptr);
  auto& mapping = *fs.mapped;
  ASSERT_TRUE(absl::c_any_of(r.Column(kRuns)->DataBlocks(),
                             [](const auto& b) { return b.byte_size == 0; }));
  const auto check = [&](irs::field_id field,
                         const std::function<int64_t(uint64_t)>& value_of) {
    const auto& col = *r.Column(field);
    const auto groups = col.DataBlocks();
    std::vector<PrefetchRange> blocks;
    for (const auto& b : groups) {
      if (b.byte_size != 0) {
        blocks.emplace_back(b.file_offset, b.byte_size);
      }
    }
    ASSERT_GE(blocks.size(), 8);
    std::vector<bool> asked;
    const auto scan = [&] {
      mapping.prefetched.clear();
      asked.clear();
      auto state = col.InitScan(r.Ctx());
      size_t advised_end = 0;
      for (uint64_t pos = 0; pos < kRows; pos += kRgSize) {
        duckdb::Vector result{duckdb::LogicalType::BIGINT, kRgSize};
        col.Scan(state, result, kRgSize);
        result.Flatten();
        const auto* values = duckdb::FlatVector::GetData<int64_t>(result);
        for (duckdb::idx_t k = 0; k < kRgSize; ++k) {
          ASSERT_EQ(values[k], value_of(pos + k)) << "row " << pos + k;
        }
        const auto group = pos / kRgSize;
        if (groups[group].byte_size != 0) {
          asked.push_back(group >= advised_end);
        }
        advised_end = state.advised_end;
      }
    };
    const auto resident = [&](const PrefetchRange& b) {
      return duckdb::PageResidency::IsResident(r.File()->Data() + b.offset,
                                               b.size);
    };
    const auto prefetched = [&](const PrefetchRange& b) {
      return absl::c_any_of(mapping.prefetched, [&](const PrefetchRange& p) {
        return p.offset <= b.offset && b.offset + b.size <= p.offset + p.size;
      });
    };

    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(kEverything));
    duckdb::PageResidency::Invalidate();
    auto epoch = duckdb::PageResidency::Epoch();
    ASSERT_NO_FATAL_FAILURE(scan());
    EXPECT_EQ(duckdb::PageResidency::Epoch(), epoch);
    EXPECT_TRUE(absl::c_none_of(blocks, prefetched));
    EXPECT_EQ(static_cast<size_t>(absl::c_count(asked, true)), blocks.size());

    ASSERT_NO_FATAL_FAILURE(scan());
    EXPECT_EQ(duckdb::PageResidency::Epoch(), epoch);
    EXPECT_TRUE(absl::c_none_of(blocks, prefetched));
    ASSERT_EQ(asked.size(), blocks.size());
    EXPECT_LT(static_cast<size_t>(absl::c_count(asked, true)),
              blocks.size() / 2);
    EXPECT_TRUE(asked.front());
    uint64_t run = 0;
    for (size_t b = 0; b != blocks.size(); ++b) {
      run = asked[b] ? blocks[b].size : run + blocks[b].size;
      EXPECT_LE(run, kRun);
    }
    size_t tail = 0;
    for (size_t b = 1; b != blocks.size() && !asked[b]; ++b) {
      tail = b;
    }
    ASSERT_GT(tail, 0);

    const auto half = blocks.size() / 2 + 1;
    ASSERT_NO_FATAL_FAILURE(
      mapping.KeepUntil(blocks[half - 1].offset + blocks[half - 1].size));
    ASSERT_TRUE(resident(blocks[half - 1]));
    ASSERT_FALSE(resident(blocks[half]));
    ASSERT_NO_FATAL_FAILURE(scan());
    EXPECT_NE(duckdb::PageResidency::Epoch(), epoch);
    for (size_t b = 0; b < blocks.size(); ++b) {
      EXPECT_EQ(prefetched(blocks[b]), b >= half) << "block " << b;
    }

    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(kEverything));
    ASSERT_NO_FATAL_FAILURE(scan());
    epoch = duckdb::PageResidency::Epoch();
    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(0));
    ASSERT_NO_FATAL_FAILURE(scan());
    EXPECT_NE(duckdb::PageResidency::Epoch(), epoch);
    EXPECT_TRUE(absl::c_all_of(blocks, prefetched));

    epoch = duckdb::PageResidency::Epoch();
    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(0));
    ASSERT_NO_FATAL_FAILURE(scan());
    EXPECT_EQ(duckdb::PageResidency::Epoch(), epoch);
    EXPECT_TRUE(absl::c_all_of(blocks, prefetched));

    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(kEverything));
    ASSERT_NO_FATAL_FAILURE(scan());
    epoch = duckdb::PageResidency::Epoch();
    ASSERT_NO_FATAL_FAILURE(mapping.Drop(blocks.front().offset, 1));
    ASSERT_NO_FATAL_FAILURE(scan());
    EXPECT_NE(duckdb::PageResidency::Epoch(), epoch);
    EXPECT_TRUE(prefetched(blocks.front()));

    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(kEverything));
    ASSERT_NO_FATAL_FAILURE(scan());
    epoch = duckdb::PageResidency::Epoch();
    ASSERT_NO_FATAL_FAILURE(
      mapping.Drop(blocks[tail].offset + blocks[tail].size - 1, 1));
    ASSERT_NO_FATAL_FAILURE(scan());
    EXPECT_NE(duckdb::PageResidency::Epoch(), epoch);
    EXPECT_TRUE(prefetched(blocks[tail]));

    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(kEverything));
    ASSERT_NO_FATAL_FAILURE(scan());
    ASSERT_NO_FATAL_FAILURE(
      mapping.KeepUntil(blocks[half - 1].offset + blocks[half - 1].size));
    ASSERT_NO_FATAL_FAILURE(scan());
    ASSERT_TRUE(resident(blocks[half + 1]));
    ASSERT_NO_FATAL_FAILURE(
      mapping.Drop(blocks[half + 1].offset + blocks[half + 1].size / 2, 1));
    ASSERT_NO_FATAL_FAILURE(scan());
    EXPECT_TRUE(prefetched(blocks[half + 1]));
  };
  ASSERT_NO_FATAL_FAILURE(check(kPlain, plain));
  ASSERT_NO_FATAL_FAILURE(check(kRuns, runs));
}

TEST_F(ColumnReaderTest, ScansAskAboutABlockLargerThanARunInFull) {
  constexpr uint32_t kRgSize = 128 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr uint64_t kRun = 256 * duckdb::PageResidency::kPageSize;
  constexpr irs::field_id kWide = 1;
  const auto value = [](uint64_t row) {
    return static_cast<int64_t>(absl::StableHash(row));
  };
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{mem.Tracker("seg"), irs::WriteTier::Merge};
    auto& writer = w.OpenColumn(
      kWide, duckdb::LogicalType::BIGINT,
      {.row_group_size = kRgSize, .compression = COMPRESSION_BITPACKING});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector values{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(values);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        data[k] = value(pos + k);
      }
      duckdb::FlatVector::SetSize(values, STANDARD_VECTOR_SIZE);
      writer.Append(values, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    mem.Seal("seg", *w.TakeReader());
  }

  ScriptedFileSystem fs{mem.Fs()};
  auto meta = mem.ReadMeta("seg");
  irs::SegmentReader r{irs::format_utils::OpenInput(
                         fs, mem.Root(), irs::FileName("seg", irs::kColFile),
                         mem.Written("seg").Size(irs::kColFile), {},
                         duckdb::MappedFileAccess::SEQUENTIAL),
                       std::move(meta)};
  ASSERT_NE(fs.mapped, nullptr);
  auto& mapping = *fs.mapped;
  const auto& col = *r.Column(kWide);
  const auto blocks = col.DataBlocks();
  ASSERT_EQ(blocks.size(), 3);
  ASSERT_TRUE(absl::c_all_of(
    blocks, [&](const auto& block) { return block.byte_size > kRun; }));
  const auto scan = [&] {
    mapping.prefetched.clear();
    auto state = col.InitScan(r.Ctx());
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector result{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      col.Scan(state, result, STANDARD_VECTOR_SIZE);
      result.Flatten();
      const auto* values = duckdb::FlatVector::GetData<int64_t>(result);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        ASSERT_EQ(values[k], value(pos + k)) << "row " << pos + k;
      }
    }
  };
  const auto prefetched = [&](const irs::ColumnBlockMeta& block) {
    return absl::c_any_of(mapping.prefetched, [&](const PrefetchRange& p) {
      return p.offset <= block.file_offset &&
             block.file_offset + block.byte_size <= p.offset + p.size;
    });
  };

  ASSERT_NO_FATAL_FAILURE(scan());
  ASSERT_NO_FATAL_FAILURE(scan());
  EXPECT_TRUE(mapping.prefetched.empty());

  ASSERT_NO_FATAL_FAILURE(
    mapping.Drop(blocks[1].file_offset + blocks[1].byte_size / 2, 1));
  ASSERT_NO_FATAL_FAILURE(scan());
  EXPECT_TRUE(prefetched(blocks[1]));
  EXPECT_FALSE(prefetched(blocks[0]));
}

TEST_F(ColumnReaderTest, PointReaderReopensBlocksItClosed) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kGroups = 20;
  constexpr uint64_t kRows = kGroups * kRgSize;
  constexpr size_t kValueSize = 1024;
  constexpr irs::field_id kS = 1;
  const auto value = [](uint64_t row) {
    std::string v(kValueSize, ' ');
    std::mt19937_64 random{row};
    for (auto& c : v) {
      c = static_cast<char>('a' + random() % 26);
    }
    return v;
  };
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{mem.Tracker("seg")};
    auto& cw = w.OpenColumn(
      kS, duckdb::LogicalType::VARCHAR,
      {.row_group_size = kRgSize, .compression = COMPRESSION_UNCOMPRESSED});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector vs{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* ds = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vs);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        ds[k] = duckdb::StringVector::AddString(vs, value(pos + k));
      }
      duckdb::FlatVector::SetSize(vs, STANDARD_VECTOR_SIZE);
      cw.Append(vs, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    mem.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(mem, "seg");
  const auto& col = *r.Column(kS);
  std::vector<uint64_t> first_rows;
  uint64_t stored = 0;
  uint64_t rows = 0;
  for (const auto& block : col.DataBlocks()) {
    ASSERT_GT(block.tuple_count, 1);
    first_rows.push_back(rows);
    rows += block.tuple_count;
    stored += block.byte_size;
  }
  ASSERT_EQ(rows, kRows);
  ASSERT_GT(stored, uint64_t{64} << 20);
  irs::ColumnReader::PointReader reader{r, col};
  duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
  for (const uint64_t pass : {uint64_t{0}, uint64_t{1}}) {
    for (const auto first : first_rows) {
      const auto row = first + pass;
      ASSERT_TRUE(reader.FetchRow(row, out, 0));
      ASSERT_EQ(
        duckdb::FlatVector::GetData<duckdb::string_t>(out)[0].GetString(),
        value(row))
        << "row " << row;
    }
  }
}

TEST_F(ColumnReaderTest, SameColumnsGiveTheSameFileSize) {
  constexpr irs::field_id kS = 1;
  constexpr uint64_t kRows = 1000;
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  std::vector<uint64_t> lengths;
  for (int file = 0; file != 16; ++file) {
    const auto name = absl::StrCat("seg", file);
    {
      irs::ColWriter w{mem.Tracker(name)};
      auto& cw = w.OpenColumn(
        kS, duckdb::LogicalType::BIGINT,
        {.row_group_size = 2048, .compression = COMPRESSION_UNCOMPRESSED});
      duckdb::Vector values{duckdb::LogicalType::BIGINT, kRows};
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(values);
      for (uint64_t row = 0; row != kRows; ++row) {
        data[row] = static_cast<int64_t>(row * 7);
      }
      duckdb::FlatVector::SetSize(values, kRows);
      cw.Append(values, kRows);
      w.Commit(0);
    }
    lengths.push_back(mem
                        .Open(irs::FileName(name, irs::kColFile),
                              duckdb::MappedFileAccess::NORMAL)
                        ->GetSize());
  }
  EXPECT_EQ(lengths.size(), absl::c_count(lengths, lengths.front()));
}

TEST_F(ColumnReaderTest, SegmentRoundTripStruct) {
  constexpr uint64_t kRows = 6000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kT = 9;
  duckdb::child_list_t<duckdb::LogicalType> fields;
  fields.emplace_back("a", duckdb::LogicalType::BIGINT);
  fields.emplace_back("b", duckdb::LogicalType::VARCHAR);
  const auto stype = duckdb::LogicalType::STRUCT(fields);

  auto s_valid = [](uint64_t g) { return g % 11 != 0; };
  auto a_valid = [](uint64_t g) { return g % 10 != 0; };
  auto a_val = [](uint64_t g) { return static_cast<int64_t>(g); };
  auto b_valid = [](uint64_t g) { return g % 7 != 0; };
  auto b_val = [](uint64_t g) { return "v" + std::to_string(g); };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwT = w.OpenColumn(kT, stype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{stype, STANDARD_VECTOR_SIZE};
      auto& entries = duckdb::StructVector::GetEntries(v);
      auto* da = duckdb::FlatVector::GetDataMutable<int64_t>(entries[0]);
      auto* db =
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(entries[1]);
      auto& va = duckdb::FlatVector::ValidityMutable(entries[0]);
      auto& vb = duckdb::FlatVector::ValidityMutable(entries[1]);
      auto& vs = duckdb::FlatVector::ValidityMutable(v);
      va.Reset(STANDARD_VECTOR_SIZE);
      vb.Reset(STANDARD_VECTOR_SIZE);
      vs.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (!s_valid(g)) {
          vs.SetInvalid(k);
        }
        if (a_valid(g)) {
          da[k] = a_val(g);
        } else {
          va.SetInvalid(k);
        }
        if (b_valid(g)) {
          db[k] = duckdb::StringVector::AddString(entries[1], b_val(g));
        } else {
          vb.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cwT.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ct = r.Column(kT);
  ASSERT_NE(ct, nullptr);
  ASSERT_EQ(ct->RowCount(), kRows);

  auto state = ct->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{stype, STANDARD_VECTOR_SIZE};
    ct->Scan(state, result, take);
    result.Flatten();
    auto& entries = duckdb::StructVector::GetEntries(result);
    const auto* da = duckdb::FlatVector::GetData<int64_t>(entries[0]);
    const auto* db = duckdb::FlatVector::GetData<duckdb::string_t>(entries[1]);
    const auto& sv = duckdb::FlatVector::Validity(result);
    const auto& va = duckdb::FlatVector::Validity(entries[0]);
    const auto& vb = duckdb::FlatVector::Validity(entries[1]);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      EXPECT_EQ(sv.RowIsValid(k), s_valid(g)) << "struct row " << g;
      if (a_valid(g)) {
        ASSERT_TRUE(va.RowIsValid(k)) << "a row " << g;
        EXPECT_EQ(da[k], a_val(g)) << "a row " << g;
      } else {
        EXPECT_FALSE(va.RowIsValid(k)) << "a row " << g;
      }
      if (b_valid(g)) {
        ASSERT_TRUE(vb.RowIsValid(k)) << "b row " << g;
        EXPECT_EQ(db[k].GetString(), b_val(g)) << "b row " << g;
      } else {
        EXPECT_FALSE(vb.RowIsValid(k)) << "b row " << g;
      }
    }
    pos += take;
  }
}

TEST_F(ColumnReaderTest, SegmentRoundTripTuple) {
  constexpr uint64_t kRows = 6000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kT = 9;
  const auto ttype =
    duckdb::LogicalType::TUPLE(std::vector<duckdb::LogicalType>{
      duckdb::LogicalType::BIGINT, duckdb::LogicalType::DOUBLE});
  ASSERT_EQ(ttype.id(), duckdb::LogicalTypeId::TUPLE);

  auto t_valid = [](uint64_t g) { return g % 11 != 0; };
  auto x_valid = [](uint64_t g) { return g % 10 != 0; };
  auto x_val = [](uint64_t g) { return static_cast<int64_t>(g); };
  auto y_val = [](uint64_t g) { return static_cast<double>(g) / 4; };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwT = w.OpenColumn(kT, ttype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{ttype, STANDARD_VECTOR_SIZE};
      auto& entries = duckdb::StructVector::GetEntries(v);
      auto* dx = duckdb::FlatVector::GetDataMutable<int64_t>(entries[0]);
      auto* dy = duckdb::FlatVector::GetDataMutable<double>(entries[1]);
      auto& vx = duckdb::FlatVector::ValidityMutable(entries[0]);
      auto& vt = duckdb::FlatVector::ValidityMutable(v);
      vx.Reset(STANDARD_VECTOR_SIZE);
      vt.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (!t_valid(g)) {
          vt.SetInvalid(k);
        }
        if (x_valid(g)) {
          dx[k] = x_val(g);
        } else {
          vx.SetInvalid(k);
        }
        dy[k] = y_val(g);
      }
      duckdb::FlatVector::SetSize(v, take);
      cwT.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ct = r.Column(kT);
  ASSERT_NE(ct, nullptr);
  ASSERT_EQ(ct->RowCount(), kRows);
  EXPECT_EQ(ct->StructFieldCount(), 2);

  auto state = ct->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{ttype, STANDARD_VECTOR_SIZE};
    ct->Scan(state, result, take);
    result.Flatten();
    auto& entries = duckdb::StructVector::GetEntries(result);
    const auto* dx = duckdb::FlatVector::GetData<int64_t>(entries[0]);
    const auto* dy = duckdb::FlatVector::GetData<double>(entries[1]);
    const auto& tv = duckdb::FlatVector::Validity(result);
    const auto& vx = duckdb::FlatVector::Validity(entries[0]);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      EXPECT_EQ(tv.RowIsValid(k), t_valid(g)) << "tuple row " << g;
      if (x_valid(g)) {
        ASSERT_TRUE(vx.RowIsValid(k)) << "x row " << g;
        EXPECT_EQ(dx[k], x_val(g)) << "x row " << g;
      } else {
        EXPECT_FALSE(vx.RowIsValid(k)) << "x row " << g;
      }
      EXPECT_EQ(dy[k], y_val(g)) << "y row " << g;
    }
    pos += take;
  }
}

// Gather (sparse, multi-run, multi-row-group) a top-level STRUCT column.
// Regression: a top-level STRUCT/ARRAY reader carries no data segments, so its
// row cursor lives entirely in the child states. GatherCursor must reflect that
// real position; if it were stuck at 0 the 2nd+ run would re-Skip from the
// origin and desync the children -> wrong rows.
TEST_F(ColumnReaderTest, GatherStructAcrossRowGroups) {
  constexpr uint64_t kRows = 10000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kT = 9;
  duckdb::child_list_t<duckdb::LogicalType> fields;
  fields.emplace_back("a", duckdb::LogicalType::BIGINT);
  fields.emplace_back("b", duckdb::LogicalType::VARCHAR);
  const auto stype = duckdb::LogicalType::STRUCT(fields);

  auto s_valid = [](uint64_t g) { return g % 11 != 0; };
  auto a_valid = [](uint64_t g) { return g % 10 != 0; };
  auto a_val = [](uint64_t g) { return static_cast<int64_t>(g); };
  auto b_val = [](uint64_t g) { return "v" + std::to_string(g); };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwT = w.OpenColumn(kT, stype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{stype, STANDARD_VECTOR_SIZE};
      auto& entries = duckdb::StructVector::GetEntries(v);
      auto* da = duckdb::FlatVector::GetDataMutable<int64_t>(entries[0]);
      auto* db =
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(entries[1]);
      auto& va = duckdb::FlatVector::ValidityMutable(entries[0]);
      auto& vs = duckdb::FlatVector::ValidityMutable(v);
      va.Reset(STANDARD_VECTOR_SIZE);
      vs.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (!s_valid(g)) {
          vs.SetInvalid(k);
        }
        if (a_valid(g)) {
          da[k] = a_val(g);
        } else {
          va.SetInvalid(k);
        }
        db[k] = duckdb::StringVector::AddString(entries[1], b_val(g));
      }
      duckdb::FlatVector::SetSize(v, take);
      cwT.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ct = r.Column(kT);
  ASSERT_NE(ct, nullptr);

  Rows rows{{3, 4, 5, 100, 101, 4096, 4097, 8000, 9000, 9999}};
  auto state = ct->InitScan(r.Ctx());
  duckdb::Vector result{stype, STANDARD_VECTOR_SIZE};
  irs::column_internal::GatherRows(*ct, state, rows, result, /*out_offset=*/0);
  result.Flatten();
  auto& entries = duckdb::StructVector::GetEntries(result);
  const auto* da = duckdb::FlatVector::GetData<int64_t>(entries[0]);
  const auto* db = duckdb::FlatVector::GetData<duckdb::string_t>(entries[1]);
  const auto& sv = duckdb::FlatVector::Validity(result);
  const auto& va = duckdb::FlatVector::Validity(entries[0]);
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto g = rows[i];
    EXPECT_EQ(sv.RowIsValid(i), s_valid(g)) << "struct row " << g;
    if (a_valid(g)) {
      ASSERT_TRUE(va.RowIsValid(i)) << "a row " << g;
      EXPECT_EQ(da[i], a_val(g)) << "a row " << g;
    } else {
      EXPECT_FALSE(va.RowIsValid(i)) << "a row " << g;
    }
    EXPECT_EQ(db[i].GetString(), b_val(g)) << "b row " << g;
  }
}

TEST_F(ColumnReaderTest, GatherStructDenseKeepsFieldsOnOneRow) {
  constexpr uint64_t kRows = 12288;
  constexpr irs::field_id kT = 9;
  duckdb::child_list_t<duckdb::LogicalType> fields;
  fields.emplace_back("a", duckdb::LogicalType::BIGINT);
  fields.emplace_back("b", duckdb::LogicalType::VARCHAR);
  const auto stype = duckdb::LogicalType::STRUCT(fields);
  auto b_val = [](uint64_t g) {
    return "value_" + std::to_string(g) + "_padding";
  };
  for (const bool nulls : {false, true}) {
    for (const std::string codec : {"auto", "uncompressed"}) {
      SCOPED_TRACE(testing::Message()
                   << "nulls " << nulls << " codec " << codec);
      const tests::ScopedSetting forced{"force_compression",
                                        duckdb::Value{codec}};
      auto s_valid = [&](uint64_t g) { return !nulls || g % 7 != 0; };
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      {
        irs::ColWriter w{dir.Tracker("seg")};
        auto& cw = w.OpenColumn(kT, stype, {.row_group_size = 4096});
        for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
          duckdb::Vector v{stype, STANDARD_VECTOR_SIZE};
          auto& entries = duckdb::StructVector::GetEntries(v);
          auto* da = duckdb::FlatVector::GetDataMutable<int64_t>(entries[0]);
          auto* db =
            duckdb::FlatVector::GetDataMutable<duckdb::string_t>(entries[1]);
          auto& vs = duckdb::FlatVector::ValidityMutable(v);
          vs.Reset(STANDARD_VECTOR_SIZE);
          for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
            const auto g = pos + k;
            if (!s_valid(g)) {
              vs.SetInvalid(k);
            }
            da[k] = static_cast<int64_t>(g);
            db[k] = duckdb::StringVector::AddString(entries[1], b_val(g));
          }
          duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
          cw.Append(v, STANDARD_VECTOR_SIZE);
        }
        w.Commit(0);
        dir.Seal("seg", *w.TakeReader());
      }
      irs::SegmentReader r = tests::OpenColReader(dir, "seg");
      const auto* ct = r.Column(kT);
      ASSERT_NE(ct, nullptr);
      auto state = ct->InitScan(r.Ctx());
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      auto gather = [&](uint64_t anchor, duckdb::idx_t hits,
                        duckdb::idx_t step) {
        for (duckdb::idx_t i = 0; i < hits; ++i) {
          sel.set_index(i, i * step);
        }
        duckdb::Vector out{stype, STANDARD_VECTOR_SIZE};
        ct->GatherDense(state, anchor, sel, hits, STANDARD_VECTOR_SIZE, out);
        out.Flatten();
        auto& entries = duckdb::StructVector::GetEntries(out);
        const auto* da = duckdb::FlatVector::GetData<int64_t>(entries[0]);
        const auto* db =
          duckdb::FlatVector::GetData<duckdb::string_t>(entries[1]);
        const auto& sv = duckdb::FlatVector::Validity(out);
        for (duckdb::idx_t i = 0; i < hits; ++i) {
          const auto g = anchor + i * step;
          ASSERT_EQ(sv.RowIsValid(i), s_valid(g)) << "row " << g;
          if (s_valid(g)) {
            ASSERT_EQ(da[i], static_cast<int64_t>(g)) << "row " << g;
            ASSERT_EQ(db[i].GetString(), b_val(g)) << "row " << g;
          }
        }
      };
      gather(0, 1900, 1);
      gather(2048, STANDARD_VECTOR_SIZE, 1);
      gather(4096, 1024, 2);
      gather(6144, STANDARD_VECTOR_SIZE, 1);
      gather(8192, 20, 97);
      gather(10240, 60, 33);
    }
  }
}

TEST_F(ColumnReaderTest, ScanStructAfterNullBlockKeepsFieldsOnOneRow) {
  constexpr uint64_t kRows = 8192;
  constexpr uint64_t kNullRows = 4096;
  constexpr irs::field_id kT = 9;
  duckdb::child_list_t<duckdb::LogicalType> fields;
  fields.emplace_back("a", duckdb::LogicalType::BIGINT);
  fields.emplace_back("b", duckdb::LogicalType::VARCHAR);
  const auto stype = duckdb::LogicalType::STRUCT(fields);
  auto b_val = [](uint64_t g) {
    return "value_" + std::to_string(g) + "_padding";
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cw = w.OpenColumn(kT, stype, {.row_group_size = 4096});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector v{stype, STANDARD_VECTOR_SIZE};
      auto& entries = duckdb::StructVector::GetEntries(v);
      auto* da = duckdb::FlatVector::GetDataMutable<int64_t>(entries[0]);
      auto* db =
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(entries[1]);
      auto& vs = duckdb::FlatVector::ValidityMutable(v);
      vs.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        const auto g = pos + k;
        if (g < kNullRows) {
          vs.SetInvalid(k);
        }
        da[k] = static_cast<int64_t>(g);
        db[k] = duckdb::StringVector::AddString(entries[1], b_val(g));
      }
      duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
      cw.Append(v, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ct = r.Column(kT);
  ASSERT_NE(ct, nullptr);
  auto state = ct->InitScan(r.Ctx());
  for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector out{stype, STANDARD_VECTOR_SIZE};
    ASSERT_EQ(ct->Scan(state, out, STANDARD_VECTOR_SIZE), STANDARD_VECTOR_SIZE);
    out.Flatten();
    auto& entries = duckdb::StructVector::GetEntries(out);
    const auto* da = duckdb::FlatVector::GetData<int64_t>(entries[0]);
    const auto* db = duckdb::FlatVector::GetData<duckdb::string_t>(entries[1]);
    const auto& sv = duckdb::FlatVector::Validity(out);
    for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
      const auto g = pos + i;
      ASSERT_EQ(sv.RowIsValid(i), g >= kNullRows) << "row " << g;
      if (g >= kNullRows) {
        ASSERT_EQ(da[i], static_cast<int64_t>(g)) << "row " << g;
        ASSERT_EQ(db[i].GetString(), b_val(g)) << "row " << g;
      }
    }
  }
}

// Fixed-size ARRAY(BIGINT, 3) with array-level + element-level NULLs, multi-rg.
TEST_F(ColumnReaderTest, SegmentRoundTripArray) {
  constexpr uint64_t kRows = 5000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kArr = 14;
  constexpr duckdb::idx_t kDim = 3;
  const auto atype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::BIGINT, kDim);

  auto arr_valid = [](uint64_t g) { return g % 9 != 0; };
  auto elem_valid = [](uint64_t g, uint64_t i) {
    return (g * kDim + i) % 5 != 0;
  };
  auto elem_val = [](uint64_t g, uint64_t i) {
    return static_cast<int64_t>(g * 100 + i);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwArr = w.OpenColumn(kArr, atype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{atype, STANDARD_VECTOR_SIZE};
      auto& child = duckdb::ArrayVector::GetChildMutable(v);
      auto* cd = duckdb::FlatVector::GetDataMutable<int64_t>(child);
      auto& av = duckdb::FlatVector::ValidityMutable(v);
      auto& cv = duckdb::FlatVector::ValidityMutable(child);
      av.Reset(STANDARD_VECTOR_SIZE);
      cv.Reset(STANDARD_VECTOR_SIZE * kDim);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (!arr_valid(g)) {
          av.SetInvalid(k);
        }
        for (duckdb::idx_t i = 0; i < kDim; ++i) {
          if (elem_valid(g, i)) {
            cd[k * kDim + i] = elem_val(g, i);
          } else {
            cv.SetInvalid(k * kDim + i);
          }
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cwArr.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ca = r.Column(kArr);
  ASSERT_NE(ca, nullptr);
  ASSERT_EQ(ca->RowCount(), kRows);
  auto state = ca->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{atype, STANDARD_VECTOR_SIZE};
    ca->Scan(state, result, take);
    result.Flatten();
    const auto& child = duckdb::ArrayVector::GetChild(result);
    const auto* cd = duckdb::FlatVector::GetData<int64_t>(child);
    const auto& av = duckdb::FlatVector::Validity(result);
    const auto& cv = duckdb::FlatVector::Validity(child);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      EXPECT_EQ(av.RowIsValid(k), arr_valid(g)) << "array row " << g;
      for (duckdb::idx_t i = 0; i < kDim; ++i) {
        if (elem_valid(g, i)) {
          ASSERT_TRUE(cv.RowIsValid(k * kDim + i)) << "elem " << g << ":" << i;
          EXPECT_EQ(cd[k * kDim + i], arr_valid(g) ? elem_val(g, i) : 0)
            << "elem " << g << ":" << i;
        } else {
          EXPECT_FALSE(cv.RowIsValid(k * kDim + i)) << "elem " << g << ":" << i;
        }
      }
    }
    pos += take;
  }
}

// Gather (sparse, multi-run, multi-row-group) a top-level ARRAY column. Same
// regression class as GatherStructAcrossRowGroups: an ARRAY reader has no data
// segments of its own; its row cursor is the element child's cursor /
// array_size.
TEST_F(ColumnReaderTest, GatherArrayAcrossRowGroups) {
  constexpr uint64_t kRows = 10000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kArr = 14;
  constexpr duckdb::idx_t kDim = 3;
  const auto atype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::BIGINT, kDim);

  auto arr_valid = [](uint64_t g) { return g % 9 != 0; };
  auto elem_val = [](uint64_t g, uint64_t i) {
    return static_cast<int64_t>(g * 100 + i);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwArr = w.OpenColumn(kArr, atype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{atype, STANDARD_VECTOR_SIZE};
      auto& child = duckdb::ArrayVector::GetChildMutable(v);
      auto* cd = duckdb::FlatVector::GetDataMutable<int64_t>(child);
      auto& av = duckdb::FlatVector::ValidityMutable(v);
      auto& cv = duckdb::FlatVector::ValidityMutable(child);
      av.Reset(STANDARD_VECTOR_SIZE);
      cv.Reset(STANDARD_VECTOR_SIZE * kDim);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (!arr_valid(g)) {
          av.SetInvalid(k);
        }
        for (duckdb::idx_t i = 0; i < kDim; ++i) {
          cd[k * kDim + i] = elem_val(g, i);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cwArr.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ca = r.Column(kArr);
  ASSERT_NE(ca, nullptr);
  Rows rows{{3, 4, 5, 100, 101, 4096, 4097, 8000, 9000, 9999}};
  auto state = ca->InitScan(r.Ctx());
  duckdb::Vector result{atype, STANDARD_VECTOR_SIZE};
  irs::column_internal::GatherRows(*ca, state, rows, result, /*out_offset=*/0);
  result.Flatten();
  const auto& child = duckdb::ArrayVector::GetChild(result);
  const auto* cd = duckdb::FlatVector::GetData<int64_t>(child);
  const auto& av = duckdb::FlatVector::Validity(result);
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto g = rows[i];
    EXPECT_EQ(av.RowIsValid(i), arr_valid(g)) << "array row " << g;
    for (duckdb::idx_t e = 0; e < kDim; ++e) {
      EXPECT_EQ(cd[i * kDim + e], arr_valid(g) ? elem_val(g, e) : 0)
        << "elem " << g << ":" << e;
    }
  }
}

TEST_F(ColumnReaderTest, SkipLandsOnItsRowFromAnywhere) {
  constexpr uint64_t kRows = 20000;
  constexpr uint32_t kRgSize = 1024;
  constexpr irs::field_id kField = 1;
  const auto value_of = [](uint64_t g) {
    return static_cast<int64_t>(g * 7919 % 100003);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cw = w.OpenColumn(kField, duckdb::LogicalType::BIGINT,
                            {.row_group_size = kRgSize});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<int64_t>(v);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        d[k] = value_of(pos + k);
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().size(), 8U);
  const auto row_at = [&](irs::ColumnReader::ScanState& state) {
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    col->Scan(state, out, 1);
    out.Flatten();
    return duckdb::FlatVector::GetData<int64_t>(out)[0];
  };
  for (const uint64_t row :
       {uint64_t{5}, uint64_t{kRgSize}, uint64_t{kRgSize + 3},
        uint64_t{7 * kRgSize - 1}, kRows / 2, kRows - 1}) {
    auto state = col->InitScan(r.Ctx());
    col->Skip(state, row);
    EXPECT_EQ(col->GatherCursor(state), row);
    EXPECT_EQ(row_at(state), value_of(row)) << "row " << row;
    if (row + 1 + 2 * kRgSize < kRows) {
      col->Skip(state, 2 * kRgSize);
      EXPECT_EQ(row_at(state), value_of(row + 1 + 2 * kRgSize))
        << "row " << row;
    }
  }

  auto state = col->InitScan(r.Ctx());
  duckdb::Vector block{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
  col->Scan(state, block, kRgSize);
  col->Skip(state, 0);
  EXPECT_EQ(row_at(state), value_of(kRgSize));
  col->Skip(state, kRows);
  EXPECT_EQ(col->GatherCursor(state), kRows);
}

TEST_F(ColumnReaderTest, AScanStateMovedOntoItselfKeepsItsRow) {
  constexpr uint64_t kRows = 3000;
  constexpr uint64_t kRow = 1500;
  constexpr irs::field_id kId = 1;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteColumn(dir, kId, duckdb::LogicalType::BIGINT, kRows, 1024,
              [](uint64_t g) {
                return duckdb::Value::BIGINT(static_cast<int64_t>(g * 7));
              });
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  auto state = col->InitScan(r.Ctx());
  col->Skip(state, kRow);
  auto& same = state;
  state = std::move(same);
  EXPECT_EQ(kRow, col->GatherCursor(state));
  duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
  col->Scan(state, out, 1);
  out.Flatten();
  EXPECT_EQ(int64_t{kRow * 7}, duckdb::FlatVector::GetData<int64_t>(out)[0]);
}

TEST_F(ColumnReaderTest, VectorReadsInRandomOrderLandOnTheirRows) {
  constexpr uint64_t kRows = 8000;
  constexpr uint32_t kRgSize = 1024;
  constexpr irs::field_id kField = 1;
  constexpr duckdb::idx_t kDim = 16;
  const auto vtype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kDim);
  const auto value_of = [](uint64_t g, duckdb::idx_t i) {
    return std::sin(static_cast<float>(g * kDim + i)) * 123.456F;
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cw = w.OpenColumn(
      kField, vtype,
      {.row_group_size = kRgSize, .compression = COMPRESSION_ALPRD});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{vtype, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<float>(
        duckdb::ArrayVector::GetChildMutable(v));
      for (duckdb::idx_t k = 0; k < take; ++k) {
        for (duckdb::idx_t i = 0; i < kDim; ++i) {
          d[k * kDim + i] = value_of(pos + k, i);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->Child()->DataBlocks().size(), 4U);
  irs::ReadContext ctx{r, /*random_access=*/true};
  irs::IvfVectorReader reader{*col, ctx};
  std::vector<uint64_t> rows(kRows);
  std::iota(rows.begin(), rows.end(), uint64_t{0});
  std::shuffle(rows.begin(), rows.end(), std::mt19937_64{7});
  for (const auto row : rows) {
    const auto* v = reader.ReadDocBatch(row, 1);
    for (duckdb::idx_t i = 0; i < kDim; ++i) {
      ASSERT_EQ(v[i], value_of(row, i)) << "row " << row << " elem " << i;
    }
  }
}

// LIST(BIGINT) with variable lengths + list-level NULLs across row-groups
// (exercises globally-cumulative offsets + element child crossing).
TEST_F(ColumnReaderTest, SegmentRoundTripList) {
  constexpr uint64_t kRows = 5000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kL = 15;
  const auto ltype = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);

  auto list_valid = [](uint64_t g) { return g % 8 != 0; };
  auto list_len = [](uint64_t g) { return g % 4; };  // 0..3
  auto elem_val = [](uint64_t g, uint64_t j) {
    return static_cast<int64_t>(g * 1000 + j);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwL = w.OpenColumn(kL, ltype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{ltype, STANDARD_VECTOR_SIZE};
      auto* le = duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(v);
      auto& lv = duckdb::FlatVector::ValidityMutable(v);
      lv.Reset(STANDARD_VECTOR_SIZE);
      uint64_t child_off = 0;
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        const uint64_t len = list_valid(g) ? list_len(g) : 0;
        le[k] = duckdb::list_entry_t{child_off, len};
        child_off += len;
        if (!list_valid(g)) {
          lv.SetInvalid(k);
        }
      }
      duckdb::ListVector::Reserve(v, child_off);
      auto& child = duckdb::ListVector::GetChildMutable(v);
      auto* cd = duckdb::FlatVector::GetDataMutable<int64_t>(child);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (list_valid(g)) {
          for (uint64_t j = 0; j < list_len(g); ++j) {
            cd[le[k].offset + j] = elem_val(g, j);
          }
        }
      }
      duckdb::ListVector::SetListSize(v, child_off);
      duckdb::FlatVector::SetSize(v, take);
      cwL.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cl = r.Column(kL);
  ASSERT_NE(cl, nullptr);
  ASSERT_EQ(cl->RowCount(), kRows);
  auto state = cl->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{ltype, STANDARD_VECTOR_SIZE};
    cl->Scan(state, result, take);
    result.Flatten();
    const auto* le = duckdb::FlatVector::GetData<duckdb::list_entry_t>(result);
    const auto& lv = duckdb::FlatVector::Validity(result);
    const auto& child = duckdb::ListVector::GetChild(result);
    const auto* cd = duckdb::FlatVector::GetData<int64_t>(child);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      if (!list_valid(g)) {
        EXPECT_FALSE(lv.RowIsValid(k)) << "list row " << g;
        continue;
      }
      ASSERT_TRUE(lv.RowIsValid(k)) << "list row " << g;
      ASSERT_EQ(le[k].length, list_len(g)) << "list row " << g;
      for (uint64_t j = 0; j < list_len(g); ++j) {
        EXPECT_EQ(cd[le[k].offset + j], elem_val(g, j))
          << "list " << g << ":" << j;
      }
    }
    pos += take;
  }
}

// Doubly-nested: list<list<bigint>>. The OUTER list's child (the inner lists)
// exceeds STANDARD_VECTOR_SIZE within a row group, so SealList must slice that
// child into >1 chunk. Each sliced view carries absolute grandchild offsets, so
// serializing the grandchild from offset 0 (rather than the view's base) would
// corrupt every inner list past the first 2048.
TEST_F(ColumnReaderTest, SegmentRoundTripNestedList) {
  constexpr uint64_t kRows = 5000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kL = 21;
  const auto inner = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);
  const auto ltype = duckdb::LogicalType::LIST(inner);

  auto make_row = [&](uint64_t g) {
    std::vector<duckdb::Value> inner_lists;
    const uint64_t n = 1 + (g % 3);  // 1..3 inner lists per outer row
    for (uint64_t i = 0; i < n; ++i) {
      std::vector<duckdb::Value> ints;
      for (uint64_t j = 0; j < ((g + i) % 3); ++j) {
        ints.push_back(duckdb::Value::BIGINT(
          static_cast<int64_t>(g * 100000 + i * 100 + j)));
      }
      inner_lists.push_back(
        duckdb::Value::LIST(duckdb::LogicalType::BIGINT, ints));
    }
    return duckdb::Value::LIST(inner, inner_lists);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwL = w.OpenColumn(kL, ltype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{ltype, STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < take; ++k) {
        v.SetValue(k, make_row(pos + k));
      }
      v.Flatten();
      cwL.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cl = r.Column(kL);
  ASSERT_NE(cl, nullptr);
  ASSERT_EQ(cl->RowCount(), kRows);
  auto state = cl->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{ltype, STANDARD_VECTOR_SIZE};
    cl->Scan(state, result, take);
    result.Flatten();
    for (duckdb::idx_t k = 0; k < take; ++k) {
      EXPECT_EQ(result.GetValue(k).ToString(), make_row(pos + k).ToString())
        << "nested list row " << (pos + k);
    }
    pos += take;
  }
}

TEST_F(ColumnReaderTest, ListsWhoseElementsArriveInUnevenChunksReadBack) {
  constexpr uint64_t kRows = 3 * STANDARD_VECTOR_SIZE;
  constexpr irs::field_id kL = 21;
  const auto ltype = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);
  const auto make_row = [](uint64_t g) {
    std::vector<duckdb::Value> items;
    for (uint64_t j = 0; j <= g % 3; ++j) {
      items.push_back(duckdb::Value::BIGINT(static_cast<int64_t>(g * 4 + j)));
    }
    return duckdb::Value::LIST(duckdb::LogicalType::BIGINT, items);
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cw = w.OpenColumn(
      kL, ltype,
      {.row_group_size = kRows, .distinct = irs::DistinctStats::Exact});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector v{ltype, STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        v.SetValue(k, make_row(pos + k));
      }
      v.Flatten();
      cw.Append(v, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cl = r.Column(kL);
  ASSERT_NE(cl, nullptr);
  ASSERT_EQ(cl->RowCount(), kRows);
  auto state = cl->InitScan(r.Ctx());
  for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector result{ltype, STANDARD_VECTOR_SIZE};
    cl->Scan(state, result, STANDARD_VECTOR_SIZE);
    result.Flatten();
    for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
      EXPECT_EQ(result.GetValue(k).ToString(), make_row(pos + k).ToString())
        << "list row " << (pos + k);
    }
  }
}

TEST_F(ColumnReaderTest, ListsUnderANamedDeltaReadBackARowGroupOfEmptyLists) {
  constexpr uint64_t kRows = 3 * STANDARD_VECTOR_SIZE;
  constexpr irs::field_id kL = 21;
  for (const auto id :
       {duckdb::LogicalTypeId::BIGINT, duckdb::LogicalTypeId::DOUBLE}) {
    const duckdb::LogicalType child{id};
    SCOPED_TRACE(child.ToString());
    const auto ltype = duckdb::LogicalType::LIST(child);
    const auto make_row = [&](uint64_t g) {
      std::vector<duckdb::Value> items;
      if (g / STANDARD_VECTOR_SIZE != 1) {
        for (uint64_t j = 0; j <= g % 3; ++j) {
          items.push_back(duckdb::Value::BIGINT(static_cast<int64_t>(g * 4 + j))
                            .DefaultCastAs(child));
        }
      }
      return duckdb::Value::LIST(child, items);
    };
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    {
      irs::ColWriter w{dir.Tracker("seg")};
      auto& cw = w.OpenColumn(kL, ltype,
                              {.row_group_size = STANDARD_VECTOR_SIZE,
                               .compression = COMPRESSION_COL_DELTA});
      for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
        duckdb::Vector v{ltype, STANDARD_VECTOR_SIZE};
        for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
          v.SetValue(k, make_row(pos + k));
        }
        v.Flatten();
        cw.Append(v, STANDARD_VECTOR_SIZE);
      }
      w.Commit(0);
      dir.Seal("seg", *w.TakeReader());
    }
    irs::SegmentReader r = tests::OpenColReader(dir, "seg");
    const auto* cl = r.Column(kL);
    ASSERT_NE(cl, nullptr);
    ASSERT_EQ(cl->RowCount(), kRows);
    auto state = cl->InitScan(r.Ctx());
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector result{ltype, STANDARD_VECTOR_SIZE};
      cl->Scan(state, result, STANDARD_VECTOR_SIZE);
      result.Flatten();
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        EXPECT_EQ(result.GetValue(k).ToString(), make_row(pos + k).ToString())
          << "list row " << (pos + k);
      }
    }
  }
}

// Same nested-child-view path as SegmentRoundTripNestedList, but the inner
// collection is a fixed-size ARRAY (positional child) -- verifies SealArray's
// child slicing under sliced parent views.
TEST_F(ColumnReaderTest, SegmentRoundTripNestedArray) {
  constexpr uint64_t kRows = 5000;
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kDim = 2;
  constexpr irs::field_id kL = 22;
  const auto arr =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::BIGINT, kDim);
  const auto ltype = duckdb::LogicalType::LIST(arr);

  auto make_row = [&](uint64_t g) {
    std::vector<duckdb::Value> arrays;
    const uint64_t n = 1 + (g % 3);
    for (uint64_t i = 0; i < n; ++i) {
      std::vector<duckdb::Value> ints;
      for (uint64_t j = 0; j < kDim; ++j) {
        ints.push_back(duckdb::Value::BIGINT(
          static_cast<int64_t>(g * 100000 + i * 100 + j)));
      }
      arrays.push_back(duckdb::Value::ARRAY(duckdb::LogicalType::BIGINT, ints));
    }
    return duckdb::Value::LIST(arr, arrays);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwL = w.OpenColumn(kL, ltype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{ltype, STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < take; ++k) {
        v.SetValue(k, make_row(pos + k));
      }
      v.Flatten();
      cwL.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cl = r.Column(kL);
  ASSERT_NE(cl, nullptr);
  ASSERT_EQ(cl->RowCount(), kRows);
  auto state = cl->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{ltype, STANDARD_VECTOR_SIZE};
    cl->Scan(state, result, take);
    result.Flatten();
    for (duckdb::idx_t k = 0; k < take; ++k) {
      EXPECT_EQ(result.GetValue(k).ToString(), make_row(pos + k).ToString())
        << "nested array row " << (pos + k);
    }
    pos += take;
  }
}

TEST_F(ColumnReaderTest, ListGatherSparse) {
  constexpr uint64_t kRows = 600;
  constexpr uint32_t kRgSize = 128;
  constexpr irs::field_id kL = 15;
  const auto ltype = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);

  auto list_valid = [](uint64_t g) { return g % 8 != 0; };
  auto list_len = [](uint64_t g) { return (g % 4) + 1; };  // 1..4 (non-empty)
  auto elem_val = [](uint64_t g, uint64_t j) {
    return static_cast<int64_t>(g * 1000 + j);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("lseg")};
    auto& cwL = w.OpenColumn(kL, ltype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{ltype, STANDARD_VECTOR_SIZE};
      auto* le = duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(v);
      auto& lv = duckdb::FlatVector::ValidityMutable(v);
      lv.Reset(STANDARD_VECTOR_SIZE);
      uint64_t child_off = 0;
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        const uint64_t len = list_valid(g) ? list_len(g) : 0;
        le[k] = duckdb::list_entry_t{child_off, len};
        child_off += len;
        if (!list_valid(g)) {
          lv.SetInvalid(k);
        }
      }
      duckdb::ListVector::Reserve(v, child_off);
      auto& child = duckdb::ListVector::GetChildMutable(v);
      auto* cd = duckdb::FlatVector::GetDataMutable<int64_t>(child);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (list_valid(g)) {
          for (uint64_t j = 0; j < list_len(g); ++j) {
            cd[le[k].offset + j] = elem_val(g, j);
          }
        }
      }
      duckdb::ListVector::SetListSize(v, child_off);
      duckdb::FlatVector::SetSize(v, take);
      cwL.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("lseg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "lseg");
  const auto* cl = r.Column(kL);
  ASSERT_NE(cl, nullptr);
  ASSERT_EQ(cl->RowCount(), kRows);

  // Non-contiguous ascending ids spanning all four row-groups (rg_size 128),
  // with NULL lists (g % 8 == 0: rows 0, 256, 400) interleaved.
  Rows rows{{0, 1, 2, 130, 131, 256, 257, 258, 400, 599}};
  auto state = cl->InitScan(r.Ctx());
  duckdb::Vector result{ltype, STANDARD_VECTOR_SIZE};
  irs::column_internal::GatherRows(*cl, state, rows, result, /*out_offset=*/0);
  result.Flatten();
  const auto* le = duckdb::FlatVector::GetData<duckdb::list_entry_t>(result);
  const auto& lv = duckdb::FlatVector::Validity(result);
  const auto& child = duckdb::ListVector::GetChild(result);
  const auto* cd = duckdb::FlatVector::GetData<int64_t>(child);
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto g = rows[i];
    if (!list_valid(g)) {
      EXPECT_FALSE(lv.RowIsValid(i)) << "gathered list row " << g;
      continue;
    }
    ASSERT_TRUE(lv.RowIsValid(i)) << "gathered list row " << g;
    ASSERT_EQ(le[i].length, list_len(g)) << "gathered list row " << g;
    for (uint64_t j = 0; j < list_len(g); ++j) {
      EXPECT_EQ(cd[le[i].offset + j], elem_val(g, j))
        << "gathered list " << g << ":" << j;
    }
  }
}

TEST_F(ColumnReaderTest, PointReadsAfterASpreadVectorReturnTheirOwnLists) {
  constexpr irs::field_id kL = 16;
  constexpr uint64_t kLists = 4200;
  constexpr uint64_t kListLen = 128;
  constexpr uint64_t kAlternating = 2 * kLists;
  constexpr uint64_t kFirstRepeat = 600;
  constexpr uint64_t kRepeats = 4;
  constexpr uint64_t kRows = kAlternating + kRepeats;
  constexpr uint64_t kSpreadFirst = 6200;
  const auto ltype = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);
  auto list_of = [](uint64_t row) -> uint64_t {
    if (row >= kAlternating) {
      return kFirstRepeat + (row - kAlternating);
    }
    return row % 2 == 0 ? 0 : (row + 1) / 2;
  };
  auto elem_val = [](uint64_t list, uint64_t j) {
    return static_cast<int64_t>(list * 1000 + j);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("pseg")};
    auto& cw =
      w.OpenColumn(kL, ltype, {.row_group_size = static_cast<uint32_t>(kRows)});
    for (uint64_t pos = 0; pos < kRows;) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{ltype, STANDARD_VECTOR_SIZE};
      duckdb::ListVector::Reserve(v, take * kListLen);
      auto* le = duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(v);
      auto* cd = duckdb::FlatVector::GetDataMutable<int64_t>(
        duckdb::ListVector::GetChildMutable(v));
      for (duckdb::idx_t k = 0; k < take; ++k) {
        le[k] = duckdb::list_entry_t{k * kListLen, kListLen};
        for (uint64_t j = 0; j < kListLen; ++j) {
          cd[k * kListLen + j] = elem_val(list_of(pos + k), j);
        }
      }
      duckdb::ListVector::SetListSize(v, take * kListLen);
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("pseg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "pseg");
  const auto* col = r.Column(kL);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  ASSERT_EQ(col->Child()->RowCount(), (kLists + 1) * kListLen);

  auto state = col->InitScan(r.Ctx());
  uint64_t at = 0;
  auto read = [&](uint64_t first, duckdb::idx_t count) {
    col->Skip(state, first - at);
    duckdb::Vector result{ltype, STANDARD_VECTOR_SIZE};
    ASSERT_EQ(col->Scan(state, result, count), count);
    at = first + count;
    result.Flatten();
    const auto* le = duckdb::FlatVector::GetData<duckdb::list_entry_t>(result);
    const auto* cd = duckdb::FlatVector::GetData<int64_t>(
      duckdb::ListVector::GetChild(result));
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto row = first + i;
      ASSERT_EQ(le[i].length, kListLen) << "row " << row;
      for (uint64_t j = 0; j < kListLen; ++j) {
        ASSERT_EQ(cd[le[i].offset + j], elem_val(list_of(row), j))
          << "row " << row << " element " << j;
      }
    }
  };
  read(1, 2);
  read(kSpreadFirst, STANDARD_VECTOR_SIZE);
  read(kAlternating, kRepeats);
}

void CollectDoubleBits(const duckdb::Value& v, std::vector<uint64_t>& out) {
  if (v.IsNull()) {
    out.emplace_back(0x5a5a5a5a5a5a5a5aULL);
    return;
  }
  const auto id = v.type().id();
  if (id == duckdb::LogicalTypeId::DOUBLE) {
    out.emplace_back(std::bit_cast<uint64_t>(v.GetValue<double>()));
    return;
  }
  if (id == duckdb::LogicalTypeId::LIST || id == duckdb::LogicalTypeId::MAP) {
    for (const auto& c : duckdb::ListValue::GetChildren(v)) {
      CollectDoubleBits(c, out);
    }
    return;
  }
  if (id == duckdb::LogicalTypeId::STRUCT) {
    for (const auto& c : duckdb::StructValue::GetChildren(v)) {
      CollectDoubleBits(c, out);
    }
  }
}

void ExpectDoubleBitsRoundTrip(const duckdb::LogicalType& type,
                               const std::vector<duckdb::Value>& rows) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("zseg")};
    auto& cw = w.OpenColumn(60, type, {.row_group_size = 4096});
    duckdb::Vector vec{type, rows.size()};
    for (size_t i = 0; i < rows.size(); ++i) {
      vec.SetValue(i, rows[i]);
    }
    cw.Append(vec, rows.size());
    w.Commit(0);
    dir.Seal("zseg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "zseg");
  const auto* col = r.Column(60);
  ASSERT_NE(col, nullptr);
  const auto got = ScanValues(*col, r.Ctx());
  ASSERT_EQ(got.size(), rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    std::vector<uint64_t> want_bits;
    std::vector<uint64_t> got_bits;
    CollectDoubleBits(rows[i], want_bits);
    CollectDoubleBits(got[i], got_bits);
    EXPECT_EQ(want_bits, got_bits) << "row " << i;
  }
}

std::vector<double> SignedZerosAndNaNs() {
  return {0.0, -0.0, std::bit_cast<double>(0x7ff8000000000000ULL),
          std::bit_cast<double>(0x7ff8000000000001ULL),
          std::bit_cast<double>(0xfff8000000000000ULL)};
}

TEST_F(ColumnReaderTest, NestedListsKeepSignedZerosAndNaNPayloads) {
  const auto inner = duckdb::LogicalType::LIST(duckdb::LogicalType::DOUBLE);
  const auto type = duckdb::LogicalType::LIST(inner);
  std::vector<duckdb::Value> rows;
  for (const auto d : SignedZerosAndNaNs()) {
    rows.emplace_back(duckdb::Value::LIST(
      inner, {duckdb::Value::LIST(duckdb::LogicalType::DOUBLE,
                                  {duckdb::Value::DOUBLE(d)})}));
  }
  ExpectDoubleBitsRoundTrip(type, rows);
}

TEST_F(ColumnReaderTest, MapsWithListValuesKeepSignedZerosAndNaNPayloads) {
  const auto value_type =
    duckdb::LogicalType::LIST(duckdb::LogicalType::DOUBLE);
  const auto type =
    duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR, value_type);
  std::vector<duckdb::Value> rows;
  for (const auto d : SignedZerosAndNaNs()) {
    rows.emplace_back(duckdb::Value::MAP(
      duckdb::LogicalType::VARCHAR, value_type, {duckdb::Value{"k"}},
      {duckdb::Value::LIST(duckdb::LogicalType::DOUBLE,
                           {duckdb::Value::DOUBLE(d)})}));
  }
  ExpectDoubleBitsRoundTrip(type, rows);
}

TEST_F(ColumnReaderTest, ListDictionariesKeepTheirValuesAcrossAppends) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  constexpr duckdb::idx_t kLists = 64;
  constexpr duckdb::idx_t kRows = 1500;
  const auto list_of = [](uint64_t generation, duckdb::idx_t i) {
    return duckdb::Value::LIST(duckdb::LogicalType::VARCHAR,
                               {duckdb::Value{"g" + std::to_string(generation) +
                                              "-" + std::to_string(i % 8)},
                                duckdb::Value{"x"}});
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  for (const bool reusable : {false, true}) {
    SCOPED_TRACE(reusable ? "reusable dictionaries" : "refilled vector");
    const std::string segment = reusable ? "reused" : "refilled";
    std::vector<duckdb::Value> expected;
    {
      irs::ColWriter w{dir.Tracker(segment)};
      auto& cw = w.OpenColumn(51, type, {.row_group_size = 8192});
      const duckdb::VectorCache cache{duckdb::Allocator::DefaultAllocator(),
                                      type};
      duckdb::Vector lists{cache};
      std::shared_ptr<duckdb::DictionaryEntry> dictionary;
      duckdb::SelectionVector sel{kRows};
      for (uint64_t round = 0; round != 6; ++round) {
        const uint64_t generation = reusable ? round / 2 : round;
        if (!reusable) {
          lists.ResetFromCache(cache);
          for (duckdb::idx_t i = 0; i != kLists; ++i) {
            lists.SetValue(i, list_of(generation, i));
          }
          duckdb::FlatVector::SetSize(lists, kLists);
        } else if (round % 2 == 0) {
          dictionary =
            duckdb::DictionaryVector::CreateReusableDictionary(type, kLists);
          for (duckdb::idx_t i = 0; i != kLists; ++i) {
            dictionary->data.SetValue(i, list_of(generation, i));
          }
        }
        for (duckdb::idx_t k = 0; k != kRows; ++k) {
          const auto i = (k * 7 + round) % kLists;
          sel.set_index(k, i);
          expected.emplace_back(list_of(generation, i));
        }
        duckdb::Vector selected{type};
        if (reusable) {
          selected.Dictionary(dictionary, sel, kRows);
        } else {
          selected.Slice(lists, sel, kRows);
        }
        cw.Append(selected, kRows);
      }
      w.Commit(0);
      dir.Seal(segment, *w.TakeReader());
    }
    irs::SegmentReader r = tests::OpenColReader(dir, segment);
    const auto* col = r.Column(51);
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->RowCount(), expected.size());
    EXPECT_LT(col->Child()->RowCount() * 10, ElementCount(expected));
    ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
  }
}

template<typename T, typename F>
void ExpectEqualListsShareACode(const duckdb::LogicalType& element_type,
                                F&& value_of) {
  constexpr duckdb::idx_t kLists = 8;
  constexpr duckdb::idx_t kShortest = 60;
  constexpr duckdb::idx_t kRows = 64;
  constexpr duckdb::idx_t kElements =
    kRows * kShortest + kRows / kLists * (kLists * (kLists - 1) / 2);
  enum class Form : uint8_t {
    Flat,
    Selected,
    Nullable,
  };
  const auto type = duckdb::LogicalType::LIST(element_type);
  irs::ListIngest ingest{type, /*borrow=*/false};
  const auto add = [&](Form form) {
    const bool reversed = form == Form::Selected;
    const duckdb::idx_t rows = kRows + (form == Form::Nullable);
    duckdb::Vector lists{type, STANDARD_VECTOR_SIZE};
    duckdb::ListVector::Reserve(lists, kElements + 1);
    auto* entries =
      duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(lists);
    auto& child = duckdb::ListVector::GetChildMutable(lists);
    auto* values = duckdb::FlatVector::GetDataMutable<T>(child);
    duckdb::idx_t element = 0;
    for (duckdb::idx_t row = 0; row < kRows; ++row) {
      const auto list = row % kLists;
      const auto length = kShortest + list;
      entries[row] = duckdb::list_entry_t{element, length};
      for (duckdb::idx_t j = 0; j < length; ++j, ++element) {
        values[reversed ? kElements - 1 - element : element] =
          value_of(child, list, j);
      }
    }
    ASSERT_EQ(element, kElements);
    if (form == Form::Nullable) {
      entries[kRows] = duckdb::list_entry_t{kElements, 1};
      values[kElements] = T{};
      auto& validity = duckdb::FlatVector::ValidityMutable(child);
      validity.Reset(kElements + 1);
      validity.SetInvalid(kElements);
      ++element;
    }
    duckdb::ListVector::SetListSize(lists, element);
    duckdb::FlatVector::SetSize(lists, rows);
    if (reversed) {
      duckdb::SelectionVector backwards{kElements};
      for (duckdb::idx_t i = 0; i < kElements; ++i) {
        backwards.set_index(i, kElements - 1 - i);
      }
      child.Slice(backwards, kElements);
    }
    ingest.Add(lists, 0, rows);
  };
  add(Form::Flat);
  add(Form::Selected);
  add(Form::Nullable);
  const auto parts = ingest.Take();
  ASSERT_EQ(parts.codes.size(), 3 * kRows + 1);
  EXPECT_EQ(parts.distinct, kLists + 1);
  for (duckdb::idx_t row = 0; row < 3 * kRows; ++row) {
    ASSERT_EQ(parts.codes[row], row % kRows % kLists) << "row " << row;
  }
  EXPECT_EQ(parts.codes.back(), kLists);
  EXPECT_EQ(parts.elem_count,
            kLists * kShortest + kLists * (kLists - 1) / 2 + 1);
}

TEST_F(ColumnReaderTest, EqualListsShareACodeInEveryElementVectorForm) {
  ExpectEqualListsShareACode<int64_t>(
    duckdb::LogicalType::BIGINT,
    [](duckdb::Vector&, uint64_t list, uint64_t element) {
      return static_cast<int64_t>(list * 1000 + element);
    });
}

TEST_F(ColumnReaderTest, EqualTextListsShareACodeInEveryElementVectorForm) {
  ExpectEqualListsShareACode<duckdb::string_t>(
    duckdb::LogicalType::VARCHAR,
    [](duckdb::Vector& texts, uint64_t list, uint64_t element) {
      const std::string text =
        absl::StrCat(element % 2 == 0 ? "" : "a text kept outside of its row ",
                     list, "-", element);
      return duckdb::StringVector::AddString(texts, text);
    });
}

TEST_F(ColumnReaderTest, ListsAddedTogetherGetTheCodesOfListsAddedOneByOne) {
  constexpr duckdb::idx_t kRows = STANDARD_VECTOR_SIZE;
  constexpr std::array<duckdb::idx_t, 6> kLengths{
    0, 1, 1, 2, 7, STANDARD_VECTOR_SIZE + 1};
  constexpr size_t kLongList = kLengths.size() - 1;
  constexpr size_t kNullList = kLengths.size();
  constexpr std::array<size_t, 7> kRuns{1, 2, 3, 100, 511, 512, 513};
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);
  const auto first_of = [](size_t list) {
    return static_cast<int64_t>(list * 10'000);
  };

  duckdb::Vector lists{type, 2 * kLengths.size() + 1};
  auto* entries =
    duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(lists);
  duckdb::idx_t elements = 0;
  for (size_t i = 0; i < 2 * kLengths.size(); ++i) {
    const auto list = i % kLengths.size();
    const auto length = kLengths[list];
    duckdb::ListVector::Reserve(lists, elements + length);
    auto* values = duckdb::FlatVector::GetDataMutable<int64_t>(
      duckdb::ListVector::GetChildMutable(lists));
    std::iota(values + elements, values + elements + length, first_of(list));
    entries[i] = duckdb::list_entry_t{elements, length};
    elements += length;
    duckdb::ListVector::SetListSize(lists, elements);
  }
  duckdb::FlatVector::SetNull(lists, 2 * kLengths.size(), true);
  duckdb::FlatVector::SetSize(lists, 2 * kLengths.size() + 1);

  for (uint32_t seed = 0; seed < 40; ++seed) {
    const bool flat = seed % 2 == 0;
    SCOPED_TRACE(seed);
    std::mt19937_64 rng{seed};
    const auto pick = [&](size_t n) { return static_cast<size_t>(rng() % n); };
    irs::ListIngest together{type, /*borrow=*/false};
    irs::ListIngest one_by_one{type, /*borrow=*/false};
    std::vector<size_t> rows;
    for (size_t round = 1; round <= 3; ++round) {
      while (rows.size() < round * kRows) {
        const auto kind = pick(3);
        const auto list = pick(kLongList);
        const auto run = std::min<size_t>(kRuns[pick(kRuns.size())],
                                          round * kRows - rows.size());
        for (size_t i = 0; i < run; ++i) {
          rows.push_back(kind == 0   ? kNullList
                         : kind == 1 ? list
                                     : (list + i) % kLongList);
        }
      }
      if (pick(2) == 0) {
        rows[(round - 1) * kRows + pick(kRows)] = kLongList;
      }
      duckdb::SelectionVector sel{kRows};
      for (duckdb::idx_t i = 0; i < kRows; ++i) {
        const auto list = rows[(round - 1) * kRows + i];
        sel.set_index(i, list == kNullList ? 2 * kLengths.size()
                                           : list + i % 2 * kLengths.size());
      }
      duckdb::Vector selected{type};
      selected.Slice(lists, sel, kRows);
      if (flat) {
        selected.Flatten();
      }
      together.Add(selected, 0, kRows);
      for (duckdb::idx_t i = 0; i < kRows; ++i) {
        one_by_one.Add(selected, i, 1);
      }
    }

    const auto parts = together.Take();
    const auto expected = one_by_one.Take();
    EXPECT_EQ(parts.codes, expected.codes);
    EXPECT_EQ(parts.ends, expected.ends);
    EXPECT_EQ(parts.distinct, expected.distinct);
    EXPECT_EQ(parts.next_code, expected.next_code);
    EXPECT_EQ(parts.running, expected.running);

    std::vector<int64_t> values;
    for (const auto& chunk : parts.elems) {
      for (duckdb::idx_t i = 0; i < chunk.count; ++i) {
        values.push_back(chunk.data.GetValue(i).GetValue<int64_t>());
      }
    }
    ASSERT_EQ(values.size(), parts.elem_count);
    ASSERT_EQ(parts.codes.size(), rows.size());
    for (size_t row = 0; row < rows.size(); ++row) {
      if (rows[row] == kNullList) {
        continue;
      }
      const auto code = parts.codes[row];
      const auto begin = code == 0 ? 0 : parts.ends[code - 1];
      ASSERT_EQ(parts.ends[code] - begin, kLengths[rows[row]]) << row;
      if (parts.ends[code] != begin) {
        ASSERT_EQ(values[begin], first_of(rows[row])) << row;
      }
    }
  }
}

void OpenWithCorruptedFooter(const char* error, auto corrupt) {
  constexpr irs::field_id kId = 1;
  constexpr duckdb::idx_t kRows = 100;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("fseg")};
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

void FetchWithCorruptedFooter(const duckdb::LogicalType& type,
                              duckdb::CompressionType codec,
                              std::string_view error, uint64_t row,
                              auto corrupt) {
  constexpr irs::field_id kId = 1;
  constexpr irs::field_id kPad = 2;
  constexpr duckdb::idx_t kRows = STANDARD_VECTOR_SIZE;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("cseg")};
    auto& cw = w.OpenColumn(kId, type, {.compression = codec});
    duckdb::Vector v{type, STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i < kRows; ++i) {
      v.SetValue(i, duckdb::Value::BIGINT(static_cast<int64_t>(i % 1000))
                      .DefaultCastAs(type));
    }
    duckdb::FlatVector::SetSize(v, kRows);
    cw.Append(v, kRows);
    cw.Finish();
    auto& pad = w.OpenColumn(kPad, duckdb::LogicalType::BIGINT,
                             {.compression = COMPRESSION_UNCOMPRESSED});
    for (int64_t chunk = 0; chunk < 64; ++chunk) {
      duckdb::Vector p{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(p);
      for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
        data[i] = static_cast<int64_t>((chunk * STANDARD_VECTOR_SIZE + i) *
                                       0x9E3779B97F4A7C15ULL);
      }
      duckdb::FlatVector::SetSize(p, STANDARD_VECTOR_SIZE);
      pad.Append(p, STANDARD_VECTOR_SIZE);
    }
    w.Commit(kRows);
    dir.Seal("cseg", *w.TakeReader());
  }
  auto metas = dir.ReadMeta("cseg").columns;
  ASSERT_EQ(metas.size(), 2);
  ASSERT_EQ(metas.front().id, kId);
  ASSERT_EQ(
    duckdb::CompressionTypeToString(metas.front().data.front().codec->type),
    duckdb::CompressionTypeToString(codec));
  corrupt(metas.front());
  dir.Seal("cseg", irs::SegmentMeta{.columns = std::move(metas)});
  irs::SegmentReader r = tests::OpenColReader(dir, "cseg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  try {
    irs::ColumnReader::PointReader cursor{r, *col};
    duckdb::Vector out{type, 1};
    cursor.FetchRow(row, out, 0);
    ADD_FAILURE() << "the point read accepted a corrupted footer";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.Code(), ERRCODE_INDEX_CORRUPTED) << e.what();
    EXPECT_EQ(e.Message(), error);
  }
}

TEST_F(ColumnReaderTest, FooterBlocksWithoutBytesAreIndexCorruption) {
  FetchWithCorruptedFooter(
    duckdb::LogicalType::BIGINT, COMPRESSION_BITPACKING,
    "Corrupted BitPacking segment: segment has no bytes", 10,
    [](irs::ColumnMeta& meta) { meta.data.front().byte_size = 0; });
}

TEST_F(ColumnReaderTest, FooterRowCountsBeyondUncompressedBlocks) {
  constexpr uint64_t kCount = (uint64_t{1} << 61) + 512;
  FetchWithCorruptedFooter(
    duckdb::LogicalType::BIGINT, COMPRESSION_UNCOMPRESSED,
    "Corrupted uncompressed segment: rows exceed the segment size", 100000,
    [&](irs::ColumnMeta& meta) {
      meta.data.front().tuple_count = kCount;
      meta.validity.front().tuple_count = kCount;
    });
}

TEST_F(ColumnReaderTest, FooterRowCountsBeyondAlpBlocks) {
  constexpr uint64_t kCount = std::numeric_limits<uint64_t>::max();
  FetchWithCorruptedFooter(
    duckdb::LogicalType::DOUBLE, COMPRESSION_ALP,
    "Corrupted ALP segment: metadata offset table exceeds the segment",
    10'000'000, [&](irs::ColumnMeta& meta) {
      meta.data.front().tuple_count = kCount;
      meta.validity.front().tuple_count = kCount;
    });
}

TEST_F(ColumnReaderTest, FooterRowCountsBeyondAlpRdBlocks) {
  constexpr uint64_t kCount = std::numeric_limits<uint64_t>::max();
  FetchWithCorruptedFooter(
    duckdb::LogicalType::DOUBLE, COMPRESSION_ALPRD,
    "Corrupted ALPRD segment: metadata offset table exceeds the segment",
    10'000'000, [&](irs::ColumnMeta& meta) {
      meta.data.front().tuple_count = kCount;
      meta.validity.front().tuple_count = kCount;
    });
}

TEST_F(ColumnReaderTest, FooterBlocksOutsideTheFileAreRefusedAsCorrupted) {
  constexpr auto kError = "column data on column id 1 out of range";
  OpenWithCorruptedFooter(kError, [](irs::ColumnMeta& meta) {
    auto& block = meta.data.front();
    block.file_offset =
      std::numeric_limits<uint64_t>::max() - block.byte_size + 1;
  });
  OpenWithCorruptedFooter(kError, [](irs::ColumnMeta& meta) {
    meta.data.front().byte_size = std::numeric_limits<uint64_t>::max();
  });
  OpenWithCorruptedFooter(kError, [](irs::ColumnMeta& meta) {
    meta.data.front().shared_offset = std::numeric_limits<uint64_t>::max();
  });
}

void WriteNormRegion(duckdb::BinarySerializer& s,
                     const irs::NormRegionMeta& r) {
  s.WriteProperty(0, "rows", r.stats.rows);
  s.WriteProperty(1, "sum", r.stats.sum);
  s.WriteProperty(2, "non_zero", r.stats.non_zero);
  s.WriteProperty(3, "wide8", r.stats.wide8);
  s.WriteProperty(4, "wide16", r.stats.wide16);
  s.WriteProperty(5, "min", r.stats.min);
  s.WriteProperty(6, "max", r.stats.max);
  s.WriteProperty(7, "bits", r.bits);
  if (r.bits == 0) {
    s.WriteProperty(8, "value", r.value);
    return;
  }
  s.WriteProperty(9, "file_offset", r.file_offset);
  s.WritePropertyWithDefault<uint32_t>(10, "exceptions", r.exceptions, 0);
  if (r.exceptions != 0) {
    s.WriteProperty(11, "overflow", r.overflow);
    s.WriteProperty(12, "shift", r.shift);
    s.WriteProperty(13, "exception_bytes", r.exception_bytes);
    s.WriteProperty(14, "table_offset", r.table_offset);
  }
}

void OpenWithFooter(std::string_view error,
                    const std::vector<irs::NormColumnSpec>& norms,
                    const std::vector<uint64_t>& starts) {
  constexpr size_t kData = 8192;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const std::string data(kData, '\0');
  auto& tracker = dir.Tracker("nseg");
  {
    auto out = dir.Create(irs::FileName("nseg", irs::kColFile));
    out->WriteData(reinterpret_cast<const irs::byte_type*>(data.data()),
                   data.size());
    tracker.Add(irs::kColFile);
    tracker.Closed(irs::kColFile, out->Position(), {});
    out->Close();
  }
  {
    auto out = dir.Create(irs::FileName("nseg", irs::kNormExt));
    out->WriteData(reinterpret_cast<const irs::byte_type*>(data.data()),
                   data.size());
    tracker.Add(irs::kNrmFile);
    tracker.Closed(irs::kNrmFile, out->Position(), {});
    out->Close();
  }
  dir.Seal("nseg", [&](duckdb::BinarySerializer& meta) {
    meta.WriteOptionalList(
      irs::kSegRowGroupStarts, "row_group_starts", starts.size(),
      [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
        list.WriteElement(starts[i]);
      });
    meta.WriteOptionalList(
      irs::kSegNorms, "norms", norms.size(),
      [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
        list.WriteObject([&](duckdb::BinarySerializer& obj) {
          obj.WriteProperty(0, "id", static_cast<uint64_t>(norms[i].id));
          obj.WriteList(
            1, "regions", norms[i].meta.regions.size(),
            [&](duckdb::BinarySerializer::List& regions, duckdb::idx_t k) {
              regions.WriteObject([&](duckdb::BinarySerializer& region) {
                WriteNormRegion(region, norms[i].meta.regions[k]);
              });
            });
        });
      });
  });
  if (error.empty()) {
    tests::OpenColReader(dir, "nseg");
    const auto index = dir.OpenIndex("nseg");
    for (const auto& norm : norms) {
      EXPECT_NE(index->Norms().Column(norm.id), nullptr);
    }
    return;
  }
  try {
    tests::OpenColReader(dir, "nseg");
    dir.OpenIndex("nseg");
    ADD_FAILURE() << "a footer with " << error << " was accepted";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.Code(), ERRCODE_INDEX_CORRUPTED);
    EXPECT_NE(std::string_view{e.Message()}.find(error), std::string_view::npos)
      << e.Message();
  }
}

TEST_F(ColumnReaderTest, FooterNormsAndRowGroupStartsOutOfShapeAreCorrupted) {
  constexpr irs::field_id kId = 7;
  const auto region = [](uint8_t bits) {
    irs::NormRegionMeta r;
    r.stats.rows = 100;
    r.stats.min = 1;
    r.stats.max = bits == 0 ? 1 : 200;
    r.bits = bits;
    r.value = 1;
    return r;
  };
  const auto excepted = [&](uint8_t exception_bytes) {
    auto r = region(8);
    r.exceptions = 1;
    r.exception_bytes = exception_bytes;
    r.table_offset = 1024;
    return r;
  };
  const auto norm = [&](std::vector<irs::NormRegionMeta> regions) {
    irs::NormColumnSpec spec{.id = kId};
    for (const auto& r : regions) {
      spec.meta.row_count += r.stats.rows;
    }
    spec.meta.regions = std::move(regions);
    return std::vector<irs::NormColumnSpec>{std::move(spec)};
  };
  for (const uint8_t bits : {0, 8, 16, 32}) {
    SCOPED_TRACE(static_cast<int>(bits));
    OpenWithFooter("", norm({region(bits)}), {0, 100});
  }
  for (const uint8_t bytes : {2, 4}) {
    OpenWithFooter("", norm({excepted(bytes)}), {});
  }
  constexpr std::string_view kRegion = "norm region on field id 7 is corrupt";
  auto r = region(8);
  r.stats.rows = 0;
  OpenWithFooter(kRegion, norm({r}), {});
  r = region(8);
  r.stats.rows = uint64_t{irs::doc_limits::kMaxDocs} + 1;
  OpenWithFooter(kRegion, norm({r}), {});
  r = region(8);
  r.stats.min = 300;
  OpenWithFooter(kRegion, norm({r}), {});
  OpenWithFooter(kRegion, norm({region(1)}), {});
  r = region(8);
  r.file_offset = 8190;
  OpenWithFooter("norm data on field id 7 out of range", norm({r}), {});
  constexpr std::string_view kExceptions =
    "norm exceptions on field id 7 are corrupt";
  r = excepted(2);
  r.bits = 32;
  OpenWithFooter(kExceptions, norm({r}), {});
  r = excepted(2);
  r.exceptions = 101;
  OpenWithFooter(kExceptions, norm({r}), {});
  r = excepted(2);
  r.overflow = 2;
  OpenWithFooter(kExceptions, norm({r}), {});
  r = excepted(2);
  r.shift = irs::kNormMaxShift + 1;
  OpenWithFooter(kExceptions, norm({r}), {});
  OpenWithFooter(kExceptions, norm({excepted(3)}), {});
  r = excepted(2);
  r.table_offset = 8190;
  OpenWithFooter("norm exceptions on field id 7 out of range", norm({r}), {});
  OpenWithFooter("norms of field id 7 hold 0 rows across 0 regions", norm({}),
                 {});
  r = region(0);
  r.stats.rows = irs::doc_limits::kMaxDocs;
  OpenWithFooter("norms of field id 7 hold", norm({r, r}), {});
  constexpr std::string_view kStarts =
    "row group starts are not increasing from 0";
  OpenWithFooter(kStarts, norm({region(0)}), {1});
  OpenWithFooter(kStarts, norm({region(0)}), {0, 0});
  auto twice = norm({region(0)});
  twice.push_back(twice.front());
  OpenWithFooter("duplicate norms of field id 7", twice, {});
}

// Per-column distinct statistics: built from the rows at seal time, persisted
// in the footer, recovered + queryable on read.
TEST_F(ColumnReaderTest, DistinctStatistics) {
  constexpr uint64_t kRows = 20000;
  constexpr uint64_t kDistinct = 1000;  // values cycle 0..999
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kExact = 40;
  constexpr irs::field_id kSampled = 41;
  constexpr irs::field_id kNone = 42;

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& exact = w.OpenColumn(kExact, duckdb::LogicalType::BIGINT,
                               {.skip_validity = true,
                                .row_group_size = kRgSize,
                                .distinct = irs::DistinctStats::Exact});
    auto& sampled = w.OpenColumn(kSampled, duckdb::LogicalType::BIGINT,
                                 {.skip_validity = true,
                                  .row_group_size = kRgSize,
                                  .distinct = irs::DistinctStats::Sampled});
    auto& none =
      w.OpenColumn(kNone, duckdb::LogicalType::BIGINT,
                   {.skip_validity = true, .row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<int64_t>(v);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        d[k] = static_cast<int64_t>((pos + k) % kDistinct);
      }
      duckdb::FlatVector::SetSize(v, take);
      exact.Append(v, take);
      sampled.Append(v, take);
      none.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  ASSERT_NE(r.Column(kNone), nullptr);
  EXPECT_EQ(r.Column(kNone)->Distinct(), nullptr);
  // A generous band checks the statistics are built, persisted and recovered
  // as a real distinct counter, not the sketch's precision: no dedup gives
  // ~kRows, an empty or unserialized sketch ~0.
  const auto in_band = [](uint64_t estimate) {
    return estimate >= kDistinct / 2 && estimate <= kDistinct * 2;
  };
  ASSERT_NE(r.Column(kExact), nullptr);
  const auto* exact = r.Column(kExact)->Distinct();
  ASSERT_NE(exact, nullptr);
  EXPECT_EQ(exact->total_count.load(), kRows);
  EXPECT_EQ(exact->sample_count.load(), kRows);
  EXPECT_TRUE(in_band(exact->GetCount())) << exact->GetCount();
  ASSERT_NE(r.Column(kSampled), nullptr);
  const auto* sampled = r.Column(kSampled)->Distinct();
  ASSERT_NE(sampled, nullptr);
  EXPECT_EQ(sampled->total_count.load(), kRows);
  EXPECT_GT(sampled->sample_count.load(), 0);
  EXPECT_LT(sampled->sample_count.load(), kRows);
  EXPECT_TRUE(in_band(sampled->GetCount())) << sampled->GetCount();
}

// Norm column: per-doc uint32 FTS norm, bit-packed per row group, with sparse
// docs (gaps zero-padded to target_row), across multiple row groups.
TEST_F(ColumnReaderTest, NormColumnRoundTrip) {
  constexpr uint64_t kDocs = 5000;
  constexpr uint32_t kRgSize = 1024;
  constexpr irs::field_id kN = 50;

  auto has_norm = [](uint64_t d) { return d % 3 == 0; };
  auto norm_val = [](uint64_t d) { return static_cast<uint32_t>(d * 13 + 1); };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{dir.Tracker("seg")};
  auto& nw = w.Open(kN, kRgSize);
  for (uint64_t d = 0; d < kDocs; ++d) {
    if (has_norm(d)) {
      nw.Append(d, norm_val(d));
    }
  }

  const auto index = dir.CommitNorms("seg", w.Commit(kDocs));
  const auto* nr = index->Norms().Column(kN);
  ASSERT_NE(nr, nullptr);
  ASSERT_EQ(nr->RowCount(), kDocs);
  const auto reader = irs::MakePersistedNormReader(*nr);
  for (uint64_t d = 0; d < kDocs; ++d) {
    const auto expected = has_norm(d) ? norm_val(d) : 0u;
    EXPECT_EQ(reader->Get(d), expected) << "doc " << d;
  }
}

TEST_F(ColumnReaderTest, NormReaderHintsTheNormsOfADenseSpanOnce) {
  constexpr uint64_t kDocs = 60000;
  constexpr uint32_t kRgSize = 65536;
  constexpr irs::field_id kN = 50;
  const auto norm_val = [](uint64_t d) {
    return static_cast<uint32_t>(d + 300);
  };
  const auto doc = [](uint64_t d) -> irs::doc_id_t { return d; };

  tests::IndexDir mem{TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{mem.Tracker("seg")};
  auto& nw = w.Open(kN, kRgSize);
  for (uint64_t d = 0; d < kDocs; ++d) {
    nw.Append(d, norm_val(d));
  }
  mem.CommitNorms("seg", w.Commit(kDocs));

  ScriptedFileSystem fs{mem.Fs()};
  const auto opened = OpenNorms(fs, mem, "seg");
  const auto& index = *opened;
  ASSERT_NE(fs.mapped, nullptr);
  const auto* nr = index.Norms().Column(kN);
  ASSERT_NE(nr, nullptr);
  ASSERT_TRUE(nr->Paged());
  ASSERT_NO_FATAL_FAILURE(fs.mapped->KeepUntil(0));
  duckdb::PageResidency::Invalidate();
  auto& prefetched = fs.mapped->prefetched;
  prefetched.clear();
  const auto reader = irs::MakePersistedNormReader(*nr);

  reader->Hint(doc(30000), doc(30127));
  EXPECT_EQ(prefetched.size(), 1);
  prefetched.clear();
  reader->Hint(doc(30000), doc(30127));
  EXPECT_TRUE(prefetched.empty());
  reader->Hint(doc(1000), doc(41000));
  EXPECT_TRUE(prefetched.empty());
  for (uint64_t d = 30000; d != 30128; ++d) {
    EXPECT_EQ(reader->Get(doc(d)), norm_val(d)) << "doc " << d;
  }
}

TEST_F(ColumnReaderTest, ANormReaderOfSeveralRegionsHintsInItsRegionOnly) {
  constexpr uint64_t kDocs = 60000;
  constexpr uint32_t kRgSize = 16384;
  constexpr irs::field_id kN = 50;
  const auto norm_val = [](uint64_t d) {
    return static_cast<uint32_t>(d + 300);
  };
  const auto doc = [](uint64_t d) -> irs::doc_id_t { return d; };

  tests::IndexDir mem{TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{mem.Tracker("seg")};
  auto& nw = w.Open(kN, kRgSize);
  for (uint64_t d = 0; d < kDocs; ++d) {
    nw.Append(d, norm_val(d));
  }
  mem.CommitNorms("seg", w.Commit(kDocs));

  ScriptedFileSystem fs{mem.Fs()};
  const auto opened = OpenNorms(fs, mem, "seg");
  const auto& index = *opened;
  ASSERT_NE(fs.mapped, nullptr);
  const auto* nr = index.Norms().Column(kN);
  ASSERT_NE(nr, nullptr);
  ASSERT_TRUE(nr->Paged());
  ASSERT_GT(nr->RegionCount(), 1);
  ASSERT_NO_FATAL_FAILURE(fs.mapped->KeepUntil(0));
  duckdb::PageResidency::Invalidate();
  auto& prefetched = fs.mapped->prefetched;
  prefetched.clear();
  const auto reader = irs::MakePersistedNormReader(*nr);

  reader->Hint(doc(30000), doc(30127));
  EXPECT_TRUE(prefetched.empty());
  reader->Hint(doc(1000), doc(1127));
  EXPECT_EQ(prefetched.size(), 1);
  for (uint64_t d = 1000; d != 1128; ++d) {
    EXPECT_EQ(reader->Get(doc(d)), norm_val(d)) << "doc " << d;
  }
  EXPECT_EQ(reader->Get(doc(30000)), norm_val(30000));
  prefetched.clear();
  reader->Hint(doc(1000), doc(1127));
  EXPECT_TRUE(prefetched.empty());
}

TEST_F(ColumnReaderTest, HintsToANormReaderOfAnUnpagedColumnChangeNothing) {
  constexpr uint64_t kDocs = 60000;
  constexpr irs::field_id kN = 50;
  const auto norm_val = [](uint64_t d) {
    return static_cast<uint32_t>(d + 300);
  };
  const auto doc = [](uint64_t d) -> irs::doc_id_t { return d; };

  for (const uint32_t row_group_size : {65536U, 16384U}) {
    tests::IndexDir mem{TestEnv::MemoryRoot()};
    irs::SegmentNormsWriter w{mem.Tracker("seg")};
    auto& nw = w.Open(kN, row_group_size);
    for (uint64_t d = 0; d < kDocs; ++d) {
      nw.Append(d, norm_val(d));
    }
    const auto index = mem.CommitNorms("seg", w.Commit(kDocs));
    const auto* nr = index->Norms().Column(kN);
    ASSERT_NE(nr, nullptr);
    ASSERT_FALSE(nr->Paged());
    const auto reader = irs::MakePersistedNormReader(*nr);
    reader->Hint(doc(1000), doc(1127));
    reader->Hint(doc(30000), doc(30127));
    for (uint64_t d = 1000; d != 1128; ++d) {
      EXPECT_EQ(reader->Get(doc(d)), norm_val(d)) << "doc " << d;
    }
  }
}

TEST_F(ColumnReaderTest, ANormReaderOfOneNormForEveryDocHintsNothing) {
  constexpr uint64_t kDocs = 60000;
  constexpr uint32_t kRgSize = 65536;
  constexpr irs::field_id kN = 50;
  constexpr irs::field_id kVarying = 51;
  constexpr uint32_t kNorm = 7;
  const auto doc = [](uint64_t d) -> irs::doc_id_t { return d; };

  tests::IndexDir mem{TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{mem.Tracker("seg")};
  auto& nw = w.Open(kN, kRgSize);
  auto& varying = w.Open(kVarying, kRgSize);
  for (uint64_t d = 0; d < kDocs; ++d) {
    nw.Append(d, kNorm);
    varying.Append(d, static_cast<uint32_t>(d + 300));
  }
  mem.CommitNorms("seg", w.Commit(kDocs));

  ScriptedFileSystem fs{mem.Fs()};
  const auto opened = OpenNorms(fs, mem, "seg");
  const auto& index = *opened;
  ASSERT_NE(fs.mapped, nullptr);
  const auto* nr = index.Norms().Column(kN);
  ASSERT_NE(nr, nullptr);
  ASSERT_TRUE(nr->Paged());
  ASSERT_NO_FATAL_FAILURE(fs.mapped->KeepUntil(0));
  duckdb::PageResidency::Invalidate();
  auto& prefetched = fs.mapped->prefetched;
  prefetched.clear();
  const auto reader = irs::MakePersistedNormReader(*nr);

  reader->Hint(doc(30000), doc(30127));
  EXPECT_TRUE(prefetched.empty());
  for (uint64_t d = 30000; d != 30128; ++d) {
    EXPECT_EQ(reader->Get(doc(d)), kNorm) << "doc " << d;
  }
}

TEST_F(ColumnReaderTest,
       ANormHintWhoseEpochEndedWhileItReadLeavesItsPagesUnknown) {
  constexpr uint64_t kDocs = 60000;
  constexpr uint32_t kRgSize = 65536;
  constexpr irs::field_id kN = 50;
  const auto norm_val = [](uint64_t d) {
    return static_cast<uint32_t>(d + 300);
  };
  const auto doc = [](uint64_t d) -> irs::doc_id_t { return d; };

  tests::IndexDir mem{TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{mem.Tracker("seg")};
  auto& nw = w.Open(kN, kRgSize);
  for (uint64_t d = 0; d < kDocs; ++d) {
    nw.Append(d, norm_val(d));
  }
  mem.CommitNorms("seg", w.Commit(kDocs));

  ScriptedFileSystem fs{mem.Fs()};
  const auto opened = OpenNorms(fs, mem, "seg");
  const auto& index = *opened;
  ASSERT_NE(fs.mapped, nullptr);
  const auto* nr = index.Norms().Column(kN);
  ASSERT_NE(nr, nullptr);
  ASSERT_TRUE(nr->Paged());
  ASSERT_NO_FATAL_FAILURE(fs.mapped->KeepUntil(0));
  duckdb::PageResidency::Invalidate();
  auto& prefetched = fs.mapped->prefetched;
  prefetched.clear();
  const auto reader = irs::MakePersistedNormReader(*nr);

  fs.mapped->on_prefetch = [&] {
    duckdb::PageResidency::Invalidate();
    EXPECT_TRUE(nr->Residency().Adopt(duckdb::PageResidency::Epoch()));
  };
  reader->Hint(doc(30000), doc(30127));
  EXPECT_EQ(prefetched.size(), 1);
  fs.mapped->on_prefetch = nullptr;
  prefetched.clear();
  reader->Hint(doc(30000), doc(30127));
  EXPECT_EQ(prefetched.size(), 1);
  for (uint64_t d = 30000; d != 30128; ++d) {
    EXPECT_EQ(reader->Get(doc(d)), norm_val(d)) << "doc " << d;
  }
}

// BlobPointReader: point-read raw bytes of a BLOB column (incl null rows),
// across row-group boundaries -- the geo/wildcard exact-match access path.
TEST_F(ColumnReaderTest, BlobPointReaderFetch) {
  constexpr uint64_t kRows = 4000;
  constexpr uint32_t kRgSize = 1024;
  constexpr irs::field_id kB = 70;

  auto is_valid = [](uint64_t g) { return g % 9 != 0; };
  auto blob_val = [](uint64_t g) -> std::string {
    return "blob_" + std::to_string(g) + "_payload";
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwB =
      w.OpenColumn(kB, duckdb::LogicalType::BLOB, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::BLOB, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v);
      auto& val = duckdb::FlatVector::ValidityMutable(v);
      val.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (is_valid(g)) {
          d[k] = duckdb::StringVector::AddStringOrBlob(v, blob_val(g));
        } else {
          val.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cwB.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cb = r.Column(kB);
  ASSERT_NE(cb, nullptr);
  irs::ColumnReader::BlobPointReader pr{r, *cb};
  const uint64_t probes[] = {0, 1, 9, 18, 1023, 1024, 2500, 3999};
  for (const auto g : probes) {
    if (!is_valid(g)) {
      EXPECT_TRUE(pr.IsNullRow(g)) << "row " << g;
    } else {
      const auto bytes = pr.FetchRow(g);
      const std::string got{reinterpret_cast<const char*>(bytes.data()),
                            bytes.size()};
      EXPECT_EQ(got, blob_val(g)) << "row " << g;
    }
  }
}

// Repro: tiny sparse BLOB column written one row at a time (valid/null/null/
// valid), point-read each via BlobPointReader. Mirrors the index-writer prefix
// column shape; IsNullRow must be true for the null rows.
TEST_F(ColumnReaderTest, ReproSparseTinyPointRead) {
  constexpr irs::field_id kName = 70;  // dense column written first
  constexpr irs::field_id kB = 71;     // sparse column
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto append_blob = [&](irs::ColumnWriter& cw, uint64_t row,
                           std::string_view s, bool valid) {
      duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
      auto& val = duckdb::FlatVector::ValidityMutable(v);
      val.SetAllValid(1);
      if (valid) {
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
          duckdb::StringVector::AddStringOrBlob(v, s.data(), s.size());
      } else {
        val.SetInvalid(0);
      }
      duckdb::FlatVector::SetSize(v, 1);
      cw.Append(row, v, 1);
    };
    // A dense column written FIRST (the index-writer "name" column shape).
    auto& cw_name = w.OpenColumn(kName, duckdb::LogicalType::BLOB);
    append_blob(cw_name, 0, "A", true);
    append_blob(cw_name, 1, "B", true);
    append_blob(cw_name, 2, "C", true);
    append_blob(cw_name, 3, "D", true);
    // The sparse column: values at rows 0 and 3, nulls at 1 and 2.
    auto& cw = w.OpenColumn(kB, duckdb::LogicalType::BLOB);
    append_blob(cw, 0, "abcd", true);
    append_blob(cw, 1, "", false);
    append_blob(cw, 2, "", false);
    append_blob(cw, 3, "abcde", true);
    w.Commit(4);
    dir.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cb = r.Column(kB);
  ASSERT_NE(cb, nullptr);
  EXPECT_EQ(cb->RowCount(), 4u);
  auto fetch = [&](uint64_t row) {
    irs::ColumnReader::BlobPointReader pr{r, *cb};  // fresh reader per probe
    const auto b = pr.FetchRow(row);
    return std::string{reinterpret_cast<const char*>(b.data()), b.size()};
  };
  auto is_null = [&](uint64_t row) {
    irs::ColumnReader::BlobPointReader pr{r, *cb};
    return pr.IsNullRow(row);
  };
  EXPECT_EQ(fetch(0), "abcd");
  EXPECT_TRUE(is_null(1));
  EXPECT_TRUE(is_null(2));
  EXPECT_EQ(fetch(3), "abcde");
  EXPECT_EQ(fetch(0), "abcd");  // backward jump on a fresh reader
}

// Repro: a MULTI-ROW sparse append (one Append of a 4-row vector with embedded
// nulls, the SwitchColumn/AppendToColumn shape), point-read back. Plus a
// sibling PK col. This is the connector InsertNullsColumns write shape.
TEST_F(ColumnReaderTest, ReproMultiRowSparseAppend) {
  constexpr irs::field_id kVal = 90;
  constexpr irs::field_id kPk = 91;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    // VARCHAR column read back through a (BLOB-buffer) BlobPointReader
    // exercises the VARCHAR-vs-BLOB physical-type-equal copy path.
    auto& cw_val = w.OpenColumn(kVal, duckdb::LogicalType::VARCHAR);
    // One Append of 4 rows: foo, NULL, bar, NULL.
    duckdb::Vector vec{duckdb::LogicalType::VARCHAR, 4};
    auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
    auto& val = duckdb::FlatVector::ValidityMutable(vec);
    val.Reset(4);
    d[0] = duckdb::StringVector::AddString(vec, "foo");
    val.SetInvalid(1);
    d[2] = duckdb::StringVector::AddString(vec, "bar");
    val.SetInvalid(3);
    duckdb::FlatVector::SetSize(vec, 4);
    cw_val.Append(/*start_row=*/0, vec, 4);
    // Dense PK col (pk1..pk4) appended per row.
    auto& cw_pk = w.OpenColumn(kPk, duckdb::LogicalType::BLOB);
    const std::vector<std::string> pks = {"pk1", "pk2", "pk3", "pk4"};
    for (size_t i = 0; i < pks.size(); ++i) {
      duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
      duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
        duckdb::StringVector::AddStringOrBlob(v, pks[i].data(), pks[i].size());
      duckdb::FlatVector::SetSize(v, 1);
      cw_pk.Append(i, v, 1);
    }
    w.Commit(4);
    dir.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cval = r.Column(kVal);
  const auto* cpk = r.Column(kPk);
  ASSERT_NE(cval, nullptr);
  ASSERT_NE(cpk, nullptr);
  auto fetch_val = [&](uint64_t row) {
    irs::ColumnReader::BlobPointReader pr{r, *cval};
    const auto b = pr.FetchRow(row);
    return std::string{reinterpret_cast<const char*>(b.data()), b.size()};
  };
  auto null_val = [&](uint64_t row) {
    irs::ColumnReader::BlobPointReader pr{r, *cval};
    return pr.IsNullRow(row);
  };
  EXPECT_EQ(fetch_val(0), "foo");
  EXPECT_TRUE(null_val(1));
  EXPECT_EQ(fetch_val(2), "bar");
  EXPECT_TRUE(null_val(3));
  const std::vector<std::string> pks = {"pk1", "pk2", "pk3", "pk4"};
  for (size_t i = 0; i < pks.size(); ++i) {
    irs::ColumnReader::BlobPointReader pr{r, *cpk};
    const auto b = pr.FetchRow(i);
    EXPECT_EQ((std::string{reinterpret_cast<const char*>(b.data()), b.size()}),
              pks[i])
      << "pk row " << i;
  }
}

// Repro: a DENSE dict_fsst column (pk1..pk4) read in a segment that ALSO holds
// a SPARSE column (the InsertNullsColumns shape: PK col + nullable value col).
TEST_F(ColumnReaderTest, ReproDensePkWithSparseSibling) {
  constexpr irs::field_id kVal = 80;  // sparse, written first
  constexpr irs::field_id kPk = 81;   // dense dict_fsst
  const std::vector<std::string> pks = {"pk1", "pk2", "pk3", "pk4"};
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto put = [&](irs::ColumnWriter& cw, uint64_t row, std::string_view s,
                   bool valid) {
      duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
      auto& val = duckdb::FlatVector::ValidityMutable(v);
      val.SetAllValid(1);
      if (valid) {
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
          duckdb::StringVector::AddStringOrBlob(v, s.data(), s.size());
      } else {
        val.SetInvalid(0);
      }
      duckdb::FlatVector::SetSize(v, 1);
      cw.Append(row, v, 1);
    };
    auto& cw_val = w.OpenColumn(kVal, duckdb::LogicalType::BLOB);
    put(cw_val, 0, "foo", true);
    put(cw_val, 1, "", false);
    put(cw_val, 2, "bar", true);
    put(cw_val, 3, "", false);
    auto& cw_pk = w.OpenColumn(kPk, duckdb::LogicalType::BLOB);
    for (size_t i = 0; i < pks.size(); ++i) {
      put(cw_pk, i, pks[i], true);
    }
    w.Commit(4);
    dir.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cpk = r.Column(kPk);
  ASSERT_NE(cpk, nullptr);
  for (size_t i = 0; i < pks.size(); ++i) {
    irs::ColumnReader::BlobPointReader pr{r, *cpk};
    const auto b = pr.FetchRow(i);
    EXPECT_EQ((std::string{reinterpret_cast<const char*>(b.data()), b.size()}),
              pks[i])
      << "pk row " << i;
  }
}

// Repro: many short all-valid BLOB strings sharing a tight common prefix
// ("row_0".."row_499") -- the shape that triggers dict_fsst. Written densely,
// point-read scattered rows. Catches dict_fsst point-read corruption.
TEST_F(ColumnReaderTest, ReproShortPkPointRead) {
  constexpr irs::field_id kB = 72;
  constexpr uint64_t kRows = 500;
  // Length-prefixed content (WriteStr layout) like the failing test.
  auto key = [](uint64_t i) {
    const std::string s = "row_" + std::to_string(i);
    return std::string(1, static_cast<char>(s.size())) + s;
  };
  constexpr irs::field_id kInt = 73;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    // A BIGINT column written FIRST, so the BLOB column's bytes land at a
    // non-zero file offset (mirrors columns_rw_typed).
    auto& cw_int = w.OpenColumn(kInt, duckdb::LogicalType::BIGINT);
    {
      duckdb::Vector b{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<int64_t>(b);
      uint64_t pos = 0;
      while (pos < kRows) {
        const auto take =
          std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
        for (duckdb::idx_t k = 0; k < take; ++k) {
          d[k] = static_cast<int64_t>((pos + k) * 11 + 5);
        }
        cw_int.Append(pos, b, take);
        pos += take;
      }
    }
    auto& cw = w.OpenColumn(kB, duckdb::LogicalType::BLOB);
    // Single-row appends (the AppendBlob / PushInStaging shape), 500 of them.
    for (uint64_t i = 0; i < kRows; ++i) {
      const auto s = key(i);
      duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
      duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
        duckdb::StringVector::AddStringOrBlob(v, s.data(), s.size());
      duckdb::FlatVector::SetSize(v, 1);
      cw.Append(i, v, 1);
    }
    w.Commit(kRows);
    dir.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cb = r.Column(kB);
  ASSERT_NE(cb, nullptr);
  // Scattered point reads, a fresh reader per backward jump (the
  // columns_rw_typed access shape) -- catches dict_fsst point-read decode
  // corruption.
  for (const uint64_t i : {uint64_t{0}, uint64_t{5}, uint64_t{17}, uint64_t{99},
                           uint64_t{250}, uint64_t{499}}) {
    irs::ColumnReader::BlobPointReader pr{r, *cb};
    const auto b = pr.FetchRow(i);
    EXPECT_EQ((std::string{reinterpret_cast<const char*>(b.data()), b.size()}),
              key(i))
      << "row " << i;
  }
}

// Repro: empty column, then a column with data, then another empty column. All
// three must be present in the reader (footer round-trip of empty columns).
TEST_F(ColumnReaderTest, ReproEmptyColumnsAroundData) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    w.OpenColumn(0, duckdb::LogicalType::BLOB);
    auto& cw1 = w.OpenColumn(1, duckdb::LogicalType::BLOB);
    w.OpenColumn(2, duckdb::LogicalType::BLOB);
    duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
    duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
      duckdb::StringVector::AddStringOrBlob(v, "hello", 5);
    duckdb::FlatVector::SetSize(v, 1);
    cw1.Append(/*start_row=*/41, v, 1);
    w.Commit(42);
    dir.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  EXPECT_TRUE(r.HasColumn(0));
  EXPECT_TRUE(r.HasColumn(1));
  EXPECT_TRUE(r.HasColumn(2));
  ASSERT_NE(r.Column(0), nullptr);
  ASSERT_NE(r.Column(2), nullptr);
  EXPECT_EQ(r.Column(0)->RowCount(), 0u);
  EXPECT_EQ(r.Column(2)->RowCount(), 0u);
  ASSERT_NE(r.Column(1), nullptr);
  EXPECT_EQ(r.Column(1)->RowCount(), 42u);
}

// A whole row group that is entirely struct-NULL: the validity scan can yield a
// constant-NULL vector, which must short-circuit child scanning (mirror
// StructColumnData::Scan). Regression test for that path.
TEST_F(ColumnReaderTest, SegmentRoundTripStructAllNullRowGroup) {
  constexpr uint64_t kRows = 256;
  constexpr uint32_t kRgSize = 64;  // rg1 = [64,128) is all-null
  constexpr irs::field_id kT = 17;
  duckdb::child_list_t<duckdb::LogicalType> fields;
  fields.emplace_back("a", duckdb::LogicalType::BIGINT);
  fields.emplace_back("b", duckdb::LogicalType::VARCHAR);
  const auto stype = duckdb::LogicalType::STRUCT(fields);

  auto s_valid = [](uint64_t g) { return g < 64 || g >= 128; };
  auto a_val = [](uint64_t g) { return static_cast<int64_t>(g); };
  auto b_val = [](uint64_t g) { return "v" + std::to_string(g); };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwT = w.OpenColumn(kT, stype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{stype, STANDARD_VECTOR_SIZE};
      auto& entries = duckdb::StructVector::GetEntries(v);
      auto* da = duckdb::FlatVector::GetDataMutable<int64_t>(entries[0]);
      auto* db =
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(entries[1]);
      auto& vs = duckdb::FlatVector::ValidityMutable(v);
      auto& va = duckdb::FlatVector::ValidityMutable(entries[0]);
      auto& vb = duckdb::FlatVector::ValidityMutable(entries[1]);
      vs.Reset(STANDARD_VECTOR_SIZE);
      va.Reset(STANDARD_VECTOR_SIZE);
      vb.Reset(STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        if (s_valid(g)) {
          da[k] = a_val(g);
          db[k] = duckdb::StringVector::AddString(entries[1], b_val(g));
        } else {
          // Null struct row -> null children too (so Copy skips the garbage
          // string_t in the uninitialized VARCHAR child).
          vs.SetInvalid(k);
          va.SetInvalid(k);
          vb.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cwT.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ct = r.Column(kT);
  ASSERT_NE(ct, nullptr);
  ASSERT_EQ(ct->RowCount(), kRows);

  auto state = ct->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{stype, STANDARD_VECTOR_SIZE};
    ct->Scan(state, result, take);
    result.Flatten();
    auto& entries = duckdb::StructVector::GetEntries(result);
    const auto* da = duckdb::FlatVector::GetData<int64_t>(entries[0]);
    const auto& sv = duckdb::FlatVector::Validity(result);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      EXPECT_EQ(sv.RowIsValid(k), s_valid(g)) << "struct row " << g;
      if (s_valid(g)) {
        EXPECT_EQ(da[k], a_val(g)) << "a row " << g;
      }
    }
    pos += take;
  }
}

// Sparse append: values land at non-contiguous start rows; the gaps are
// null-padded (crossing row-group boundaries), and Commit pads the tail.
TEST_F(ColumnReaderTest, SparseAppendNullPadding) {
  constexpr uint32_t kRgSize = 64;
  constexpr uint64_t kTotal = 500;
  constexpr irs::field_id kA = 60;

  // Three runs of values at sparse positions; everything else is NULL.
  struct Run {
    uint64_t start;
    uint64_t count;
  };
  const Run runs[] = {{0, 30}, {200, 40}, {410, 25}};
  auto val = [](uint64_t g) { return static_cast<int64_t>(g * 7 + 1); };
  auto is_valid = [&](uint64_t g) {
    for (const auto& r : runs) {
      if (g >= r.start && g < r.start + r.count) {
        return true;
      }
    }
    return false;
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwA = w.OpenColumn(kA, duckdb::LogicalType::BIGINT,
                             {.row_group_size = kRgSize});
    for (const auto& r : runs) {
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<int64_t>(v);
      for (uint64_t i = 0; i < r.count; ++i) {
        d[i] = val(r.start + i);
      }
      duckdb::FlatVector::SetSize(v, r.count);
      cwA.Append(r.start, v, r.count);
    }
    // Typed columns don't auto-pad at Commit (matches the old engine: only norm
    // columns do); the caller pads the tail.
    cwA.PadNullsTo(kTotal);
    w.Commit(kTotal);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ca = r.Column(kA);
  ASSERT_NE(ca, nullptr);
  ASSERT_EQ(ca->RowCount(), kTotal);
  VerifyBigint(*ca, r.Ctx(), kTotal, is_valid, val);
}

TEST_F(ColumnReaderTest, SortedFlushReorderKeepsStagedStringBytes) {
  constexpr uint64_t kRows = 3000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kInOrder = 1;
  constexpr irs::field_id kReversed = 2;
  auto text = [](uint64_t row) {
    return absl::StrCat("staged string longer than inlined ", row);
  };
  auto staged_strings = [](const irs::ColumnWriter& cw) {
    std::vector<duckdb::string_t> strings;
    for (const auto& chunk : cw.Staged()) {
      const auto* d = duckdb::FlatVector::GetData<duckdb::string_t>(chunk.data);
      strings.insert(strings.end(), d, d + chunk.count);
    }
    return strings;
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::ColWriter w{dir.Tracker("seg")};
  w.SetDeferredSeal(true);
  auto& in_order = w.OpenColumn(kInOrder, duckdb::LogicalType::VARCHAR,
                                {.row_group_size = kRgSize});
  auto& reversed = w.OpenColumn(kReversed, duckdb::LogicalType::VARCHAR,
                                {.row_group_size = kRgSize});
  for (uint64_t pos = 0; pos < kRows;) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector v{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      d[k] = duckdb::StringVector::AddString(v, text(pos + k));
    }
    duckdb::FlatVector::SetSize(v, take);
    in_order.Append(v, take);
    reversed.Append(v, take);
    pos += take;
  }
  const auto in_order_before = staged_strings(in_order);
  const auto reversed_before = staged_strings(reversed);
  ASSERT_EQ(kRows, in_order_before.size());
  ASSERT_EQ(kRows, reversed_before.size());
  std::vector<uint32_t> new2old(kRows);
  for (uint32_t row = 0; row != kRows; ++row) {
    new2old[row] = static_cast<uint32_t>(kRows - 1 - row);
  }

  in_order.PadNullsTo(kRows);
  in_order.Reorder({});
  reversed.PadNullsTo(kRows);
  reversed.Reorder(new2old);

  const auto in_order_after = staged_strings(in_order);
  const auto reversed_after = staged_strings(reversed);
  ASSERT_EQ(kRows, in_order_after.size());
  ASSERT_EQ(kRows, reversed_after.size());
  uint64_t in_order_copies = 0;
  uint64_t reversed_copies = 0;
  for (uint32_t row = 0; row != kRows; ++row) {
    const auto old = new2old[row];
    in_order_copies +=
      in_order_after[row].GetData() != in_order_before[row].GetData();
    reversed_copies +=
      reversed_after[row].GetData() != reversed_before[old].GetData();
    EXPECT_EQ(text(row), in_order_after[row].GetString()) << row;
    EXPECT_EQ(text(old), reversed_after[row].GetString()) << row;
  }
  EXPECT_EQ(0u, in_order_copies);
  EXPECT_EQ(0u, reversed_copies);
  w.Commit(kRows);
}

TEST_F(ColumnReaderTest, SparseArrayNullPaddingNullsChildren) {
  constexpr uint64_t kTotal = 3000;
  constexpr uint32_t kRgSize = 1024;
  constexpr irs::field_id kArr = 91;
  constexpr duckdb::idx_t kDim = 4;
  const auto atype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kDim);
  struct Run {
    uint64_t start;
    uint64_t count;
  };
  const std::vector<Run> runs{{0, 100}, {500, 100}, {2500, 100}};
  auto is_valid = [&](uint64_t g) {
    return absl::c_any_of(runs, [&](const Run& r) {
      return g >= r.start && g < r.start + r.count;
    });
  };
  auto elem_val = [](uint64_t g, duckdb::idx_t i) {
    return static_cast<float>(g * 10 + i);
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwArr = w.OpenColumn(kArr, atype, {.row_group_size = kRgSize});
    for (const auto& r : runs) {
      duckdb::Vector v{atype, STANDARD_VECTOR_SIZE};
      auto* cd = duckdb::FlatVector::GetDataMutable<float>(
        duckdb::ArrayVector::GetChildMutable(v));
      for (uint64_t k = 0; k < r.count; ++k) {
        for (duckdb::idx_t i = 0; i < kDim; ++i) {
          cd[k * kDim + i] = elem_val(r.start + k, i);
        }
      }
      duckdb::FlatVector::SetSize(v, r.count);
      cwArr.Append(r.start, v, r.count);
    }
    cwArr.PadNullsTo(kTotal);
    w.Commit(kTotal);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* ca = r.Column(kArr);
  ASSERT_NE(ca, nullptr);
  ASSERT_EQ(ca->RowCount(), kTotal);
  auto state = ca->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kTotal) {
    const auto take =
      std::min<duckdb::idx_t>(kTotal - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{atype, STANDARD_VECTOR_SIZE};
    ca->Scan(state, result, take);
    result.Flatten();
    const auto& child = duckdb::ArrayVector::GetChild(result);
    const auto* cd = duckdb::FlatVector::GetData<float>(child);
    const auto& av = duckdb::FlatVector::Validity(result);
    const auto& cv = duckdb::FlatVector::Validity(child);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      ASSERT_EQ(av.RowIsValid(k), is_valid(g)) << "array row " << g;
      for (duckdb::idx_t i = 0; i < kDim; ++i) {
        ASSERT_EQ(cv.RowIsValid(k * kDim + i), is_valid(g))
          << "elem " << g << ":" << i;
        if (is_valid(g)) {
          EXPECT_EQ(cd[k * kDim + i], elem_val(g, i))
            << "elem " << g << ":" << i;
        }
      }
    }
    pos += take;
  }
}

TEST_F(ColumnReaderTest, DictFsstShortRepeatedStrings) {
  constexpr uint64_t kRows = 3000;
  constexpr uint32_t kRgSize = 1024;
  constexpr irs::field_id kS = 90;
  static const char* const kVals[] = {"abcd", "abcde", "abcdef", "xyz"};
  auto val = [](uint64_t g) -> std::string { return kVals[g % 4]; };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwS = w.OpenColumn(kS, duckdb::LogicalType::VARCHAR,
                             {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        d[k] = duckdb::StringVector::AddString(v, val(pos + k));
      }
      duckdb::FlatVector::SetSize(v, take);
      cwS.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cs = r.Column(kS);
  ASSERT_NE(cs, nullptr);
  // Scan.
  auto state = cs->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    cs->Scan(state, result, take);
    result.Flatten();
    const auto* rd = duckdb::FlatVector::GetData<duckdb::string_t>(result);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      EXPECT_EQ(rd[k].GetString(), val(pos + k)) << "scan row " << (pos + k);
    }
    pos += take;
  }
  // Point reads.
  for (const uint64_t g : {uint64_t{0}, uint64_t{1}, uint64_t{2}, uint64_t{3},
                           uint64_t{1023}, uint64_t{1024}, uint64_t{2999}}) {
    irs::ColumnReader::BlobPointReader pr{r, *cs};
    const auto b = pr.FetchRow(g);
    EXPECT_EQ((std::string{reinterpret_cast<const char*>(b.data()), b.size()}),
              val(g))
      << "point row " << g;
  }
}

// Minimal exact repro of the failing IndexColumnTest prefix column: 4 rows,
// rows 0/3 present ("abcd"/"abcde"), rows 1/2 null, written one row at a time
// (the AppendBlob / PushInStaging shape) with null-padding between.
TEST_F(ColumnReaderTest, SparseDictFsstTinyRepro) {
  constexpr irs::field_id kS = 91;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwS =
      w.OpenColumn(kS, duckdb::LogicalType::VARCHAR, {.row_group_size = 1024});
    auto put = [&](uint64_t row, const std::string& s) {
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, 1};
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
        duckdb::StringVector::AddString(v, s);
      duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
      duckdb::FlatVector::SetSize(v, 1);
      cwS.Append(row, v, 1);
    };
    put(0, "abcd");   // row 0
    put(3, "abcde");  // row 3 (pads rows 1,2 null)
    cwS.PadNullsTo(4);
    w.Commit(4);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cs = r.Column(kS);
  ASSERT_NE(cs, nullptr);
  ASSERT_EQ(cs->RowCount(), 4u);

  // Scan.
  auto state = cs->InitScan(r.Ctx());
  duckdb::Vector result{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  cs->Scan(state, result, 4);
  result.Flatten();
  const auto* rd = duckdb::FlatVector::GetData<duckdb::string_t>(result);
  const auto& rv = duckdb::FlatVector::Validity(result);
  EXPECT_TRUE(rv.RowIsValid(0));
  EXPECT_EQ(rd[0].GetString(), "abcd") << "scan row 0";
  EXPECT_FALSE(rv.RowIsValid(1));
  EXPECT_FALSE(rv.RowIsValid(2));
  EXPECT_TRUE(rv.RowIsValid(3));
  EXPECT_EQ(rd[3].GetString(), "abcde") << "scan row 3";

  // Point reads.
  irs::ColumnReader::BlobPointReader p0{r, *cs};
  EXPECT_EQ((std::string{reinterpret_cast<const char*>(p0.FetchRow(0).data()),
                         p0.FetchRow(0).size()}),
            "abcd");
  irs::ColumnReader::BlobPointReader p3{r, *cs};
  EXPECT_EQ((std::string{reinterpret_cast<const char*>(p3.FetchRow(3).data()),
                         p3.FetchRow(3).size()}),
            "abcde");
}

// Same sparse dict_fsst column, but read the null mask via ScanCount (which
// forces SCAN_FLAT_VECTOR) -- the path the column-existence filter uses. The
// in-band dict_fsst nulls must survive the EMPTY-validity AND-combine here too.
TEST_F(ColumnReaderTest, ScanCountDictFsstNulls) {
  constexpr irs::field_id kS = 93;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwS = w.OpenColumn(
      kS, duckdb::LogicalType::VARCHAR,
      {.row_group_size = 1024, .compression = COMPRESSION_DICT_FSST});
    auto put = [&](uint64_t row, const std::string& s) {
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, 1};
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
        duckdb::StringVector::AddString(v, s);
      duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
      duckdb::FlatVector::SetSize(v, 1);
      cwS.Append(row, v, 1);
    };
    put(0, "abcd");
    put(3, "abcde");
    cwS.PadNullsTo(4);
    w.Commit(4);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cs = r.Column(kS);
  ASSERT_NE(cs, nullptr);
  ASSERT_TRUE(tests::NullsInData(*cs));
  auto state = cs->InitScan(r.Ctx());
  duckdb::Vector result{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  cs->ScanCount(state, result, 4, /*result_offset=*/0);
  result.Flatten();
  const auto& rv = duckdb::FlatVector::Validity(result);
  EXPECT_TRUE(rv.RowIsValid(0)) << "scancount row 0";
  EXPECT_FALSE(rv.RowIsValid(1)) << "scancount row 1";
  EXPECT_FALSE(rv.RowIsValid(2)) << "scancount row 2";
  EXPECT_TRUE(rv.RowIsValid(3)) << "scancount row 3";
}

// Repro of the index-writer path's AppendNullBlob: null rows are appended as
// explicit 1-row vectors whose string_t data is UNINITIALIZED (only validity is
// set null). If the dict_fsst compressor ingests that garbage from invalid
// rows, it corrupts the PRESENT rows' decoded strings.
TEST_F(ColumnReaderTest, SparseGarbageNullAppendRepro) {
  constexpr irs::field_id kS = 92;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwS =
      w.OpenColumn(kS, duckdb::LogicalType::BLOB, {.row_group_size = 1024});
    auto put = [&](uint64_t row, const std::string& s) {
      duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
        duckdb::StringVector::AddStringOrBlob(v, s.data(), s.size());
      duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
      duckdb::FlatVector::SetSize(v, 1);
      cwS.Append(row, v, 1);
    };
    auto put_null = [&](uint64_t row) {
      // Exactly AppendNullBlob: uninitialized string_t, only validity = null.
      duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
      duckdb::FlatVector::SetNull(v, 0, true);
      cwS.Append(row, v, 1);
    };
    put(0, "abcd");
    put_null(1);
    put_null(2);
    put(3, "abcde");
    w.Commit(4);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cs = r.Column(kS);
  ASSERT_NE(cs, nullptr);
  irs::ColumnReader::BlobPointReader p0{r, *cs};
  EXPECT_EQ((std::string{reinterpret_cast<const char*>(p0.FetchRow(0).data()),
                         p0.FetchRow(0).size()}),
            "abcd");
  irs::ColumnReader::BlobPointReader p3{r, *cs};
  EXPECT_EQ((std::string{reinterpret_cast<const char*>(p3.FetchRow(3).data()),
                         p3.FetchRow(3).size()}),
            "abcde");
}

// Two-column repro of read_write_doc_attributes: a dense single-char "name"
// column written FIRST, then a sparse "prefix" column -- so the prefix column's
// bytes land at a non-zero file offset behind another column's.
TEST_F(ColumnReaderTest, TwoColumnSparsePrefixRepro) {
  constexpr irs::field_id kName = 0;
  constexpr irs::field_id kPrefix = 1;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto put = [](irs::ColumnWriter& cw, uint64_t row, const std::string& s) {
    duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v)[0] =
      duckdb::StringVector::AddStringOrBlob(v, s.data(), s.size());
    duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
    duckdb::FlatVector::SetSize(v, 1);
    cw.Append(row, v, 1);
  };
  auto put_null = [](irs::ColumnWriter& cw, uint64_t row) {
    duckdb::Vector v{duckdb::LogicalType::BLOB, 1};
    duckdb::FlatVector::SetNull(v, 0, true);
    cw.Append(row, v, 1);
  };
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cwName =
      w.OpenColumn(kName, duckdb::LogicalType::BLOB, {.row_group_size = 1024});
    const char* names[] = {"A", "B", "C", "D"};
    for (uint64_t i = 0; i < 4; ++i) {
      put(cwName, i, names[i]);
    }
    auto& cwPrefix = w.OpenColumn(kPrefix, duckdb::LogicalType::BLOB,
                                  {.row_group_size = 1024});
    put(cwPrefix, 0, "abcd");
    put_null(cwPrefix, 1);
    put_null(cwPrefix, 2);
    put(cwPrefix, 3, "abcde");
    w.Commit(4);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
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

// A stored FLOAT vector column is exactly what the IVF opclass writes for
// `compression = true` (COMPRESSION_AUTO). DuckDB's analyze tournament must
// compress the FLOAT element data with a floating-point codec -- ALP or ALPRD
// -- rather than leaving it uncompressed. The codec is recorded per row-group
// on the array element child and survives flush + reopen.
TEST_F(ColumnReaderTest, VectorColumnAutoPicksFloatCodec) {
  constexpr uint64_t kRows = 5000;
  constexpr uint32_t kRgSize = 4096;  // multiple of STANDARD_VECTOR_SIZE
  constexpr irs::field_id kV = 20;
  constexpr duckdb::idx_t kDim = 8;
  const auto vtype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kDim);

  // Low-precision decimals (multiples of 0.25) are highly ALP-friendly.
  auto elem_val = [](uint64_t g, uint64_t i) {
    return static_cast<float>((g * kDim + i) % 997) * 0.25f;
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    // Default compression arg == COMPRESSION_AUTO (the analyze tournament).
    auto& cw = w.OpenColumn(kV, vtype, {.row_group_size = kRgSize});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{vtype, STANDARD_VECTOR_SIZE};
      auto& child = duckdb::ArrayVector::GetChildMutable(v);
      auto* cd = duckdb::FlatVector::GetDataMutable<float>(child);
      auto& av = duckdb::FlatVector::ValidityMutable(v);
      auto& cv = duckdb::FlatVector::ValidityMutable(child);
      av.Reset(STANDARD_VECTOR_SIZE);
      cv.Reset(STANDARD_VECTOR_SIZE * kDim);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        for (duckdb::idx_t i = 0; i < kDim; ++i) {
          cd[k * kDim + i] = elem_val(g, i);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cv = r.Column(kV);
  ASSERT_NE(cv, nullptr);
  ASSERT_EQ(cv->RowCount(), kRows);
  const auto* child = cv->Child();
  ASSERT_NE(child, nullptr);
  const auto blocks = child->DataBlocks();
  ASSERT_FALSE(blocks.empty());
  for (size_t rg = 0; rg < blocks.size(); ++rg) {
    ASSERT_NE(blocks[rg].codec, nullptr) << "row-group " << rg;
    const auto codec = blocks[rg].codec->type;
    EXPECT_TRUE(codec == COMPRESSION_ALP || codec == COMPRESSION_ALPRD ||
                irs::codecs::IsNumeric(codec))
      << "row-group " << rg
      << " codec=" << duckdb::CompressionTypeToString(codec);
  }
}

// `compression = false` maps to COMPRESSION_UNCOMPRESSED: forcing that codec on
// the stored FLOAT vector column keeps the raw bytes (every row-group reports
// UNCOMPRESSED) and the values round-trip exactly.
TEST_F(ColumnReaderTest, VectorColumnForcedUncompressed) {
  constexpr uint64_t kRows = 5000;
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kV = 21;
  constexpr duckdb::idx_t kDim = 8;
  const auto vtype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kDim);

  auto elem_val = [](uint64_t g, uint64_t i) {
    return static_cast<float>((g * kDim + i) % 997) * 0.25f;
  };

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cw = w.OpenColumn(
      kV, vtype,
      {.row_group_size = kRgSize, .compression = COMPRESSION_UNCOMPRESSED});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{vtype, STANDARD_VECTOR_SIZE};
      auto& child = duckdb::ArrayVector::GetChildMutable(v);
      auto* cd = duckdb::FlatVector::GetDataMutable<float>(child);
      auto& av = duckdb::FlatVector::ValidityMutable(v);
      auto& cv = duckdb::FlatVector::ValidityMutable(child);
      av.Reset(STANDARD_VECTOR_SIZE);
      cv.Reset(STANDARD_VECTOR_SIZE * kDim);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        for (duckdb::idx_t i = 0; i < kDim; ++i) {
          cd[k * kDim + i] = elem_val(g, i);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
      pos += take;
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }

  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* cv = r.Column(kV);
  ASSERT_NE(cv, nullptr);
  ASSERT_EQ(cv->RowCount(), kRows);
  const auto* child = cv->Child();
  ASSERT_NE(child, nullptr);
  const auto blocks = child->DataBlocks();
  ASSERT_FALSE(blocks.empty());
  for (size_t rg = 0; rg < blocks.size(); ++rg) {
    ASSERT_NE(blocks[rg].codec, nullptr) << "row-group " << rg;
    EXPECT_EQ(blocks[rg].codec->type, COMPRESSION_UNCOMPRESSED)
      << "row-group " << rg;
  }

  // Values round-trip exactly under the uncompressed codec.
  auto state = cv->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector result{vtype, STANDARD_VECTOR_SIZE};
    cv->Scan(state, result, take);
    result.Flatten();
    const auto& child_out = duckdb::ArrayVector::GetChild(result);
    const auto* cd = duckdb::FlatVector::GetData<float>(child_out);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      for (duckdb::idx_t i = 0; i < kDim; ++i) {
        EXPECT_EQ(cd[k * kDim + i], elem_val(g, i)) << "elem " << g << ":" << i;
      }
    }
    pos += take;
  }
}

TEST_F(ColumnReaderTest, AnEmptyValidityBlockReadsItsRowsAsValid) {
  irs::ColumnMeta meta;
  meta.id = 7;
  meta.type = duckdb::LogicalType::BIGINT;
  const duckdb::LogicalType validity{duckdb::LogicalTypeId::VALIDITY};
  for (const uint64_t rows : {uint64_t{0}, uint64_t{10}}) {
    auto statistics = duckdb::BaseStatistics::CreateEmpty(validity);
    statistics.AddCounts(0, rows);
    meta.validity.push_back(irs::ColumnBlockMeta{
      .statistics = std::move(statistics),
      .tuple_count = rows,
      .codec =
        irs::codecs::GetCodec(COMPRESSION_EMPTY, duckdb::PhysicalType::BIT),
    });
  }

  duckdb::MemoryStream stream;
  duckdb::BinarySerializer serializer{stream};
  serializer.Begin();
  irs::SerializeColumnMeta(serializer, meta);
  serializer.End();

  stream.Rewind();
  duckdb::BinaryDeserializer deserializer{stream};
  deserializer.Begin();
  const auto read = irs::DeserializeColumnMeta(deserializer);
  deserializer.End();
  ASSERT_EQ(read.validity.size(), 2);
  EXPECT_FALSE(read.validity[0].statistics.CanHaveNoNull());
  EXPECT_FALSE(read.validity[1].statistics.CanHaveNull());
  EXPECT_TRUE(read.validity[1].statistics.CanHaveNoNull());
}

TEST_F(ColumnReaderTest, UnknownCompressionIsRefused) {
  for (const auto type : {duckdb::CompressionType{200}, COMPRESSION_AUTO,
                          COMPRESSION_DICTIONARY}) {
    const auto id = static_cast<uint32_t>(type);
    SCOPED_TRACE(id);
    auto unknown = *irs::codecs::GetCodec(COMPRESSION_UNCOMPRESSED,
                                          duckdb::PhysicalType::INT64);
    unknown.type = type;

    irs::ColumnMeta meta;
    meta.id = 7;
    meta.type = duckdb::LogicalType::BIGINT;
    meta.data.push_back(irs::ColumnBlockMeta{
      .statistics =
        duckdb::BaseStatistics::CreateEmpty(duckdb::LogicalType::BIGINT),
      .tuple_count = 1,
      .byte_size = sizeof(int64_t),
      .codec = &unknown,
    });

    duckdb::MemoryStream stream;
    duckdb::BinarySerializer serializer{stream};
    serializer.Begin();
    irs::SerializeColumnMeta(serializer, meta);
    serializer.End();

    stream.Rewind();
    duckdb::BinaryDeserializer deserializer{stream};
    deserializer.Begin();
    std::string message;
    try {
      irs::DeserializeColumnMeta(deserializer);
    } catch (const irs::SqlException& e) {
      EXPECT_EQ(e.Code(), ERRCODE_FEATURE_NOT_SUPPORTED);
      message = e.what();
    }
    EXPECT_NE(std::string::npos,
              message.find(absl::StrCat("compression ", id, ",")))
      << message;
    EXPECT_NE(std::string::npos, message.find("written by a newer release"))
      << message;
  }
}

TEST_F(ColumnReaderTest, PointReadersReportWhichRowsHoldValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 6000;
  const ValueOf nullable = [](uint64_t g) {
    return g % 10 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                       : duckdb::Value::BIGINT(static_cast<int64_t>(g));
  };
  const ValueOf dense = [](uint64_t g) {
    return duckdb::Value::BIGINT(static_cast<int64_t>(g * 3));
  };
  for (const auto& value_of : {nullable, dense}) {
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteColumn(dir, kId, duckdb::LogicalType::BIGINT, kRows, 4096, value_of);
    irs::SegmentReader r = tests::OpenColReader(dir, "seg");
    const auto* col = r.Column(kId);
    ASSERT_NE(col, nullptr);
    const std::vector<uint64_t> patched_rows{5, 4097};
    const auto patch = MergePatch(
      nullptr, duckdb::LogicalType::BIGINT, patched_rows,
      [](uint64_t) { return duckdb::Value{duckdb::LogicalType::BIGINT}; });
    const irs::PatchedColumnReader patched{*col, patch};
    duckdb::Vector scratch{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    irs::ColumnReader::PointReader stored{r, *col};
    irs::ColumnReader::PointReader through{r, patched};
    for (const uint64_t g : {0, 1, 5, 10, 4095, 4096, 4097, 5999}) {
      const bool holds = !value_of(g).IsNull();
      EXPECT_EQ(stored.ValidRow(g, scratch), holds) << "row " << g;
      EXPECT_EQ(through.ValidRow(g, scratch),
                holds && !absl::c_linear_search(patched_rows, g))
        << "row " << g;
    }
    EXPECT_FALSE(stored.ValidRow(kRows, scratch));
    EXPECT_FALSE(stored.ValidRow(kRows + 100, scratch));
  }
}

TEST_F(ColumnReaderTest, FilterGathersSkipBlocksWithoutOfferedRows) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 6000;
  constexpr uint64_t kBlockRows = 1024;
  const ValueOf value_of = [](uint64_t g) {
    return g % 11 == 0
             ? duckdb::Value{duckdb::LogicalType::VARCHAR}
             : duckdb::Value{absl::StrCat("tenant-", (g * 7919) % 300)};
  };
  const std::string bound = "tenant-150";
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{"dict_fsst"}};
    WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, kBlockRows,
                value_of);
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().size(), 4u);
  const auto filter = tests::Compared(
    duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO, duckdb::Value{bound});
  const auto filter_state = filter.State();
  for (const bool first_block : {true, false}) {
    SCOPED_TRACE(first_block ? "first block offered" : "last block offered");
    auto state = col->InitScan(r.Ctx());
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
      const auto span =
        std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
      const auto offered_block =
        (first_block ? anchor : anchor + span - 1) / kBlockRows;
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::idx_t offered = 0;
      for (duckdb::idx_t i = 0; i < span; ++i) {
        if ((anchor + i) / kBlockRows == offered_block) {
          sel.set_index(offered++, i);
        }
      }
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      const auto kept =
        col->GatherFilter(state, anchor, span, sel, offered, *filter_state,
                          irs::NullCheckKind::None, out);
      std::vector<uint64_t> want;
      for (duckdb::idx_t i = 0; i < span; ++i) {
        const auto v = value_of(anchor + i);
        if ((anchor + i) / kBlockRows == offered_block && !v.IsNull() &&
            v.GetValue<std::string>() >= bound) {
          want.push_back(i);
        }
      }
      ASSERT_EQ(kept, want.size()) << "span at " << anchor;
      for (duckdb::idx_t i = 0; i < kept; ++i) {
        ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
      }
    }
  }
}

TEST_F(ColumnReaderTest, DictionaryConjunctionsIntersectTheirRanges) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 9000;
  const ValueOf value_of = [](uint64_t g) {
    return g % 13 == 0
             ? duckdb::Value{duckdb::LogicalType::VARCHAR}
             : duckdb::Value{absl::StrCat("tenant-", (g * 7919) % 300)};
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{"dict_fsst"}};
    WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, 4096, value_of);
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  using Cmp = duckdb::ExpressionType;
  const auto compare = [](Cmp cmp, std::string_view key) {
    return tests::Compared(cmp, duckdb::Value{std::string{key}});
  };
  const auto either = [&] {
    return tests::Either(compare(Cmp::COMPARE_EQUAL, "tenant-1"),
                         compare(Cmp::COMPARE_EQUAL, "tenant-200"));
  };
  struct Conjunction {
    std::string name;
    std::function<tests::ColumnFilter()> make;
    std::function<bool(std::string_view)> holds;
  };
  const Conjunction conjunctions[] = {
    {"range first",
     [&] {
       return tests::Both(compare(Cmp::COMPARE_GREATERTHAN, "tenant-150"),
                          either());
     },
     [](std::string_view v) { return v == "tenant-200"; }},
    {"either first",
     [&] {
       return tests::Both(either(),
                          compare(Cmp::COMPARE_GREATERTHAN, "tenant-150"));
     },
     [](std::string_view v) { return v == "tenant-200"; }},
    {"disjoint",
     [&] {
       return tests::Both(compare(Cmp::COMPARE_LESSTHAN, "tenant-100"),
                          compare(Cmp::COMPARE_GREATERTHAN, "tenant-200"));
     },
     [](std::string_view) { return false; }},
  };
  for (const auto& c : conjunctions) {
    SCOPED_TRACE(c.name);
    const auto filter = c.make();
    const auto filter_state = filter.State();
    auto state = col->InitScan(r.Ctx());
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
      const auto span =
        std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t i = 0; i < span; ++i) {
        sel.set_index(i, i);
      }
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      const auto kept =
        col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                          irs::NullCheckKind::None, out);
      std::vector<uint64_t> want;
      for (duckdb::idx_t i = 0; i < span; ++i) {
        const auto v = value_of(anchor + i);
        if (!v.IsNull() && c.holds(v.GetValue<std::string>())) {
          want.push_back(i);
        }
      }
      ASSERT_EQ(kept, want.size()) << "span at " << anchor;
      for (duckdb::idx_t i = 0; i < kept; ++i) {
        ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
      }
    }
  }
}

TEST_F(ColumnReaderTest, DictionaryFiltersOnBlobsMatchTheValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 9000;
  const ValueOf value_of = [](uint64_t g) {
    return g % 13 == 0
             ? duckdb::Value{duckdb::LogicalType::BLOB}
             : duckdb::Value::BLOB(absl::StrCat("tenant-", (g * 7919) % 300));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{"dict_fsst"}};
    WriteColumn(dir, kId, duckdb::LogicalType::BLOB, kRows, 4096, value_of);
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->DataBlocks().front().codec->type, COMPRESSION_DICT_FSST);
  const auto key = duckdb::Value::BLOB("tenant-42");
  const auto filter =
    tests::Compared(duckdb::ExpressionType::COMPARE_EQUAL, key);
  const auto filter_state = filter.State();
  auto state = col->InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
    const auto span = std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i < span; ++i) {
      sel.set_index(i, i);
    }
    duckdb::Vector out{duckdb::LogicalType::BLOB, STANDARD_VECTOR_SIZE};
    const auto kept =
      col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                        irs::NullCheckKind::None, out);
    std::vector<uint64_t> want;
    for (duckdb::idx_t i = 0; i < span; ++i) {
      if (const auto v = value_of(anchor + i); !v.IsNull() && v == key) {
        want.push_back(i);
      }
    }
    ASSERT_EQ(kept, want.size()) << "span at " << anchor;
    for (duckdb::idx_t i = 0; i < kept; ++i) {
      ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
    }
  }
}

TEST_F(ColumnReaderTest, DeferredWritersSealTheirRowsAtCommit) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 10000;
  constexpr uint32_t kRgSize = 4096;
  const ValueOf value_of = [](uint64_t g) {
    return g % 17 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                       : duckdb::Value::BIGINT(static_cast<int64_t>(g * 3));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("seg")};
    w.SetDeferredSeal(true);
    auto& cw = w.OpenColumn(kId, duckdb::LogicalType::BIGINT,
                            {.row_group_size = kRgSize});
    for (uint64_t pos = 0; pos < kRows;) {
      const auto take =
        std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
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
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  EXPECT_EQ(col->DataBlocks().size(), (kRows + kRgSize - 1) / kRgSize);
  auto state = col->InitScan(r.Ctx());
  for (uint64_t pos = 0; pos < kRows;) {
    const auto take =
      std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    col->Scan(state, out, take);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      ASSERT_TRUE(
        duckdb::Value::NotDistinctFrom(out.GetValue(k), value_of(pos + k)))
        << "row " << pos + k;
    }
    pos += take;
  }
}

TEST_F(ColumnReaderTest, BlobPointReadersReturnNothingForNullRows) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 5000;
  const ValueOf value_of = [](uint64_t g) {
    return g % 7 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                      : duckdb::Value{
                          absl::StrCat("value-", g, "-", std::string(20, 'x'))};
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, 4096, value_of);
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  irs::ColumnReader::BlobPointReader reader{r, *col};
  for (const uint64_t g : {0, 1, 7, 13, 14, 4095, 4096, 4097, 4998, 4999}) {
    const auto value = value_of(g);
    const auto got = reader.FetchRow(g);
    if (value.IsNull()) {
      EXPECT_TRUE(got.empty()) << "row " << g;
      EXPECT_TRUE(reader.IsNullRow(g)) << "row " << g;
      continue;
    }
    EXPECT_EQ(
      std::string_view(reinterpret_cast<const char*>(got.data()), got.size()),
      value.GetValue<std::string>())
      << "row " << g;
    EXPECT_FALSE(reader.IsNullRow(g)) << "row " << g;
  }
}

TEST_F(ColumnReaderTest, FilterWindowsThatPassTheColumnEndFilterItsRows) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 5000;
  constexpr irs::field_id kId = 1;
  const ValueOf value_of = [](uint64_t g) {
    return g % 11 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                       : duckdb::Value::BIGINT(static_cast<int64_t>(g % 300));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteColumn(dir, kId, duckdb::LogicalType::BIGINT, kRows, kRgSize, value_of);
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  const auto filter = tests::Compared(duckdb::ExpressionType::COMPARE_LESSTHAN,
                                      duckdb::Value::BIGINT(100));
  const auto filter_state = filter.State();
  auto state = col->InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
    const duckdb::idx_t span = STANDARD_VECTOR_SIZE;
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    duckdb::idx_t offered = 0;
    for (duckdb::idx_t i = 0; i < span && anchor + i < kRows; i += 2) {
      sel.set_index(offered++, i);
    }
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    const auto kept =
      col->GatherFilter(state, anchor, span, sel, offered, *filter_state,
                        irs::NullCheckKind::None, out);
    std::vector<uint64_t> want;
    for (duckdb::idx_t i = 0; i < span && anchor + i < kRows; i += 2) {
      const auto v = value_of(anchor + i);
      if (!v.IsNull() && v.GetValue<int64_t>() < 100) {
        want.push_back(i);
      }
    }
    ASSERT_EQ(kept, want.size()) << "span at " << anchor;
    for (duckdb::idx_t i = 0; i < kept; ++i) {
      ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
    }
  }
}

TEST_F(ColumnReaderTest, DeferredWritersCopyRowsByDecodingThem) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 10000;
  constexpr uint32_t kRgSize = 4096;
  const ValueOf value_of = [](uint64_t g) {
    return g % 17 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                       : duckdb::Value::BIGINT(static_cast<int64_t>(g * 3));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteColumn(dir, kId, duckdb::LogicalType::BIGINT, kRows, kRgSize, value_of);
  irs::SegmentReader src = tests::OpenColReader(dir, "seg");
  const auto* source = src.Column(kId);
  ASSERT_NE(source, nullptr);
  {
    irs::ColWriter w{dir.Tracker("hot")};
    w.SetDeferredSeal(true);
    auto& cw = w.OpenColumn(kId, duckdb::LogicalType::BIGINT,
                            {.row_group_size = kRgSize});
    irs::ReadContext context{src};
    irs::ColumnSource from{*source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("hot", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "hot");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  EXPECT_EQ(col->DataBlocks().size(), (kRows + kRgSize - 1) / kRgSize);
  const auto values = ScanValues(*col, r.Ctx());
  for (uint64_t g = 0; g < kRows; ++g) {
    ASSERT_TRUE(duckdb::Value::NotDistinctFrom(values[g], value_of(g)))
      << "row " << g;
  }
}

TEST_F(ColumnReaderTest, MergesDecodeColumnsShorterThanARowGroup) {
  constexpr uint64_t kRows = duckdb::DEFAULT_ROW_GROUP_SIZE;
  constexpr uint64_t kShort = 100;
  constexpr irs::field_id kFull = 1;
  constexpr irs::field_id kSparse = 2;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("src")};
    auto& full =
      w.OpenColumn(kFull, duckdb::LogicalType::BIGINT,
                   {.row_group_size = duckdb::DEFAULT_ROW_GROUP_SIZE});
    auto& sparse =
      w.OpenColumn(kSparse, duckdb::LogicalType::BIGINT,
                   {.row_group_size = duckdb::DEFAULT_ROW_GROUP_SIZE});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(v);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        data[k] = static_cast<int64_t>((pos + k) * 7);
      }
      duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
      full.Append(v, STANDARD_VECTOR_SIZE);
      if (pos == 0) {
        sparse.Append(v, kShort);
      }
    }
    w.Commit(kRows);
    dir.Seal("src", *w.TakeReader());
  }
  const auto written =
    tests::MakeSegment(1, kRows, kRows, 0, tests::MakeCsReader(dir, "src"));
  const auto segment = written.View();
  const auto& src = written.segment->Reader();
  ASSERT_EQ(src.Column(kFull)->RowCount(), kRows);
  ASSERT_EQ(src.Column(kSparse)->RowCount(), kShort);
  const irs::SegmentView* const segments[] = {&segment};
  const auto result = MergeColumnsOf(dir, segments);
  ASSERT_TRUE(result.segment);
  const auto& r = result.segment->Reader();
  for (const auto id : {kFull, kSparse}) {
    SCOPED_TRACE(id);
    const auto* col = r.Column(id);
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->RowCount(), kRows);
    irs::ReadContext ctx{r};
    const auto values = ScanValues(*col, ctx);
    for (uint64_t g = 0; g < kRows; ++g) {
      const auto want = id == kSparse && g >= kShort
                          ? duckdb::Value{duckdb::LogicalType::BIGINT}
                          : duckdb::Value::BIGINT(static_cast<int64_t>(g * 7));
      ASSERT_TRUE(duckdb::Value::NotDistinctFrom(values[g], want))
        << "row " << g << " got " << values[g].ToString();
    }
  }
  EXPECT_EQ(r.Column(kFull)->DataBlocks().size(),
            src.Column(kFull)->DataBlocks().size());
}

TEST_F(ColumnReaderTest, OnlyColumnsWithoutListsStreamTheirFrames) {
  const duckdb::LogicalType number = duckdb::LogicalType::BIGINT;
  const duckdb::LogicalType text = duckdb::LogicalType::VARCHAR;
  const auto list = duckdb::LogicalType::LIST(text);
  const auto variant = duckdb::LogicalType::VARIANT();
  const duckdb::LogicalType streamed[] = {
    number,
    text,
    duckdb::LogicalType::STRUCT({{"a", number}, {"b", text}}),
    duckdb::LogicalType::ARRAY(text, 3),
  };
  for (const auto& type : streamed) {
    EXPECT_TRUE(irs::StreamsFrames(type)) << type.ToString();
  }
  const duckdb::LogicalType walked[] = {
    list,
    variant,
    duckdb::LogicalType::MAP(text, text),
    duckdb::LogicalType::STRUCT({{"b", text}, {"tags", list}}),
    duckdb::LogicalType::STRUCT({{"b", text}, {"any", variant}}),
    duckdb::LogicalType::TUPLE(std::vector<duckdb::LogicalType>{text, list}),
    duckdb::LogicalType::UNION({{"n", number}, {"tags", list}}),
    duckdb::LogicalType::ARRAY(list, 3),
    duckdb::LogicalType::STRUCT(
      {{"b", text}, {"c", duckdb::LogicalType::ARRAY(list, 3)}}),
  };
  for (const auto& type : walked) {
    EXPECT_FALSE(irs::StreamsFrames(type)) << type.ToString();
  }
}

TEST_F(ColumnReaderTest, RowsPushedOneAtATimeStayInTheStagedBytes) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 2 * STANDARD_VECTOR_SIZE + 1;
  const std::string blob(100, 'b');
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::ColWriter w{dir.Tracker("seg")};
  auto& cw = w.OpenColumn(kId, duckdb::LogicalType::BLOB);
  for (uint64_t row = 0; row != kRows; ++row) {
    cw.PushInStaging(row, [&](duckdb::Vector& data, duckdb::idx_t slot) {
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(data)[slot] =
        duckdb::StringVector::AddStringOrBlob(data, blob.data(), blob.size());
    });
    ASSERT_LE((row + 1) * blob.size(), cw.StagedBytes()) << "row " << row;
  }
  w.Commit(kRows);
  dir.Seal("seg", *w.TakeReader());
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto values = ScanValues(*r.Column(kId), r.Ctx());
  ASSERT_EQ(kRows, values.size());
  for (const auto& value : values) {
    ASSERT_EQ(duckdb::Value::BLOB_RAW(blob), value);
  }
}

TEST_F(ColumnReaderTest, CopiedRowsOfAColumnWithDistinctStatisticsAreCounted) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 3 * kRgSize;
  constexpr irs::field_id kId = 1;
  const ValueOf value_of = [](uint64_t g) {
    return duckdb::Value::BIGINT(static_cast<int64_t>(g % 300));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteColumn(dir, kId, duckdb::LogicalType::BIGINT, kRows, kRgSize, value_of);
  irs::SegmentReader src = tests::OpenColReader(dir, "seg");
  const auto& source = *src.Column(kId);
  {
    irs::ColWriter w{dir.Tracker("dst")};
    auto& cw = w.OpenColumn(
      kId, duckdb::LogicalType::BIGINT,
      {.row_group_size = kRgSize, .distinct = irs::DistinctStats::Exact});
    irs::ReadContext context{src};
    irs::ColumnSource from{source, context};
    ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
    w.Commit(0);
    dir.Seal("dst", *w.TakeReader());
  }
  {
    irs::ColWriter w{dir.Tracker("ref")};
    auto& cw = w.OpenColumn(
      kId, duckdb::LogicalType::BIGINT,
      {.row_group_size = kRgSize, .distinct = irs::DistinctStats::Exact});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector v{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        v.SetValue(k, value_of(pos + k));
      }
      duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
      cw.Append(v, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    dir.Seal("ref", *w.TakeReader());
  }
  irs::SegmentReader ref = tests::OpenColReader(dir, "ref");
  ASSERT_NE(ref.Column(kId)->Distinct(), nullptr);
  irs::SegmentReader r = tests::OpenColReader(dir, "dst");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_NE(col->Distinct(), nullptr);
  EXPECT_EQ(col->Distinct()->GetCount(),
            ref.Column(kId)->Distinct()->GetCount());
  const auto values = ScanValues(*col, r.Ctx());
  ASSERT_EQ(values.size(), kRows);
  for (uint64_t g = 0; g < kRows; ++g) {
    ASSERT_EQ(values[g], value_of(g)) << "row " << g;
  }
}

TEST_F(ColumnReaderTest, BlocksAreCopiedOnlyIntoTheirTypeWithoutDistinctStats) {
  constexpr uint32_t kRgSize = 4096;
  constexpr irs::field_id kId = 1;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteColumn(dir, kId, duckdb::LogicalType::BIGINT, 3 * kRgSize, kRgSize,
              [](uint64_t g) {
                return duckdb::Value::BIGINT(static_cast<int64_t>(g % 300));
              });
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  const irs::ColumnWriterOptions plain{.row_group_size = kRgSize};
  EXPECT_TRUE(
    irs::ColumnWriter::CopiesBlocks(*col, duckdb::LogicalType::BIGINT, plain));
  EXPECT_FALSE(
    irs::ColumnWriter::CopiesBlocks(*col, duckdb::LogicalType::INTEGER, plain));
  EXPECT_FALSE(irs::ColumnWriter::CopiesBlocks(
    *col, duckdb::LogicalType::BIGINT,
    {.row_group_size = kRgSize, .distinct = irs::DistinctStats::Exact}));
}

std::string ReadWithCorruptedFooter(
  const duckdb::LogicalType& type, irs::ColumnWriterOptions options,
  const ValueOf& value_of, const std::function<void(irs::ColumnMeta&)>& corrupt,
  const std::function<void(irs::SegmentReader&, const irs::ColumnReader&)>&
    read) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 2 * STANDARD_VECTOR_SIZE;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{dir.Tracker("fseg"), options.codec_params.tier};
    options.row_group_size = kRows;
    auto& cw = w.OpenColumn(kId, type, options);
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector v{type, STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        v.SetValue(k, value_of(pos + k));
      }
      duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
      cw.Append(v, STANDARD_VECTOR_SIZE);
    }
    w.Commit(kRows);
    dir.Seal("fseg", *w.TakeReader());
  }
  auto metas = dir.ReadMeta("fseg").columns;
  EXPECT_EQ(metas.size(), 1);
  if (metas.size() != 1) {
    return {};
  }
  corrupt(metas.front());
  dir.Seal("fseg", irs::SegmentMeta{.columns = std::move(metas)});
  irs::SegmentReader r = tests::OpenColReader(dir, "fseg");
  const auto* col = r.Column(kId);
  EXPECT_NE(col, nullptr);
  if (!col) {
    return {};
  }
  try {
    read(r, *col);
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.Code(), ERRCODE_INDEX_CORRUPTED) << e.what();
    return std::string{e.Message()};
  }
  return {};
}

TEST_F(ColumnReaderTest, FooterBlocksSmallerThanTheirCodecNeedsAreRejected) {
  const auto fetch = [](irs::SegmentReader& r, const irs::ColumnReader& col) {
    irs::ColumnReader::PointReader reader{r, col};
    duckdb::Vector out{col.Type(), 1};
    reader.FetchRow(1000, out, 0);
  };
  const auto scan_from = [](uint64_t row) {
    return [row](irs::SegmentReader& r, const irs::ColumnReader& col) {
      auto state = col.InitScan(r.Ctx());
      col.Skip(state, row);
      duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
      col.Scan(state, out, 100);
    };
  };
  const auto data_size = [](uint64_t size) {
    return
      [size](irs::ColumnMeta& meta) { meta.data.front().byte_size = size; };
  };
  const ValueOf numbers = [](uint64_t g) {
    return duckdb::Value::BIGINT(static_cast<int64_t>(g % 1000));
  };
  EXPECT_EQ(
    ReadWithCorruptedFooter(
      duckdb::LogicalType::BOOLEAN, {.compression = COMPRESSION_ROARING},
      [](uint64_t g) { return duckdb::Value::BOOLEAN(g % 7 == 0); },
      data_size(4), fetch),
    "Corrupted roaring segment: segment is smaller than its header");
  EXPECT_EQ(
    ReadWithCorruptedFooter(
      duckdb::LogicalType::VARCHAR, {.compression = COMPRESSION_UNCOMPRESSED},
      [](uint64_t g) { return duckdb::Value{absl::StrCat("v-", g)}; },
      data_size(4), fetch),
    "Corrupted uncompressed string segment: header exceeds the segment");
  EXPECT_EQ(ReadWithCorruptedFooter(duckdb::LogicalType::BIGINT,
                                    {.compression = COMPRESSION_UNCOMPRESSED},
                                    numbers, data_size(8), scan_from(1000)),
            "Corrupted uncompressed segment: rows exceed the segment size");
  EXPECT_EQ(
    ReadWithCorruptedFooter(duckdb::LogicalType::BIGINT,
                            {.compression = COMPRESSION_COL_DICT}, numbers,
                            data_size(irs::codecs::kNumericHeaderSize), fetch),
    "Corrupted numeric segment: header is inconsistent");
  EXPECT_EQ(
    ReadWithCorruptedFooter(
      duckdb::LogicalType::BIGINT, {.compression = COMPRESSION_BITPACKING},
      numbers, data_size(irs::codecs::kNumericHeaderSize - 1), fetch),
    "Corrupted numeric segment: segment is smaller than its header");
  EXPECT_EQ(
    ReadWithCorruptedFooter(
      duckdb::LogicalType::HUGEINT, {.compression = COMPRESSION_BITPACKING},
      [](uint64_t g) {
        return duckdb::Value::HUGEINT(
          duckdb::hugeint_t{static_cast<int64_t>(g % 3), g * 7919});
      },
      data_size(8), fetch),
    "Corrupted numeric segment: segment is smaller than its header");
  EXPECT_EQ(
    ReadWithCorruptedFooter(
      duckdb::LogicalType::HUGEINT, {.compression = COMPRESSION_COL_DICT},
      [](uint64_t g) {
        return duckdb::Value::HUGEINT(
          duckdb::hugeint_t{static_cast<int64_t>(g % 3), g % 50 * 7919});
      },
      data_size(8), fetch),
    "Corrupted numeric segment: segment is smaller than its header");
  EXPECT_EQ(ReadWithCorruptedFooter(
              duckdb::LogicalType::DOUBLE, {.compression = COMPRESSION_ALP},
              [](uint64_t g) {
                return duckdb::Value::DOUBLE(static_cast<double>(g % 1000) / 8);
              },
              data_size(2), fetch),
            "Corrupted ALP segment: metadata ends before the segment header");
  EXPECT_EQ(ReadWithCorruptedFooter(
              duckdb::LogicalType::BIGINT,
              {.compression = COMPRESSION_BITPACKING}, numbers,
              [](irs::ColumnMeta& meta) {
                meta.data.front().tuple_count =
                  uint64_t{std::numeric_limits<uint32_t>::max()} + 1;
              },
              fetch),
            "Corrupted numeric segment: header is inconsistent");
  const tests::ScopedSetting forced{"force_compression",
                                    duckdb::Value{"uncompressed"}};
  EXPECT_EQ(
    ReadWithCorruptedFooter(
      duckdb::LogicalType::BIGINT, {},
      [](uint64_t g) {
        return g % 3 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                          : duckdb::Value::BIGINT(static_cast<int64_t>(g));
      },
      [](irs::ColumnMeta& meta) {
        ASSERT_FALSE(meta.validity.empty());
        ASSERT_EQ(meta.validity.front().codec->type, COMPRESSION_UNCOMPRESSED);
        meta.validity.front().byte_size = 8;
      },
      fetch),
    "Corrupted validity segment: rows exceed the segment size");
}

TEST_F(ColumnReaderTest, Fsst12BlocksWithoutTheirSharedSymbolTableAreRejected) {
  const auto lost = [](irs::ColumnMeta& meta) {
    for (auto& block : meta.data) {
      ASSERT_NE(block.shared_size, 0);
      block.shared_offset = 0;
      block.shared_size = 0;
    }
  };
  const ValueOf urls = [](uint64_t g) {
    return duckdb::Value{absl::StrCat("https://example.org/", g % 977, "/item/",
                                      (g * 7919) % 100003)};
  };
  const irs::ColumnWriterOptions fsst12{.compression = COMPRESSION_COL_FSST12};
  EXPECT_EQ(ReadWithCorruptedFooter(
              duckdb::LogicalType::VARCHAR, fsst12, urls, lost,
              [](irs::SegmentReader& r, const irs::ColumnReader& col) {
                auto state = col.InitScan(r.Ctx());
                duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
                col.Scan(state, out, STANDARD_VECTOR_SIZE);
              }),
            "Corrupted text segment: entry is inconsistent");
  EXPECT_EQ(ReadWithCorruptedFooter(
              duckdb::LogicalType::VARCHAR, fsst12, urls, lost,
              [](irs::SegmentReader& r, const irs::ColumnReader& col) {
                irs::ColumnReader::PointReader reader{r, col};
                duckdb::Vector out{col.Type(), 1};
                reader.FetchRow(3, out, 0);
              }),
            "Corrupted text segment: front coding is inconsistent");
  EXPECT_EQ(ReadWithCorruptedFooter(
              duckdb::LogicalType::VARCHAR, fsst12, urls, lost,
              [](irs::SegmentReader& r, const irs::ColumnReader& col) {
                irs::ColumnReader::PointReader reader{r, col};
                duckdb::Vector out{col.Type(), 1};
                reader.FetchRow(0, out, 0);
              }),
            "Corrupted text segment: entry is inconsistent");
}

TEST_F(ColumnReaderTest,
       Fsst12BlocksThatDisagreeOnTheSizeOfTheirSharedTableAreRejected) {
  const ValueOf urls = [](uint64_t g) {
    return duckdb::Value{absl::StrCat("https://example.org/", g % 977, "/item/",
                                      (g * 7919) % 100003)};
  };
  const irs::ColumnWriterOptions fsst12{
    .compression = COMPRESSION_COL_FSST12,
    .codec_params = {.segment_target = 16 * 1024},
  };
  EXPECT_EQ(ReadWithCorruptedFooter(
              duckdb::LogicalType::VARCHAR, fsst12, urls,
              [](irs::ColumnMeta& meta) {
                ASSERT_GE(meta.data.size(), 2);
                auto& second = meta.data[1];
                ASSERT_NE(second.shared_size, 0);
                ASSERT_EQ(second.shared_offset, meta.data[0].shared_offset);
                ASSERT_EQ(second.shared_size, meta.data[0].shared_size);
                --second.shared_size;
              },
              [](irs::SegmentReader& r, const irs::ColumnReader& col) {
                auto state = col.InitScan(r.Ctx());
                for (uint64_t pos = 0; pos < col.RowCount();
                     pos += STANDARD_VECTOR_SIZE) {
                  duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
                  col.Scan(state, out,
                           std::min<uint64_t>(col.RowCount() - pos,
                                              STANDARD_VECTOR_SIZE));
                }
              }),
            "Corrupted text segment: symbol table is inconsistent");
}

TEST_F(ColumnReaderTest,
       BitsetValidityWithAWholeValidWordScansIntoFreshVectors) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 3 * STANDARD_VECTOR_SIZE;
  const ValueOf value_of = [](uint64_t g) {
    return g % STANDARD_VECTOR_SIZE >= 64 && g % 2 == 0
             ? duckdb::Value{duckdb::LogicalType::BIGINT}
             : duckdb::Value::BIGINT(static_cast<int64_t>(g * 5));
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{"roaring"}};
    WriteColumn(dir, kId, duckdb::LogicalType::BIGINT, kRows, 4096, value_of);
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_NE(col->Validity(), nullptr);
  ASSERT_EQ(col->Validity()->DataBlocks().front().codec->type,
            COMPRESSION_ROARING);
  const auto values = ScanValues(*col, r.Ctx());
  ASSERT_EQ(values.size(), kRows);
  for (uint64_t g = 0; g < kRows; ++g) {
    ASSERT_TRUE(duckdb::Value::NotDistinctFrom(values[g], value_of(g)))
      << "row " << g << " got " << values[g].ToString();
  }
}

TEST_F(ColumnReaderTest, ListProbesOfOnlyNullListsKeepTheirValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kChunks = 10;
  constexpr uint64_t kRows = kChunks * STANDARD_VECTOR_SIZE;
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  const ValueOf value_of = [&](uint64_t g) {
    if (g / STANDARD_VECTOR_SIZE == 8 && g % STANDARD_VECTOR_SIZE < 600) {
      return duckdb::Value{type};
    }
    return duckdb::Value::LIST(
      duckdb::LogicalType::VARCHAR,
      {duckdb::Value{absl::StrCat("u-", g)}, duckdb::Value{"v"}});
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteColumn(dir, kId, type, kRows, 32768, value_of);
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  const auto values = ScanValues(*col, r.Ctx());
  ASSERT_EQ(values.size(), kRows);
  for (uint64_t g = 0; g < kRows; ++g) {
    ASSERT_TRUE(duckdb::Value::NotDistinctFrom(values[g], value_of(g)))
      << "row " << g << " got " << values[g].ToString();
  }
}

TEST_F(ColumnReaderTest, RangeFiltersOnSortedLz4DictionariesMatchTheValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 9000;
  const auto mix = [](uint64_t z) {
    z += 0x9E3779B97F4A7C15ULL;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  };
  const auto clustered = [&](uint64_t k) {
    std::string s;
    for (uint64_t i = 0; i < 12; ++i) {
      absl::StrAppend(&s, absl::Hex(mix(k / 4 * 16 + i), absl::kZeroPad16));
    }
    return absl::StrCat(s, "/", k % 4);
  };
  const ValueOf value_of = [&](uint64_t g) {
    return g % 13 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                       : duckdb::Value{clustered(mix(g) % 4000)};
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{"dict_lz4"}};
    WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, 4096, value_of);
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  for (size_t block = 0; block != col->DataBlocks().size(); ++block) {
    ASSERT_EQ(col->DataBlocks()[block].codec->type, COMPRESSION_DICT_LZ4);
    const auto segment = col->OpenSegment(block, r.Ctx());
    const auto info = segment->function.get_segment_info(*segment);
    ASSERT_EQ(info.at("sorted"), "true") << "block " << block;
  }
  using Cmp = duckdb::ExpressionType;
  for (const auto cmp :
       {Cmp::COMPARE_LESSTHAN, Cmp::COMPARE_GREATERTHANOREQUALTO}) {
    SCOPED_TRACE(duckdb::ExpressionTypeToString(cmp));
    const std::string bound = clustered(2001);
    const auto filter = tests::Compared(cmp, duckdb::Value{bound});
    const auto filter_state = filter.State();
    auto state = col->InitScan(r.Ctx());
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
      const auto span =
        std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t i = 0; i < span; ++i) {
        sel.set_index(i, i);
      }
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      const auto kept =
        col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                          irs::NullCheckKind::None, out);
      std::vector<uint64_t> want;
      for (duckdb::idx_t i = 0; i < span; ++i) {
        const auto v = value_of(anchor + i);
        if (v.IsNull()) {
          continue;
        }
        const auto s = v.GetValue<std::string>();
        if (cmp == Cmp::COMPARE_LESSTHAN ? s < bound : s >= bound) {
          want.push_back(i);
        }
      }
      ASSERT_EQ(kept, want.size()) << "span at " << anchor;
      for (duckdb::idx_t i = 0; i < kept; ++i) {
        ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
      }
    }
  }
}

TEST_F(ColumnReaderTest,
       RangeFiltersOnASortedLz4DictionaryDecodedByAScanMatchTheValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 2 * STANDARD_VECTOR_SIZE;
  const auto mix = [](uint64_t z) {
    z += 0x9E3779B97F4A7C15ULL;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  };
  const auto clustered = [&](uint64_t k) {
    std::string s;
    for (uint64_t i = 0; i < 12; ++i) {
      absl::StrAppend(&s, absl::Hex(mix(k / 4 * 16 + i), absl::kZeroPad16));
    }
    return absl::StrCat(s, "/", k % 4);
  };
  const ValueOf value_of = [&](uint64_t g) {
    return g % 13 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                       : duckdb::Value{clustered(mix(g) % 4000)};
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{"dict_lz4"}};
    WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, kRows, value_of);
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().front().tuple_count, STANDARD_VECTOR_SIZE);
  for (size_t block = 0; block != col->DataBlocks().size(); ++block) {
    ASSERT_EQ(col->DataBlocks()[block].codec->type, COMPRESSION_DICT_LZ4);
    const auto segment = col->OpenSegment(block, r.Ctx());
    const auto info = segment->function.get_segment_info(*segment);
    ASSERT_EQ(info.at("sorted"), "true") << "block " << block;
  }
  using Cmp = duckdb::ExpressionType;
  for (const auto cmp :
       {Cmp::COMPARE_LESSTHAN, Cmp::COMPARE_GREATERTHANOREQUALTO}) {
    SCOPED_TRACE(duckdb::ExpressionTypeToString(cmp));
    const std::string bound = clustered(2001);
    const auto filter = tests::Compared(cmp, duckdb::Value{bound});
    const auto filter_state = filter.State();
    auto state = col->InitScan(r.Ctx());
    duckdb::Vector scanned{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    ASSERT_EQ(col->Scan(state, scanned, STANDARD_VECTOR_SIZE),
              STANDARD_VECTOR_SIZE);
    for (uint64_t g = 0; g < STANDARD_VECTOR_SIZE; ++g) {
      const auto got = scanned.GetValue(g);
      const auto want = value_of(g);
      ASSERT_EQ(got.IsNull(), want.IsNull()) << "row " << g;
      if (!want.IsNull()) {
        ASSERT_EQ(got.GetValue<std::string>(), want.GetValue<std::string>())
          << "row " << g;
      }
    }
    constexpr uint64_t kAnchor = STANDARD_VECTOR_SIZE;
    constexpr duckdb::idx_t kSpan = STANDARD_VECTOR_SIZE;
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i < kSpan; ++i) {
      sel.set_index(i, i);
    }
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    const auto kept =
      col->GatherFilter(state, kAnchor, kSpan, sel, kSpan, *filter_state,
                        irs::NullCheckKind::None, out);
    std::vector<uint64_t> want;
    for (duckdb::idx_t i = 0; i < kSpan; ++i) {
      const auto v = value_of(kAnchor + i);
      if (v.IsNull()) {
        continue;
      }
      const auto s = v.GetValue<std::string>();
      if (cmp == Cmp::COMPARE_LESSTHAN ? s < bound : s >= bound) {
        want.push_back(i);
      }
    }
    ASSERT_FALSE(want.empty());
    ASSERT_EQ(kept, want.size());
    for (duckdb::idx_t i = 0; i < kept; ++i) {
      ASSERT_EQ(sel.get_index(i), want[i]);
      ASSERT_EQ(out.GetValue(want[i]).GetValue<std::string>(),
                value_of(kAnchor + want[i]).GetValue<std::string>());
    }
  }
}

TEST_F(ColumnReaderTest, FooterTextBlocksSmallerThanTheirHeaderAreRejected) {
  EXPECT_EQ(ReadWithCorruptedFooter(
              duckdb::LogicalType::VARCHAR, {.compression = COMPRESSION_ZSTD},
              [](uint64_t g) {
                return duckdb::Value{absl::StrCat("text-", g % 300, "-value")};
              },
              [](irs::ColumnMeta& meta) { meta.data.front().byte_size = 16; },
              [](irs::SegmentReader& r, const irs::ColumnReader& col) {
                irs::ColumnReader::PointReader reader{r, col};
                duckdb::Vector out{col.Type(), 1};
                reader.FetchRow(10, out, 0);
              }),
            "Corrupted text segment: segment is smaller than its header");
}

TEST_F(ColumnReaderTest, ListGathersAcrossDictionariesOfSeveralEndsBlocks) {
  constexpr uint64_t kChunk = STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 50 * kChunk;
  constexpr uint64_t kFresh = 1792;
  constexpr irs::field_id kId = 46;
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
  const auto mix = [](uint64_t z) {
    z += 0x9E3779B97F4A7C15ULL;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  };
  const irs::containers::FlatHashMap<uint64_t, uint64_t> repeats{
    {47 * kChunk + kFresh + 50, 1000},   {47 * kChunk + kFresh + 51, 1003},
    {48 * kChunk + kFresh + 100, 69990}, {48 * kChunk + kFresh + 101, 75000},
    {49 * kChunk + kFresh + 100, 70000}, {49 * kChunk + kFresh + 101, 70001},
    {49 * kChunk + kFresh + 102, 70002}, {49 * kChunk + kFresh + 103, 70003},
    {49 * kChunk + kFresh + 120, 69000}, {49 * kChunk + kFresh + 121, 69001},
    {49 * kChunk + kFresh + 122, 69002},
  };
  std::vector<uint64_t> code(kRows);
  std::vector<uint64_t> row_of;
  for (uint64_t r = 0; r < kRows; ++r) {
    if (r % kChunk < kFresh) {
      code[r] = row_of.size();
      row_of.push_back(r);
    } else if (const auto it = repeats.find(r); it != repeats.end()) {
      code[r] = it->second;
    } else {
      code[r] = mix(r) % row_of.size();
    }
  }
  ASSERT_GT(row_of.size(), 85710u);
  const ValueOf value_of = [&](uint64_t r) {
    return duckdb::Value::LIST(
      duckdb::LogicalType::INTEGER,
      {duckdb::Value::INTEGER(static_cast<int32_t>(code[r]))});
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    const tests::ScopedSetting forced{"force_compression",
                                      duckdb::Value{"uncompressed"}};
    WriteColumn(dir, kId, type, kRows, duckdb::DEFAULT_ROW_GROUP_SIZE,
                value_of);
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  size_t ends_blocks = 0;
  col->VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    if (sub.index == 2) {
      ends_blocks = sub.column.DataBlocks().size();
    }
  });
  ASSERT_GE(ends_blocks, 3u);
  auto state = col->InitScan(r.Ctx());
  const auto gather = [&](const std::vector<uint64_t>& rows) {
    const auto anchor = rows.front();
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (size_t i = 0; i < rows.size(); ++i) {
      sel.set_index(i, rows[i] - anchor);
    }
    duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
    col->GatherScatter(state, anchor, sel, rows.size(), out, 0);
    for (size_t i = 0; i < rows.size(); ++i) {
      ASSERT_EQ(out.GetValue(i).ToString(), value_of(rows[i]).ToString())
        << "row " << rows[i];
    }
  };
  std::vector<uint64_t> spread;
  for (uint64_t k = 0; k < 40; ++k) {
    spread.push_back(row_of[80640 + 130 * k]);
  }
  ASSERT_NO_FATAL_FAILURE(gather(spread));
  ASSERT_NO_FATAL_FAILURE(
    gather({47 * kChunk + kFresh + 50, 47 * kChunk + kFresh + 51}));
  ASSERT_NO_FATAL_FAILURE(
    gather({48 * kChunk + kFresh + 100, 48 * kChunk + kFresh + 101}));
  ASSERT_NO_FATAL_FAILURE(
    gather({49 * kChunk + kFresh + 100, 49 * kChunk + kFresh + 101,
            49 * kChunk + kFresh + 102, 49 * kChunk + kFresh + 103}));
  ASSERT_NO_FATAL_FAILURE(
    gather({49 * kChunk + kFresh + 120, 49 * kChunk + kFresh + 121,
            49 * kChunk + kFresh + 122}));
  ExpectVariantValuesEqual(
    [&] {
      std::vector<duckdb::Value> all;
      for (uint64_t row = 0; row < kRows; ++row) {
        all.push_back(value_of(row));
      }
      return all;
    }(),
    ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnReaderTest, AFieldlessStructKeepsTheRowsOfItsValidityOnly) {
  const auto type =
    duckdb::LogicalType::STRUCT(duckdb::child_list_t<duckdb::LogicalType>{});
  const auto open = [&](uint64_t rows) {
    irs::ColumnMeta meta;
    meta.id = 9;
    meta.type = type;
    if (rows != 0) {
      const duckdb::LogicalType validity{duckdb::LogicalTypeId::VALIDITY};
      meta.validity.push_back(irs::ColumnBlockMeta{
        .statistics = duckdb::BaseStatistics::CreateEmpty(validity),
        .tuple_count = rows,
        .codec =
          irs::codecs::GetCodec(COMPRESSION_EMPTY, validity.InternalType()),
      });
    }
    irs::SegmentMeta footer;
    footer.columns.push_back(std::move(meta));
    return std::make_unique<irs::SegmentReader>(nullptr, std::move(footer));
  };
  const auto with = open(100);
  ASSERT_NE(with->Column(9), nullptr);
  EXPECT_EQ(with->Column(9)->RowCount(), 100);
  EXPECT_NE(with->Column(9)->Validity(), nullptr);
  const auto without = open(0);
  ASSERT_NE(without->Column(9), nullptr);
  EXPECT_EQ(without->Column(9)->RowCount(), 0);
  EXPECT_EQ(without->Column(9)->Validity(), nullptr);
}

TEST_F(ColumnReaderTest, ListsWhoseElementsArriveAsADictionaryKeepTheirValues) {
  constexpr irs::field_id kId = 48;
  constexpr uint64_t kRows = 8 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kPool = 16;
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  const auto element = [](uint64_t k) {
    return absl::StrCat("an element longer than an inlined string ", k);
  };
  const auto first = [](uint64_t g) { return g % kPool; };
  const auto second = [](uint64_t g) { return g / kPool % kPool; };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<duckdb::Value> expected;
  {
    irs::ColWriter w{dir.Tracker("seg")};
    auto& cw = w.OpenColumn(kId, type, {.row_group_size = kRows});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector lists{type, STANDARD_VECTOR_SIZE};
      duckdb::ListVector::Reserve(lists, 2 * STANDARD_VECTOR_SIZE);
      auto& child = duckdb::ListVector::GetChildMutable(lists);
      for (uint64_t k = 0; k < kPool; ++k) {
        child.SetValue(k, duckdb::Value{element(k)});
      }
      duckdb::SelectionVector picks{2 * STANDARD_VECTOR_SIZE};
      auto* entries =
        duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(lists);
      for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
        const auto g = pos + i;
        picks.set_index(2 * i, first(g));
        picks.set_index(2 * i + 1, second(g));
        entries[i] = {2 * i, 2};
        expected.push_back(duckdb::Value::LIST(
          duckdb::LogicalType::VARCHAR, {duckdb::Value{element(first(g))},
                                         duckdb::Value{element(second(g))}}));
      }
      child.Slice(picks, 2 * STANDARD_VECTOR_SIZE);
      ASSERT_EQ(child.GetVectorType(), duckdb::VectorType::DICTIONARY_VECTOR);
      duckdb::ListVector::SetListSize(lists, 2 * STANDARD_VECTOR_SIZE);
      duckdb::FlatVector::SetSize(lists, STANDARD_VECTOR_SIZE);
      cw.Append(lists, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    dir.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  EXPECT_LT(col->Child()->RowCount(), 2 * kRows);
  ExpectVariantValuesEqual(expected, ScanValues(*col, r.Ctx()));
}

TEST_F(ColumnReaderTest, ManyShapesAreFetchedAsTheyAreScanned) {
  constexpr irs::field_id kId = 50;
  constexpr uint64_t kMany = 9000;
  constexpr uint64_t kFew = 600;
  constexpr uint32_t kRowGroup = 4096;
  const auto type = duckdb::LogicalType::GEOMETRY();
  const auto line = [](uint64_t row, uint64_t corners) {
    std::string text = "(";
    for (uint64_t at = 0; at != corners; ++at) {
      absl::StrAppend(&text, at == 0 ? "" : ", ", row + at, ".5 ",
                      (row * 7 + at * at) % 1000);
    }
    return text + ")";
  };
  const auto ring = [](uint64_t x, uint64_t size) {
    return absl::StrCat("(", x, " 0, ", x + size, " 0, ", x + size, " ", size,
                        ", ", x, " 0)");
  };
  struct Kind {
    std::string_view name;
    std::function<std::string(uint64_t)> text_of;
    uint64_t rows = kMany;
  };
  const Kind kinds[]{
    {"points",
     [](uint64_t row) { return absl::StrCat("POINT(", row, ".25 2)"); }},
    {"points with nulls",
     [](uint64_t row) {
       return row % 5 == 0    ? std::string{}
              : row % 11 == 0 ? "POINT EMPTY"
                              : absl::StrCat("POINT(", row, ".25 2)");
     }},
    {"lines",
     [&](uint64_t row) {
       return row % 13 == 0   ? std::string{}
              : row % 17 == 0 ? "LINESTRING EMPTY"
                              : "LINESTRING" + line(row, 2 + row % 90);
     }},
    {"repeated lines",
     [&](uint64_t row) { return "LINESTRING" + line(row % 4, 5); }},
    {"areas",
     [&](uint64_t row) {
       return absl::StrCat("POLYGON(", ring(row, 9),
                           row % 3 == 0 ? ", " + ring(row + 2, 3) : "", ")");
     }},
    {"areas of several parts",
     [&](uint64_t row) {
       return absl::StrCat("MULTIPOLYGON((", ring(row, 9), ")",
                           row % 3 == 0 ? ", (" + ring(row + 20, 3) + ")" : "",
                           ")");
     }},
    {"everything",
     [&](uint64_t row) {
       return row % 4 == 0   ? absl::StrCat("POINT(", row, " 2)")
              : row % 4 == 1 ? "LINESTRING" + line(row, 3)
              : row % 4 == 2
                ? absl::StrCat("GEOMETRYCOLLECTION(POINT(", row, " 1))")
                : absl::StrCat("POLYGON(", ring(row, 4), ")");
     }},
    {"long lines",
     [&](uint64_t row) {
       return row % 13 == 0   ? std::string{}
              : row % 17 == 0 ? "LINESTRING EMPTY"
                              : "LINESTRING" + line(row, 100 + row % 2500);
     },
     kFew},
    {"areas with many rings",
     [&](uint64_t row) {
       auto rings = ring(row, 99);
       for (uint64_t at = 0; row % 3 == 0 && at != 30 + row % 20; ++at) {
         absl::StrAppend(&rings, ", ", ring(row + 2 * at, 1));
       }
       return absl::StrCat("POLYGON(", rings, ")");
     },
     kFew},
    {"areas with long rings",
     [&](uint64_t row) {
       auto long_ring = line(row, 400 + row % 300);
       long_ring.pop_back();
       absl::StrAppend(&long_ring, ", ", row, ".5 ", (row * 7) % 1000, ")");
       return absl::StrCat("POLYGON(", long_ring,
                           row % 3 == 0 ? ", " + long_ring : "", ")");
     },
     kFew},
  };
  for (const int64_t least : {int64_t{0}, int64_t{-1}}) {
    const tests::ScopedSetting shredding{"geometry_minimum_shredding_size",
                                         duckdb::Value::BIGINT(least)};
    for (const auto& [name, text_of, rows_stored] : kinds) {
      SCOPED_TRACE(absl::StrCat(name, " ", least));
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      std::vector<duckdb::Value> expected;
      WriteColumn(dir, kId, type, rows_stored, kRowGroup, [&](uint64_t row) {
        const auto text = text_of(row);
        auto& value = expected.emplace_back(type);
        if (!text.empty()) {
          duckdb::StringHeap heap;
          duckdb::ShapeError error;
          const auto parsed = duckdb::Geometry::FromText(
            duckdb::string_t::Unsafe(text), heap, error);
          EXPECT_TRUE(parsed) << error.message;
          value = duckdb::Value::GEO(parsed->shape.AsView(), type);
        }
        return value;
      });
      const irs::SegmentReader reader = tests::OpenColReader(dir, "seg");
      const auto& column = *reader.Column(kId);
      irs::ColumnReader::PointReader points{reader, column};
      std::mt19937 random{83};
      for (const uint32_t apart : {1, 2, 9, 70, 700}) {
        for (uint64_t from = 0; from < rows_stored;) {
          std::vector<irs::doc_id_t> rows;
          while (rows.size() != STANDARD_VECTOR_SIZE / 2 &&
                 from < rows_stored) {
            rows.push_back(static_cast<irs::doc_id_t>(from));
            from += 1 + random() % apart;
          }
          constexpr duckdb::idx_t kOffset = 3;
          duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
          points.FetchRows(rows, out, kOffset);
          for (size_t i = 0; i != rows.size(); ++i) {
            ASSERT_TRUE(duckdb::Value::NotDistinctFrom(
              expected[rows[i]], out.GetValue(kOffset + i)))
              << rows[i] << " " << expected[rows[i]].ToString() << " "
              << out.GetValue(kOffset + i).ToString();
          }
        }
      }
    }
  }
}

TEST_F(ColumnReaderTest, AGeometryColumnKnowsTheCornersOfItsRows) {
  constexpr irs::field_id kId = 49;
  constexpr uint64_t kRows = 5000;
  constexpr uint32_t kRowGroup = 4096;
  const tests::ScopedSetting always_shredded{"geometry_minimum_shredding_size",
                                             duckdb::Value::BIGINT(0)};
  const auto type = duckdb::LogicalType::GEOMETRY();
  const auto corners_of = [&](auto&& text_of) {
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    WriteColumn(dir, kId, type, kRows, kRowGroup, [&](uint64_t row) {
      duckdb::StringHeap heap;
      duckdb::ShapeError error;
      const std::string text = text_of(row);
      const auto parsed =
        duckdb::Geometry::FromText(duckdb::string_t::Unsafe(text), heap, error);
      EXPECT_TRUE(parsed) << error.message;
      return duckdb::Value::GEO(parsed->shape.AsView(), type);
    });
    const irs::SegmentReader reader = tests::OpenColReader(dir, "seg");
    const auto* shapes = reader.Column(kId)->ShreddedGeometry();
    return shapes ? shapes->CornersPerRow() : 0;
  };
  EXPECT_DOUBLE_EQ(1, corners_of([](uint64_t row) {
                     return absl::StrCat("POINT(", row, " 2)");
                   }));
  EXPECT_DOUBLE_EQ(4, corners_of([](uint64_t row) {
                     return absl::StrCat("LINESTRING(", row, " 0, 1 1, 2 ", row,
                                         ", 3 5)");
                   }));
  EXPECT_DOUBLE_EQ(9, corners_of([](uint64_t row) {
                     return absl::StrCat("POLYGON((0 0, ", row + 10,
                                         " 0, 10 10, 0 10, 0 0), ",
                                         "(1 1, 2 1, 2 ", row + 2, ", 1 1))");
                   }));
  EXPECT_DOUBLE_EQ(3, corners_of([](uint64_t row) {
                     return row % 2 == 0
                              ? absl::StrCat("POINT(", row, " 2)")
                              : absl::StrCat("LINESTRING(", row,
                                             " 0, 1 1, 2 2, 3 3, 4 4)");
                   }));
}

}  // namespace
