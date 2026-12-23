////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <gtest/gtest.h>

#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_writer.hpp>
#include <iresearch/formats/column/norm_reader.hpp>
#include <iresearch/formats/column/norm_writer.hpp>
#include <iresearch/formats/column/norms_writer.hpp>
#include <iresearch/formats/index/index_writer.hpp>
#include <iresearch/formats/norm_reader_impl.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment_reader.hpp>

#include "formats/column/test_cs_helpers.hpp"
#include "index/merge/support/live_bytes.hpp"
#include "index_dir.hpp"
#include "memory_output.hpp"
#include "tests_shared.hpp"

namespace {

class NormColumnTest : public ::testing::Test {
 protected:
  duckdb::DatabaseInstance& Db() { return ::irs::Runtime::Get().Db(); }
};

bool HasNormFile(const tests::IndexDir& dir, std::string_view segment_name) {
  return dir.Has(irs::FileName(segment_name, irs::kNormExt));
}

void AssertNormReads(const irs::NormColumnReader& col,
                     const std::vector<uint32_t>& expected) {
  ASSERT_EQ(col.RowCount(), expected.size());
  uint64_t sum = 0;
  for (const auto value : expected) {
    sum += value;
  }
  EXPECT_EQ(col.Sum(), sum);

  std::vector<uint32_t> decoded;
  for (size_t r = 0; r < col.RegionCount(); ++r) {
    const auto& region = col.Region(r);
    const auto first = region.first_doc;
    decoded.assign(region.end_doc - region.first_doc, 0);
    col.Decode(region.first_doc, decoded.size(), decoded.data());
    for (size_t i = 0; i < decoded.size(); ++i) {
      ASSERT_EQ(decoded[i], expected[first + i]) << "r=" << r << " i=" << i;
    }
  }

  const auto doc = [](uint64_t row) -> irs::doc_id_t { return row; };
  auto reader = irs::MakePersistedNormReader(col);
  ASSERT_NE(nullptr, reader);
  for (uint64_t i = 0; i < expected.size(); ++i) {
    ASSERT_EQ(reader->Get(doc(i)), expected[i]) << "i=" << i;
  }

  std::array<irs::doc_id_t, irs::kPostingBlock> block_docs;
  std::array<uint32_t, irs::PostingNorms::extent> block_values;
  std::vector<irs::byte_type> bit_bytes;
  const auto bits_of = [&] {
    const auto origin = block_docs.front() & ~irs::doc_id_t{63};
    const uint32_t count = (block_docs.back() - origin) / 64 + 1;
    bit_bytes.assign(count * sizeof(uint64_t), 0);
    for (const auto d : block_docs) {
      const uint32_t bit = d - origin;
      bit_bytes[bit / 8] |= static_cast<irs::byte_type>(1U << (bit % 8));
    }
    return irs::PostingBits{
      .words = bit_bytes.data(), .count = count, .origin = origin};
  };
  const auto assert_block = [&](uint64_t first) {
    reader->GetPostingBlock(block_docs, block_values, irs::doc_limits::kInvalid,
                            {});
    for (size_t i = 0; i < block_docs.size(); ++i) {
      ASSERT_EQ(block_values[i], expected[block_docs[i]])
        << "first=" << first << " i=" << i;
    }
    block_values.fill(0);
    reader->GetPostingBlock(block_docs, block_values, irs::doc_limits::kInvalid,
                            bits_of());
    for (size_t i = 0; i < block_docs.size(); ++i) {
      ASSERT_EQ(block_values[i], expected[block_docs[i]])
        << "bits first=" << first << " i=" << i;
    }
  };
  for (uint64_t first = 0; first + block_docs.size() <= expected.size();
       first += 100) {
    for (size_t i = 0; i < block_docs.size(); ++i) {
      block_docs[i] = doc(first + i);
    }
    assert_block(first);
  }
  for (const uint64_t gap : {2, 3, 5}) {
    for (uint64_t first = 0;
         first + (block_docs.size() - 1) * gap < expected.size();
         first += 700) {
      for (size_t i = 0; i < block_docs.size(); ++i) {
        block_docs[i] = doc(first + i * gap);
      }
      assert_block(first);
    }
  }

  std::array<irs::doc_id_t, irs::kScoreBlock> score_docs;
  std::array<uint32_t, irs::kScoreBlock> score_values;
  for (uint64_t first = 0; first + 3 * score_docs.size() <= expected.size();
       first += 250) {
    for (size_t i = 0; i < score_docs.size(); ++i) {
      score_docs[i] = doc(first + 3 * i);
    }
    reader->GetScoreBlock(score_docs, score_values);
    for (size_t i = 0; i < score_docs.size(); ++i) {
      ASSERT_EQ(score_values[i], expected[first + 3 * i])
        << "first=" << first << " i=" << i;
    }
  }

  constexpr uint64_t kDense = 192;
  constexpr uint64_t kStride = 5;
  for (uint64_t first = 0;
       first + kDense + (block_docs.size() - kDense) * kStride <=
       expected.size();
       first += 1000) {
    for (size_t i = 0; i < block_docs.size(); ++i) {
      block_docs[i] =
        doc(first + (i < kDense ? i : kDense + (i - kDense) * kStride));
    }
    assert_block(first);
  }

  std::vector<irs::doc_id_t> run_docs(37);
  std::vector<uint32_t> run_values(run_docs.size());
  for (uint64_t first = 0; first + run_docs.size() <= expected.size();
       first += 333) {
    for (size_t i = 0; i < run_docs.size(); ++i) {
      run_docs[i] = doc(first + i);
    }
    reader->Get(run_docs, run_values);
    for (size_t i = 0; i < run_docs.size(); ++i) {
      ASSERT_EQ(run_values[i], expected[first + i])
        << "first=" << first << " i=" << i;
    }
  }

  std::vector<irs::doc_id_t> sparse_docs;
  for (uint64_t i = 0; i < expected.size(); ++i) {
    if (expected[i] > 255 || i % 97 == 0) {
      sparse_docs.push_back(doc(i));
    }
  }
  std::vector<uint32_t> sparse_values(sparse_docs.size());
  reader->Get(sparse_docs, sparse_values);
  for (size_t i = 0; i < sparse_docs.size(); ++i) {
    ASSERT_EQ(sparse_values[i], expected[sparse_docs[i]])
      << "doc=" << sparse_docs[i];
  }
}

}  // namespace

TEST_F(NormColumnTest, Ctor) {
  // Fresh writer + fresh norm column => Id matches, RowCount == 0.
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  {
    irs::SegmentNormsWriter w{dir.Tracker("ctor_seg")};
    auto& nw = w.Open(/*id=*/1, /*row_group_size=*/128);
    EXPECT_EQ(nw.Id(), 1);
    EXPECT_EQ(nw.RowCount(), 0u);

    // RowCount advances on Append.
    nw.Append(0, /*value=*/3);
    EXPECT_EQ(nw.RowCount(), 1u);

    // Append a few more; RowCount tracks the high-water row.
    nw.Append(1, 5);
    nw.Append(2, 7);
    EXPECT_EQ(nw.RowCount(), 3u);
  }
  dir.Tracker("ctor_seg").Remove();
  EXPECT_FALSE(HasNormFile(dir, "ctor_seg"));
}

TEST_F(NormColumnTest, FlushEmpty) {
  // --- (1) Rollback path on a norm-only writer ----------------------------
  {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    {
      irs::SegmentNormsWriter w{dir.Tracker("flush_empty_rb")};
      auto& nw = w.Open(/*id=*/3, /*row_group_size=*/128);
      EXPECT_EQ(nw.RowCount(), 0u);
    }
    dir.Tracker("flush_empty_rb").Remove();
    EXPECT_FALSE(HasNormFile(dir, "flush_empty_rb"));
  }

  // --- (2) Commit-with-zero-padding produces a 0-row group ---------------
  // Writer::Commit pads the norm column to target_row before flushing; a
  // typed column with one row + an unused norm column => the .col file
  // exists, the typed column has one row, the norm column has one
  // implicit zero-padded row (NonZeroCount == 0, Sum == 0).
  {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    std::unique_ptr<irs::SegmentReader> index;
    {
      irs::ColWriter w{Db(), dir.Tracker("flush_empty_typed")};
      irs::SegmentNormsWriter norms{dir.Tracker("flush_empty_typed")};
      norms.Open(/*id=*/3, /*row_group_size=*/128);
      auto& cw = w.OpenColumn(/*id=*/1, duckdb::LogicalType::BIGINT);
      duckdb::Vector v{duckdb::LogicalType::BIGINT, 1};
      duckdb::FlatVector::GetDataMutable<int64_t>(v)[0] = 42;
      duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
      cw.Append(0, v, 1);
      w.Commit(/*target_row=*/1);
      irs::IndexWriter idx{dir.Tracker("flush_empty_typed")};
      dir.Seal("flush_empty_typed", *w.TakeReader(),
               idx.Commit({}, norms.Commit(1)).meta);
      index = dir.OpenIndex("flush_empty_typed");
    }
    irs::SegmentReader r = irs::tests::OpenColReader(dir, "flush_empty_typed");
    EXPECT_TRUE(r.HasColumn(1));
    const auto* norm = index->Norms().Column(3);
    ASSERT_NE(norm, nullptr);
    EXPECT_EQ(norm->RowCount(), 1u);
    EXPECT_EQ(norm->Sum(), 0u);
    EXPECT_EQ(norm->NonZeroCount(), 0u);
  }
}

TEST_F(NormColumnTest, InsertDuplicates) {
  // Three sub-scenarios.
  //
  // (1) All-zero stream: NonZeroCount must be 0 and Sum() = 0 even though
  //     RowCount > 0 (mirrors legacy "all-equal-zero" payload shape).
  // (2) All-equal non-zero stream: round-trip + stats reflect duplicates.
  // (3) Append a per-row-group-spanning duplicate stream: row group
  //     boundaries don't lose data and every row reads back identically.

  // (1) All zeros.
  {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    constexpr uint64_t kRowCount = 256;
    constexpr uint32_t kRowGroupSize = 64;  // 4 row groups
    irs::SegmentNormsWriter w{dir.Tracker("dup_zero")};
    auto& nw = w.Open(9, kRowGroupSize);
    for (uint64_t i = 0; i < kRowCount; ++i) {
      nw.Append(i, /*value=*/0);
    }
    const auto index = dir.CommitNorms("dup_zero", w.Commit(kRowCount));
    const auto* col = index->Norms().Column(9);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RowCount(), kRowCount);
    EXPECT_EQ(col->Sum(), 0u);
    EXPECT_EQ(col->NonZeroCount(), 0u);
    const auto reader = irs::MakePersistedNormReader(*col);
    for (uint64_t i = 0; i < kRowCount; ++i) {
      EXPECT_EQ(reader->Get(i), 0u) << "i=" << i;
    }
  }

  // (2) All same non-zero value (matches the legacy test name's intent).
  {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    constexpr uint64_t kRowCount = 5000;
    constexpr uint32_t kRepeatedValue = 42;
    constexpr uint32_t kRowGroupSize = 1024;
    irs::SegmentNormsWriter w{dir.Tracker("dup_value")};
    auto& nw = w.Open(9, kRowGroupSize);
    for (uint64_t i = 0; i < kRowCount; ++i) {
      nw.Append(i, kRepeatedValue);
    }
    const auto index = dir.CommitNorms("dup_value", w.Commit(kRowCount));
    const auto* col = index->Norms().Column(9);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RowCount(), kRowCount);
    EXPECT_EQ(col->Sum(), uint64_t{kRepeatedValue} * kRowCount);
    EXPECT_EQ(col->NonZeroCount(), kRowCount);
    const auto reader = irs::MakePersistedNormReader(*col);
    for (uint64_t i = 0; i < kRowCount; ++i) {
      EXPECT_EQ(reader->Get(i), kRepeatedValue) << "i=" << i;
    }
    // Multi-row-group: with 1024 RG size + 5000 rows we expect 5 row groups.
    ASSERT_EQ(col->RegionCount(), 5u);
    for (size_t r = 0; r < col->RegionCount(); ++r) {
      EXPECT_EQ(col->Region(r).bits, 0u) << "r=" << r;
      EXPECT_EQ(col->Region(r).value, kRepeatedValue) << "r=" << r;
    }
  }

  {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    constexpr uint64_t kRowCount = 300;
    constexpr uint32_t kRepeatedValue = 7;
    constexpr uint32_t kRowGroupSize = 100;
    irs::SegmentNormsWriter w{dir.Tracker("dup_rg")};
    auto& nw = w.Open(9, kRowGroupSize);
    for (uint64_t i = 0; i < kRowCount; ++i) {
      nw.Append(i, kRepeatedValue);
    }
    const auto index = dir.CommitNorms("dup_rg", w.Commit(kRowCount));
    const auto* col = index->Norms().Column(9);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RegionCount(), 3u);
    for (size_t r = 0; r < col->RegionCount(); ++r) {
      const auto& region = col->Region(r);
      EXPECT_EQ(region.bits, 0u) << "r=" << r;
      EXPECT_EQ(region.value, kRepeatedValue) << "r=" << r;
      EXPECT_EQ(region.end_doc - region.first_doc, kRowGroupSize) << "r=" << r;
      EXPECT_FALSE(region.exceptions) << "r=" << r;
    }
  }
}

TEST_F(NormColumnTest, RareLargeValues) {
  constexpr uint32_t kRowGroupSize = 1024;
  constexpr uint64_t kRowCount = 3000;
  std::vector<uint32_t> expected(kRowCount);
  for (uint64_t i = 0; i < kRowCount; ++i) {
    expected[i] = static_cast<uint32_t>(i % 200);
  }
  expected[5] = 255;
  expected[700] = 300;
  expected[1023] = 70000;
  for (uint64_t i = 1024; i < 2048; ++i) {
    expected[i] = static_cast<uint32_t>(256 + i % 1000);
  }
  expected[2058] = 255;

  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{dir.Tracker("rare")};
  auto& nw = w.Open(9, kRowGroupSize);
  for (uint64_t i = 0; i < kRowCount; ++i) {
    nw.Append(i, expected[i]);
  }
  const auto index = dir.CommitNorms("rare", w.Commit(kRowCount));
  const auto* col = index->Norms().Column(9);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RegionCount(), 3u);
  EXPECT_EQ(col->Region(0).bits, 8u);
  EXPECT_EQ(col->Region(1).bits, 16u);
  EXPECT_EQ(col->Region(2).bits, 8u);
  EXPECT_TRUE(col->Region(0).exceptions);
  EXPECT_FALSE(col->Region(1).exceptions);
  EXPECT_TRUE(col->Region(2).exceptions);
  AssertNormReads(*col, expected);
}

TEST_F(NormColumnTest, RareLargeValuesEveryRowGroup) {
  constexpr uint64_t kRowCount = 2048;
  std::vector<uint32_t> expected(kRowCount);
  for (uint64_t i = 0; i < kRowCount; ++i) {
    expected[i] = static_cast<uint32_t>(i * 7 % irs::NormFirstCode(8));
  }
  for (uint64_t rg = 0; rg < 4; ++rg) {
    expected[rg * 512 + 3] = static_cast<uint32_t>(1000 + rg);
    expected[rg * 512 + 511] = 255;
  }

  for (const uint32_t row_group_size : {512u, 4096u}) {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    irs::SegmentNormsWriter w{dir.Tracker("rare_all")};
    auto& nw = w.Open(9, row_group_size);
    for (uint64_t i = 0; i < kRowCount; ++i) {
      nw.Append(i, expected[i]);
    }
    const auto index = dir.CommitNorms("rare_all", w.Commit(kRowCount));
    const auto* col = index->Norms().Column(9);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RegionCount(),
              kRowCount / std::min<uint64_t>(kRowCount, row_group_size));
    for (size_t r = 0; r < col->RegionCount(); ++r) {
      EXPECT_EQ(col->Region(r).bits, 8u) << "r=" << r;
      EXPECT_TRUE(col->Region(r).exceptions) << "r=" << r;
    }
    AssertNormReads(*col, expected);
  }
}

TEST_F(NormColumnTest, CrowdedBucketOverflows) {
  constexpr uint64_t kRowCount = 8192;
  std::vector<uint32_t> expected(kRowCount);
  for (uint64_t i = 0; i < kRowCount; ++i) {
    expected[i] = static_cast<uint32_t>(1 + i % 200);
  }
  for (uint64_t i = 0; i < 2 * irs::kNormDirect; ++i) {
    expected[100 + i * 3] = static_cast<uint32_t>(500 + i);
  }
  expected[kRowCount - 1] = 1u << 31;

  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{dir.Tracker("crowded")};
  auto& nw = w.Open(9, kRowCount);
  for (uint64_t i = 0; i < kRowCount; ++i) {
    nw.Append(i, expected[i]);
  }
  const auto index = dir.CommitNorms("crowded", w.Commit(kRowCount));
  const auto* col = index->Norms().Column(9);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RegionCount(), 1u);
  const auto& region = col->Region(0);
  EXPECT_EQ(region.bits, 8u);
  EXPECT_EQ(region.exception_bytes, 4u);
  EXPECT_EQ(region.direct + region.overflow, 2 * irs::kNormDirect + 1);
  EXPECT_NE(region.overflow, 0u);
  AssertNormReads(*col, expected);
}

TEST_F(NormColumnTest, WideRegions) {
  constexpr uint64_t kRowCount = 4096;
  std::vector<uint32_t> expected(kRowCount);
  for (uint64_t i = 0; i < 2048; ++i) {
    expected[i] = static_cast<uint32_t>(300 + i * 31 % 60000);
  }
  expected[17] = irs::NormFirstCode(16);
  expected[900] = 70000;
  expected[2047] = std::numeric_limits<uint32_t>::max();
  for (uint64_t i = 2048; i < kRowCount; ++i) {
    expected[i] = static_cast<uint32_t>(i % 3 == 0 ? 100000 + i : i);
  }

  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{dir.Tracker("wide")};
  auto& nw = w.Open(9, 2048);
  for (uint64_t i = 0; i < kRowCount; ++i) {
    nw.Append(i, expected[i]);
  }
  const auto index = dir.CommitNorms("wide", w.Commit(kRowCount));
  const auto* col = index->Norms().Column(9);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RegionCount(), 2u);
  EXPECT_EQ(col->Region(0).bits, 16u);
  EXPECT_TRUE(col->Region(0).exceptions);
  EXPECT_EQ(col->Region(0).exception_bytes, 4u);
  EXPECT_EQ(col->Region(1).bits, 32u);
  EXPECT_FALSE(col->Region(1).exceptions);
  AssertNormReads(*col, expected);
}

TEST_F(NormColumnTest, StreamedColumnsWithoutRegionsPadToTheSegment) {
  constexpr uint64_t kRowCount = 100;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{dir.Tracker("padded")};
  w.Stream(9);
  auto written = w.Commit(kRowCount);
  ASSERT_FALSE(written.specs.empty());
  const auto index = dir.CommitNorms("padded", std::move(written));
  const auto* col = index->Norms().Column(9);
  ASSERT_NE(col, nullptr);
  AssertNormReads(*col, std::vector<uint32_t>(kRowCount, 0));
}

TEST_F(NormColumnTest, StreamedRegions) {
  const auto value = [](uint64_t i) -> uint32_t {
    if (i < 3000) {
      return i == 1500 ? 4000 : static_cast<uint32_t>(1 + i % 100);
    }
    if (i < 5000) {
      return 0;
    }
    return static_cast<uint32_t>(10 + i % 7);
  };
  constexpr uint64_t kRowCount = 7000;
  std::vector<uint32_t> expected;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  std::unique_ptr<irs::SegmentReader> index;
  {
    irs::SegmentNormsWriter w{dir.Tracker("streamed")};
    auto& nw = w.Stream(9);
    const auto write = [&](uint64_t from, uint64_t to, uint64_t skip) {
      irs::NormStats planned;
      std::vector<uint32_t> all;
      for (auto i = from; i < to; ++i) {
        all.push_back(value(i));
      }
      planned.Add(all);
      std::vector<uint32_t> kept;
      for (auto i = from; i < to; ++i) {
        if (skip == 0 || i % skip != 0) {
          kept.push_back(value(i));
        }
      }
      nw.OpenRegion(planned);
      nw.Write(std::span{kept}.first(kept.size() / 2));
      nw.Write(std::span{kept}.subspan(kept.size() / 2));
      nw.CloseRegion();
      expected.insert(expected.end(), kept.begin(), kept.end());
    };
    write(0, 3000, 0);
    write(3000, 5000, 0);
    write(5000, kRowCount, 5);
    write(kRowCount, kRowCount, 0);
    nw.Finalize();
    index = dir.CommitNorms("streamed", w.Commit(expected.size()));
  }
  const auto* col = index->Norms().Column(9);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RegionCount(), 3u);
  EXPECT_EQ(col->Region(0).bits, 8u);
  EXPECT_TRUE(col->Region(0).exceptions);
  EXPECT_EQ(col->Region(1).bits, 0u);
  EXPECT_EQ(col->Region(1).value, 0u);
  EXPECT_EQ(col->Region(2).bits, 8u);
  EXPECT_FALSE(col->Region(2).exceptions);
  AssertNormReads(*col, expected);
}

TEST_F(NormColumnTest, AnInOrderSortedFlushPadsOneRowGroupAtATime) {
#ifndef SERENEDB_HAVE_JEMALLOC
  GTEST_SKIP() << "needs jemalloc's per-thread counters";
#else
  constexpr uint64_t kRowCount = uint64_t{1} << 18;
  constexpr uint32_t kRowGroup = 8192;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  std::unique_ptr<irs::SegmentReader> index;
  {
    irs::SegmentNormsWriter w{dir.Tracker("in_order")};
    w.SetDeferred(true);
    w.Open(9, kRowGroup).Append(0, 3);
    const auto before = tests::merge::LiveBytes();
    w.Reorder(kRowCount, {});
    EXPECT_LT(tests::merge::LiveBytes() - before,
              int64_t{kRowGroup * sizeof(uint32_t)});
    index = dir.CommitNorms("in_order", w.Commit(kRowCount));
  }
  const auto* col = index->Norms().Column(9);
  ASSERT_NE(col, nullptr);
  std::vector<uint32_t> expected(kRowCount, 0);
  expected[0] = 3;
  AssertNormReads(*col, expected);
#endif
}

TEST_F(NormColumnTest, StagedNormsCountEverythingTheirValuesHold) {
#ifndef SERENEDB_HAVE_JEMALLOC
  GTEST_SKIP() << "needs jemalloc's per-thread counters";
#else
  constexpr uint64_t kRowCount = 3000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{dir.Tracker("staged")};
  w.SetDeferred(true);
  auto& nw = w.Open(9, 8192);
  const auto before = tests::merge::LiveBytes();
  for (uint64_t row = 0; row != kRowCount; ++row) {
    nw.Append(row, 1 + row % 5);
  }
  EXPECT_LE(tests::merge::LiveBytes() - before,
            static_cast<int64_t>(w.StagedBytes()));
#endif
}

TEST_F(NormColumnTest, OnlyDeferredNormsCountAsStagedUntilReordered) {
  constexpr uint64_t kRowCount = 3000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter direct{dir.Tracker("direct")};
  irs::SegmentNormsWriter deferred{dir.Tracker("deferred")};
  deferred.SetDeferred(true);
  auto& direct_norms = direct.Open(9, 8192);
  auto& deferred_norms = deferred.Open(9, 8192);
  for (uint64_t row = 0; row != kRowCount; ++row) {
    direct_norms.Append(row, 1 + row % 5);
    deferred_norms.Append(row, 1 + row % 5);
  }
  EXPECT_EQ(uint64_t{0}, direct.StagedBytes());
  EXPECT_GE(deferred.StagedBytes(), kRowCount * sizeof(uint32_t));
  deferred.Reorder(kRowCount, {});
  EXPECT_EQ(uint64_t{0}, deferred.StagedBytes());
}

TEST(NormStatsTest, RepeatedValuesCountLikeValuesAddedOneByOne) {
  constexpr uint64_t kCount = 5;
  for (const uint32_t value : {uint32_t{0}, uint32_t{7}, irs::NormFirstCode(8),
                               irs::NormFirstCode(16), uint32_t{70000}}) {
    SCOPED_TRACE(value);
    irs::NormStats added;
    added.Add(std::vector<uint32_t>(kCount, value));
    irs::NormStats repeated;
    repeated.AddRepeated(kCount, value);
    EXPECT_EQ(added.rows, repeated.rows);
    EXPECT_EQ(added.sum, repeated.sum);
    EXPECT_EQ(added.non_zero, repeated.non_zero);
    EXPECT_EQ(added.wide8, repeated.wide8);
    EXPECT_EQ(added.wide16, repeated.wide16);
    EXPECT_EQ(added.min, repeated.min);
    EXPECT_EQ(added.max, repeated.max);
  }
  irs::NormStats wide;
  wide.AddRepeated(kCount, irs::NormFirstCode(16));
  EXPECT_EQ(kCount, wide.wide8);
  EXPECT_EQ(kCount, wide.wide16);
}

TEST(NormColumnReaderTest, CorruptExceptionIndexThrows) {
  constexpr uint32_t kRows = 4096;
  constexpr uint32_t kWideEvery = 512;
  duckdb::MemoryStream written;
  irs::NormColumnMeta meta;
  {
    irs::NormColumnWriter writer{
      1, kRows, [&]() -> duckdb::WriteStream& { return written; }};
    for (uint32_t i = 0; i != kRows; ++i) {
      writer.Append(i, i % kWideEvery == 0 ? 70000 + i : 1 + i % 3);
    }
    writer.Finalize();
    meta = writer.Meta();
  }
  ASSERT_EQ(meta.regions.size(), 1u);
  const auto& region = meta.regions[0];
  ASSERT_NE(region.exceptions, 0u);
  ASSERT_EQ(region.overflow, 0u);

  auto bytes = tests::Bytes(written);
  for (uint64_t b = 0; b != irs::NormBuckets(region); ++b) {
    absl::little_endian::Store32(bytes.data() + region.table_offset + b * 4,
                                 region.exceptions);
  }
  const auto file = tests::OpenBytes(bytes);
  const irs::NormColumnReader column{1, meta, file.get()};
  const auto reader = irs::MakePersistedNormReader(column);
  EXPECT_EQ(reader->Get(1), 2u);
  EXPECT_ANY_THROW(reader->Get(irs::doc_limits::kMin));
  std::array<irs::doc_id_t, 2> docs{1, kWideEvery};
  std::array<uint32_t, 2> values{};
  EXPECT_ANY_THROW(reader->Get(docs, values));
}
