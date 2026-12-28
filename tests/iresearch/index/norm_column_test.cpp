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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <functional>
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
#include <iresearch/index/flush_order.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/utils/cpu_features.hpp>
#include <random>
#include <span>
#include <string_view>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/merge/support/live_bytes.hpp"
#include "index_dir.hpp"
#include "memory_output.hpp"
#include "tests_shared.hpp"

namespace {

class NormColumnTest : public ::testing::Test {};

bool HasNormFile(const tests::IndexDir& dir, std::string_view segment_name) {
  return dir.Has(irs::FileName(segment_name, irs::kNormExt));
}

void AssertNormReads(const irs::NormColumnReader& col,
                     const std::vector<uint32_t>& expected) {
  ASSERT_EQ(col.RowCount(), expected.size());
  uint64_t sum = 0;
  uint64_t non_zero = 0;
  for (const auto value : expected) {
    sum += value;
    non_zero += value != 0;
  }
  EXPECT_EQ(col.Sum(), sum);
  EXPECT_EQ(col.NonZeroCount(), non_zero);

  std::vector<uint32_t> decoded;
  std::vector<irs::NormEntry> entries;
  const auto assert_range = [&](irs::doc_id_t first, size_t n) {
    decoded.assign(n, 1);
    col.Decode(first, n, decoded.data());
    for (size_t i = 0; i < n; ++i) {
      ASSERT_EQ(decoded[i], expected[first + i])
        << "first=" << first << " i=" << i;
    }
    entries.clear();
    col.Collect(first, n, entries);
    size_t at = 0;
    for (size_t i = 0; i < n; ++i) {
      if (expected[first + i] != 0) {
        ASSERT_LT(at, entries.size());
        ASSERT_EQ(entries[at].row, first + i);
        ASSERT_EQ(entries[at].value, expected[first + i]);
        ++at;
      }
    }
    ASSERT_EQ(at, entries.size()) << "first=" << first << " n=" << n;
  };
  for (size_t r = 0; r < col.RegionCount(); ++r) {
    const auto& region = col.Region(r);
    const size_t rows = region.end_doc - region.first_doc;
    assert_range(region.first_doc, rows);
    for (size_t at = 0; at < rows; at += 1 + rows / 5) {
      for (const size_t n : {size_t{1}, size_t{61}, size_t{5000}}) {
        assert_range(region.first_doc + at, std::min(n, rows - at));
      }
    }
  }

  const auto doc = [](uint64_t row) -> irs::doc_id_t { return row; };
  auto reader = irs::MakePersistedNormReader(col);
  ASSERT_NE(nullptr, reader);
  for (uint64_t i = 0; i < expected.size(); ++i) {
    ASSERT_EQ(reader->Get(doc(i)), expected[i]) << "i=" << i;
  }
  for (uint64_t i = expected.size(); i > 7; i -= 7) {
    ASSERT_EQ(reader->Get(doc(i - 1)), expected[i - 1]) << "i=" << i;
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
  const auto assert_scored = [&](uint64_t first) {
    reader->GetScoreBlock(score_docs, score_values);
    for (size_t i = 0; i < score_docs.size(); ++i) {
      ASSERT_EQ(score_values[i], expected[score_docs[i]])
        << "first=" << first << " i=" << i;
    }
  };
  for (uint64_t first = 0; first + 3 * score_docs.size() <= expected.size();
       first += 250) {
    for (size_t i = 0; i < score_docs.size(); ++i) {
      score_docs[i] = doc(first + 3 * i);
    }
    assert_scored(first);
    const auto held = 1 + first / 250 % score_docs.size();
    std::fill(score_docs.begin() + held, score_docs.end(),
              score_docs[held - 1]);
    assert_scored(first);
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

  const auto assert_picked = [&](auto&& picked) {
    std::vector<irs::doc_id_t> docs;
    for (uint64_t i = 0; i < expected.size(); ++i) {
      if (picked(i)) {
        docs.push_back(doc(i));
      }
    }
    std::vector<uint32_t> values(docs.size(), 1);
    reader->Get(docs, values);
    for (size_t i = 0; i < docs.size(); ++i) {
      ASSERT_EQ(values[i], expected[docs[i]]) << "doc=" << docs[i];
    }
    for (size_t first = 0; first + block_docs.size() <= docs.size();
         first += block_docs.size()) {
      std::copy_n(docs.begin() + first, block_docs.size(), block_docs.begin());
      reader->GetPostingBlock(block_docs, block_values,
                              irs::doc_limits::kInvalid, {});
      for (size_t i = 0; i < block_docs.size(); ++i) {
        ASSERT_EQ(block_values[i], expected[block_docs[i]])
          << "doc=" << block_docs[i];
      }
    }
  };
  assert_picked([&](uint64_t i) { return expected[i] > 255 || i % 97 == 0; });
  assert_picked([&](uint64_t i) { return expected[i] != 0; });
  assert_picked([&](uint64_t i) { return expected[i] != 0 && i % 3 != 0; });
  assert_picked([&](uint64_t i) { return i % 40000 == 39999; });
  assert_picked(
    [&](uint64_t i) { return i % (2 * irs::kNormWindowDocs) == 10; });
  for (const size_t every : {2, 4, 12}) {
    assert_picked([&, present = size_t{0}](uint64_t i) mutable {
      return expected[i] != 0 && present++ % every == 0;
    });
  }
  assert_picked([&, present = size_t{0}](uint64_t i) mutable {
    if (expected[i] != 0) {
      ++present;
      return true;
    }
    return i != 0 && expected[i - 1] != 0 && present % 9 == 0;
  });
  assert_picked(
    [&, present = size_t{0}, others = size_t{0}](uint64_t i) mutable {
      if (expected[i] != 0) {
        others = ++present % 40 == 0 ? 20 : 0;
        return true;
      }
      if (others == 0) {
        return false;
      }
      --others;
      return true;
    });
}

struct NormShape {
  std::string_view name;
  uint32_t bits;
  size_t regions;
  size_t windows;
  uint64_t bytes;
  size_t grouped_regions;
  std::function<uint32_t(uint64_t)> value;
};

constexpr uint64_t kShapeRows = 300'000;
constexpr uint32_t kShapeRowGroup = 8192;
constexpr size_t kShapeGroups = (kShapeRows - 1) / kShapeRowGroup + 1;

const std::vector<NormShape>& NormShapes() {
  static const std::vector<NormShape> kShapes{
    {"one row in 20", 8, 1, 0, kShapeRows, kShapeGroups,
     [](uint64_t i) { return i % 20 == 7 ? 1 + i % 50 : 0; }},
    {"one row in 70", 8, 1, 5, 15'300, 2,
     [](uint64_t i) { return i % 70 == 7 ? 1 + i % 50 : 0; }},
    {"one row in 100", 8, 1, 5, 11'500, 1,
     [](uint64_t i) { return i % 100 == 99 ? 1 + i % 70 : 0; }},
    {"uneven gaps", 8, 1, 5, 11'300, 1,
     [](uint64_t i) { return i * 2654435761 % 4096 < 40 ? 1 + i % 11 : 0; }},
    {"one value for one row in 30", 8, 1, 0, kShapeRows, kShapeGroups,
     [](uint64_t i) { return i % 30 == 0 ? 2 : 0; }},
    {"one value for one row in 300", 0, 1, 5, 2'700, 1,
     [](uint64_t i) { return i % 300 == 0 ? 2 : 0; }},
    {"two bytes, one row in 40", 16, 1, 0, 2 * kShapeRows, kShapeGroups,
     [](uint64_t i) { return i % 40 == 3 ? 300 + i % 1000 : 0; }},
    {"two bytes, one row in 90", 16, 1, 5, 15'800, 1,
     [](uint64_t i) { return i % 90 == 3 ? 300 + i % 1000 : 0; }},
    {"two bytes, one row in 400", 16, 1, 5, 3'700, 1,
     [](uint64_t i) { return i % 400 == 3 ? 300 + i % 1000 : 0; }},
    {"four bytes, one row in 25", 32, 1, 0, 4 * kShapeRows, kShapeGroups,
     [](uint64_t i) { return i % 25 == 24 ? 70'000 + i : 0; }},
    {"four bytes, one row in 250", 32, 1, 5, 8'500, 1,
     [](uint64_t i) { return i % 250 == 249 ? 70'000 + i : 0; }},
    {"rare large values", 8, 1, 5, 11'500, 6,
     [](uint64_t i) {
       return i % 100 != 1 ? 0 : i % 30'000 == 1 ? 1000 + i : 1 + i % 60;
     }},
    {"crowded large values", 8, 1, 5, 15'400, 3,
     [](uint64_t i) {
       return i % 70 != 1 ? 0 : i > 150'000 && i < 151'100 ? 500 + i : 5;
     }},
    {"a run of rows", 8, 1, 1, 3'300, 1,
     [](uint64_t i) { return i >= 70'000 && i < 70'900 ? 1 + i % 9 : 0; }},
    {"a run over a window's end", 8, 3, 1, 69'900, 3,
     [](uint64_t i) { return i >= 130'000 && i < 133'000 ? 1 + i % 9 : 0; }},
    {"a run at the start", 8, 2, 0, irs::kNormWindowDocs, 2,
     [](uint64_t i) { return i < 4000 ? 1 + i % 9 : 0; }},
    {"windows of every kind", 8, 4, 1, 169'400, 11,
     [](uint64_t i) {
       constexpr uint64_t kEvery[] = {40, kShapeRows, 700, 50, 45};
       const auto window = i >> irs::kNormWindowShift;
       return window != 1 && i % kEvery[window] == 5 ? 1 + i % 40 : 0;
     }},
    {"the first row", 0, 1, 1, 36, 1,
     [](uint64_t i) { return i == 0 ? 9 : 0; }},
    {"the last row", 0, 1, 1, 36, 1,
     [](uint64_t i) { return i == kShapeRows - 1 ? 9 : 0; }},
  };
  return kShapes;
}

std::vector<uint32_t> ValuesOf(const NormShape& shape, uint64_t rows) {
  std::vector<uint32_t> values(rows);
  for (uint64_t i = 0; i != rows; ++i) {
    values[i] = shape.value(i);
  }
  return values;
}

uint64_t StoredBytes(const irs::NormColumnMeta& meta) {
  uint64_t bytes = 0;
  for (const auto& region : meta.regions) {
    bytes += irs::NormDataSize(region);
    bytes += region.exceptions == 0 ? 0 : irs::NormTableSize(region);
  }
  return bytes;
}

}  // namespace

TEST_F(NormColumnTest, Ctor) {
  // Fresh writer + fresh norm column => Id matches, RowCount == 0.
  tests::IndexDir dir{TestEnv::MemoryRoot()};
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
    tests::IndexDir dir{TestEnv::MemoryRoot()};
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
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    std::unique_ptr<irs::SegmentReader> index;
    {
      irs::ColWriter w{dir.Tracker("flush_empty_typed")};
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
               idx.Commit({}, norms.Commit(1)));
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
    tests::IndexDir dir{TestEnv::MemoryRoot()};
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
    tests::IndexDir dir{TestEnv::MemoryRoot()};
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
    tests::IndexDir dir{TestEnv::MemoryRoot()};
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

  tests::IndexDir dir{TestEnv::MemoryRoot()};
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
    tests::IndexDir dir{TestEnv::MemoryRoot()};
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

  tests::IndexDir dir{TestEnv::MemoryRoot()};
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

  tests::IndexDir dir{TestEnv::MemoryRoot()};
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
  tests::IndexDir dir{TestEnv::MemoryRoot()};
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
  tests::IndexDir dir{TestEnv::MemoryRoot()};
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
  tests::IndexDir dir{TestEnv::MemoryRoot()};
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

TEST_F(NormColumnTest, RareValuesTakeSpaceOnlyWhereTheyAre) {
  for (const auto& shape : NormShapes()) {
    SCOPED_TRACE(shape.name);
    const auto expected = ValuesOf(shape, kShapeRows);
    for (const bool gaps : {false, true}) {
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      irs::SegmentNormsWriter w{dir.Tracker("sparse")};
      auto& nw = w.Open(9, gaps ? kShapeRows : DEFAULT_ROW_GROUP_SIZE);
      for (uint64_t i = 0; i != kShapeRows; ++i) {
        if (!gaps || expected[i] != 0 || i % 1000 == 999) {
          nw.Append(i, expected[i]);
        }
      }
      auto written = w.Commit(kShapeRows);
      ASSERT_EQ(written.specs.size(), 1u);
      const auto& meta = written.specs[0].meta;
      if (gaps) {
        EXPECT_EQ(meta.regions.size(), shape.regions);
        size_t windows = 0;
        for (const auto& region : meta.regions) {
          EXPECT_TRUE(region.bits == shape.bits || region.stats.max == 0);
          windows += region.windows;
        }
        EXPECT_EQ(windows, shape.windows);
        EXPECT_LE(StoredBytes(meta), shape.bytes);
      }
      const auto index = dir.CommitNorms("sparse", std::move(written));
      const auto* col = index->Norms().Column(9);
      ASSERT_NE(col, nullptr);
      if (gaps) {
        EXPECT_EQ(col->Sparse(), shape.windows != 0);
      }
      ASSERT_NO_FATAL_FAILURE(AssertNormReads(*col, expected));
    }
  }
}

TEST_F(NormColumnTest, RareValuesReadTheSameWithoutAvx512) {
  const absl::Cleanup restore = [features = irs::gCpuFeatures] {
    irs::gCpuFeatures = features;
  };
  irs::gCpuFeatures = {};
  constexpr uint64_t kRowCount = 140'000;
  for (const auto& shape : NormShapes()) {
    SCOPED_TRACE(shape.name);
    const auto expected = ValuesOf(shape, kRowCount);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    irs::SegmentNormsWriter w{dir.Tracker("baseline")};
    auto& nw = w.Open(9, DEFAULT_ROW_GROUP_SIZE);
    for (uint64_t i = 0; i != kRowCount; ++i) {
      nw.Append(i, expected[i]);
    }
    const auto index = dir.CommitNorms("baseline", w.Commit(kRowCount));
    ASSERT_NO_FATAL_FAILURE(
      AssertNormReads(*index->Norms().Column(9), expected));
  }
}

TEST_F(NormColumnTest, CorruptWindowsOfTheMetadataThrow) {
  constexpr uint64_t kRowCount = 150'000;
  const auto regions = [&](auto&& change) {
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    irs::SegmentNormsWriter w{dir.Tracker("windows")};
    auto& nw = w.Open(9, kRowCount);
    for (uint64_t row = 0; row < kRowCount; row += 100) {
      nw.Append(row, 1 + row % 7);
    }
    auto written = w.Commit(kRowCount);
    change(written.specs[0].meta.regions[0]);
    const auto index = dir.CommitNorms("windows", std::move(written));
    return index->Norms().Column(9)->RegionCount();
  };
  EXPECT_EQ(1, regions([](auto& region) { EXPECT_EQ(3, region.windows); }));
  EXPECT_ANY_THROW(regions([](auto& region) { ++region.windows; }));
}

TEST_F(NormColumnTest, OpenedColumnsCountAgainstTheMemoryLimit) {
  constexpr uint64_t kWindows = 50;
  constexpr uint64_t kRowCount = kWindows * irs::kNormWindowDocs;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{dir.Tracker("memory")};
  for (irs::field_id id = 0; id <= irs::kFieldsPerGroup; ++id) {
    auto& nw = w.Open(id, kRowCount);
    for (uint64_t row = id; row < kRowCount; row += irs::kNormWindowDocs) {
      nw.Append(row, 1 + row % 7);
    }
  }
  auto index = dir.CommitNorms("memory", w.Commit(kRowCount));
  const auto used = [] {
    return irs::Runtime::Get()
      .Buffers()
      .GetMemoryUsageInfo()[static_cast<size_t>(duckdb::MemoryTag::EXTENSION)]
      .size;
  };
  const auto opened = [&](irs::field_id id) {
    const auto before = used();
    EXPECT_EQ(kWindows, index->Norms().Column(id)->WindowCount());
    return used() - before;
  };
  const auto before = used();
  const auto first = opened(0);
  const auto second = opened(1);
  EXPECT_LE(kWindows * sizeof(irs::NormWindow), second);
  EXPECT_LE(second + irs::kFieldsPerGroup * sizeof(irs::NormColumnReader),
            first);
  EXPECT_EQ(0, opened(1));
  EXPECT_LT(second, opened(irs::kFieldsPerGroup));
  index.reset();
  EXPECT_EQ(before, used());
}

TEST_F(NormColumnTest, SmallRowGroupsShareASparseRegion) {
  for (const auto& shape : NormShapes()) {
    SCOPED_TRACE(shape.name);
    const auto expected = ValuesOf(shape, kShapeRows);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    irs::SegmentNormsWriter w{dir.Tracker("groups")};
    auto& nw = w.Open(9, kShapeRowGroup);
    for (uint64_t i = 0; i != kShapeRows; ++i) {
      if (expected[i] != 0) {
        nw.Append(i, expected[i]);
      }
    }
    const auto index = dir.CommitNorms("groups", w.Commit(kShapeRows));
    const auto* col = index->Norms().Column(9);
    ASSERT_NE(col, nullptr);
    EXPECT_EQ(col->RegionCount(), shape.grouped_regions);
    ASSERT_NO_FATAL_FAILURE(AssertNormReads(*col, expected));
  }
}

TEST_F(NormColumnTest, DenseAndRareStretchesGetRegionsOfTheirOwn) {
  constexpr uint32_t kRowGroupSize = 8192;
  constexpr uint64_t kRowCount = 12 * kRowGroupSize + 100;
  const auto value = [](uint64_t i) -> uint32_t {
    switch (i / kRowGroupSize) {
      case 0:
      case 1:
        return 1 + i % 30;
      case 5:
        return i % 3 == 0 ? 1 + i % 20 : 0;
      case 9:
        return 6;
      case 11:
        return 1 + i % 5;
      default:
        return i % 200 == 0 ? 1 + i % 7 : 0;
    }
  };
  std::vector<uint32_t> expected(kRowCount);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{dir.Tracker("mixed")};
  auto& nw = w.Open(9, kRowGroupSize);
  for (uint64_t i = 0; i != kRowCount; ++i) {
    expected[i] = value(i);
    if (expected[i] != 0) {
      nw.Append(i, expected[i]);
    }
  }
  const auto index = dir.CommitNorms("mixed", w.Commit(kRowCount));
  const auto* col = index->Norms().Column(9);
  ASSERT_NE(col, nullptr);
  const struct {
    uint32_t bits;
    bool sparse;
  } regions[] = {{8, false}, {8, false}, {8, true},  {8, false}, {8, true},
                 {0, false}, {8, true},  {8, false}, {8, false}};
  ASSERT_EQ(col->RegionCount(), std::size(regions));
  for (size_t r = 0; r != std::size(regions); ++r) {
    EXPECT_EQ(col->Region(r).bits, regions[r].bits) << "r=" << r;
    EXPECT_EQ(!col->Region(r).sparse.empty(), regions[r].sparse) << "r=" << r;
  }
  AssertNormReads(*col, expected);
}

TEST_F(NormColumnTest, ASortedFlushMovesRareValuesToTheirRows) {
  constexpr uint32_t kRowGroupSize = 8192;
  constexpr uint64_t kRowCount = 70'001;
  std::vector<uint32_t> new2old(kRowCount);
  absl::c_iota(new2old, 0);
  std::shuffle(new2old.begin(), new2old.end(), std::mt19937{3});
  const auto order = irs::MakeDocOrder(std::move(new2old));
  for (const uint64_t every : {5, 40, 100, 1000}) {
    for (const bool sorted : {false, true}) {
      SCOPED_TRACE(absl::StrCat("every ", every, " sorted ", sorted));
      std::vector<uint32_t> expected(kRowCount);
      tests::IndexDir dir{TestEnv::MemoryRoot()};
      irs::SegmentNormsWriter w{dir.Tracker("sorted")};
      w.SetDeferred(true);
      auto& nw = w.Open(9, kRowGroupSize);
      for (uint64_t i = 0; i < kRowCount; i += every) {
        const auto value = static_cast<uint32_t>(1 + i % 90);
        nw.Append(i, value);
        expected[sorted ? order.NewDoc(i) : i] = value;
      }
      w.Reorder(kRowCount, sorted ? order : irs::DocOrder{});
      const auto index = dir.CommitNorms("sorted", w.Commit(kRowCount));
      const auto* col = index->Norms().Column(9);
      ASSERT_NE(col, nullptr);
      EXPECT_EQ(col->Sparse(), every > 40);
      ASSERT_NO_FATAL_FAILURE(AssertNormReads(*col, expected));
    }
  }
}

TEST_F(NormColumnTest, StreamedRareValues) {
  constexpr uint64_t kRowCount = 100'000;
  const auto stats = [](uint64_t rows, uint64_t values, uint32_t max) {
    irs::NormStats planned;
    planned.AddRepeated(rows - values, 0);
    planned.AddRepeated(values - 1, 1);
    planned.AddRepeated(1, max);
    return planned;
  };
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{dir.Tracker("streamed")};
  auto& nw = w.Stream(9);
  std::vector<uint32_t> expected;
  const auto rows_of = [&](uint64_t rows, auto&& value) {
    const auto first = expected.size();
    std::vector<irs::NormEntry> entries;
    for (uint64_t i = 0; i != rows; ++i) {
      const uint32_t v = value(i);
      expected.push_back(v);
      if (v != 0) {
        entries.emplace_back(static_cast<uint32_t>(first + i), v);
      }
    }
    return entries;
  };

  nw.OpenRegion(stats(kRowCount, 1000, 200));
  ASSERT_TRUE(nw.Sparse());
  nw.Write(rows_of(70'000, [](uint64_t i) { return i % 90 == 0 ? 200 : 0; }),
           70'000);
  const auto from = expected.size();
  rows_of(10'000, [](uint64_t i) { return i % 100 == 1 ? 3 : 0; });
  nw.Write(std::span<const uint32_t>{expected}.subspan(from));
  nw.WriteRepeated(5000, 0);
  expected.resize(expected.size() + 5000, 0);
  nw.WriteRepeated(50, 4);
  expected.resize(expected.size() + 50, 4);
  nw.CloseRegion();

  nw.OpenRegion(stats(kRowCount, 1000, 1));
  ASSERT_TRUE(nw.Sparse());
  nw.Write(std::span<const irs::NormEntry>{}, 9000);
  expected.resize(expected.size() + 9000, 0);
  nw.CloseRegion();

  nw.OpenRegion(stats(kRowCount, 50'000, 200));
  ASSERT_FALSE(nw.Sparse());
  const auto dense = expected.size();
  rows_of(9000, [](uint64_t i) { return i % 2 == 0 ? 6 : 0; });
  nw.Write(std::span<const uint32_t>{expected}.subspan(dense));
  nw.WriteRepeated(300, 9);
  expected.resize(expected.size() + 300, 9);
  nw.CloseRegion();

  nw.OpenRegion(stats(20 * kRowCount, 25'000, 200));
  ASSERT_TRUE(nw.Sparse());
  nw.WriteRepeated(irs::kNormWindowDocs + 100, 0);
  expected.resize(expected.size() + irs::kNormWindowDocs + 100, 0);
  nw.Write(rows_of(60'000, [](uint64_t i) { return i % 3 == 0 ? 7 : 0; }),
           60'000);
  nw.Write(rows_of(20'000, [](uint64_t i) { return i % 500 == 9 ? 8 : 0; }),
           20'000);
  nw.CloseRegion();
  nw.Finalize();

  const auto index = dir.CommitNorms("streamed", w.Commit(expected.size()));
  const auto* col = index->Norms().Column(9);
  ASSERT_NE(col, nullptr);
  const struct {
    uint32_t bits;
    size_t windows;
  } regions[] = {{8, 2}, {0, 0}, {8, 0}, {0, 0}, {8, 0}, {8, 1}};
  ASSERT_EQ(col->RegionCount(), std::size(regions));
  for (size_t r = 0; r != std::size(regions); ++r) {
    EXPECT_EQ(col->Region(r).bits, regions[r].bits) << "r=" << r;
    EXPECT_EQ(col->Region(r).value, 0u) << "r=" << r;
    EXPECT_EQ(col->Region(r).sparse.size(), regions[r].windows) << "r=" << r;
  }
  AssertNormReads(*col, expected);
}

TEST_F(NormColumnTest, ColumnsWithoutValuesWriteNoFile) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  irs::SegmentNormsWriter w{dir.Tracker("empty")};
  auto& nw = w.Stream(9);
  for (const uint32_t max : {1U, 100U}) {
    for (const uint64_t rows : {20U, 2000U}) {
      irs::NormStats planned;
      planned.AddRepeated(rows, 0);
      planned.AddRepeated(1, 1);
      planned.AddRepeated(1, max);
      nw.OpenRegion(planned);
      nw.CloseRegion();
      nw.OpenRegion(planned);
      nw.Write(std::span<const irs::NormEntry>{}, nw.Sparse() ? 10 : 0);
      nw.CloseRegion();
    }
  }
  nw.Finalize();
  const auto rows = nw.RowCount();
  ASSERT_NE(rows, 0u);
  const auto index = dir.CommitNorms("empty", w.Commit(rows));
  EXPECT_FALSE(HasNormFile(dir, "empty"));
  AssertNormReads(*index->Norms().Column(9), std::vector<uint32_t>(rows, 0));
}

TEST_F(NormColumnTest, StagingRareValuesTakesNoSpaceForOtherRows) {
  constexpr uint64_t kRowCount = 1'000'000;
  for (const bool deferred : {false, true}) {
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    irs::SegmentNormsWriter w{dir.Tracker("staged_rare")};
    w.SetDeferred(deferred);
    auto& nw = w.Open(9, DEFAULT_ROW_GROUP_SIZE);
    for (uint64_t row = 9999; row < kRowCount; row += 10'000) {
      nw.Append(row, 1 + row % 5);
      ASSERT_LE(nw.StagedBytes(), 4096u);
    }
  }
}

TEST_F(NormColumnTest, StagedNormsCountEverythingTheirValuesHold) {
#ifndef SERENEDB_HAVE_JEMALLOC
  GTEST_SKIP() << "needs jemalloc's per-thread counters";
#else
  constexpr uint64_t kRowCount = 3000;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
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

  absl::little_endian::Store32(bytes.data() + region.table_offset,
                               region.exceptions + 1);
  const auto changed = tests::OpenBytes(bytes);
  EXPECT_ANY_THROW((irs::NormColumnReader{1, meta, changed.get()}));

  ASSERT_LT(1, irs::NormBuckets(region));
  absl::little_endian::Store32(bytes.data() + region.table_offset,
                               region.exceptions);
  absl::little_endian::Store32(bytes.data() + region.table_offset + 4, 0);
  const auto unordered = tests::OpenBytes(bytes);
  EXPECT_ANY_THROW((irs::NormColumnReader{1, meta, unordered.get()}));
}

TEST(NormColumnReaderTest, CorruptOverflowThrows) {
  constexpr uint32_t kRows = 200'000;
  duckdb::MemoryStream written;
  irs::NormColumnMeta meta;
  {
    irs::NormColumnWriter writer{
      1, kRows, [&]() -> duckdb::WriteStream& { return written; }};
    for (uint32_t i = 0; i != kRows; ++i) {
      writer.Append(i, i >= 5000 && i < 5600 ? 70000 + i : 1 + i % 3);
    }
    writer.Finalize();
    meta = writer.Meta();
  }
  ASSERT_EQ(meta.regions.size(), 1u);
  const auto& region = meta.regions[0];
  ASSERT_GT(region.overflow, 1u);

  auto bytes = tests::Bytes(written);
  const auto rows = region.table_offset + irs::NormBuckets(region) * 4;
  for (const uint32_t row : {uint32_t{0}, kRows}) {
    absl::little_endian::Store32(bytes.data() + rows + 4, row);
    const auto file = tests::OpenBytes(bytes);
    EXPECT_ANY_THROW((irs::NormColumnReader{1, meta, file.get()})) << row;
  }

  bytes = tests::Bytes(written);
  auto* const last = bytes.data() + rows + (region.overflow - 1) * 4;
  const auto row = absl::little_endian::Load32(last);
  absl::little_endian::Store32(last, row + 1);
  const auto file = tests::OpenBytes(bytes);
  const irs::NormColumnReader column{1, meta, file.get()};
  const auto reader = irs::MakePersistedNormReader(column);
  EXPECT_EQ(70000 + row - 1, reader->Get(row - 1));
  EXPECT_ANY_THROW(reader->Get(row));
}

TEST(NormColumnReaderTest, CorruptWindowsThrow) {
  constexpr uint32_t kRows = 150'000;
  const auto value = [](uint32_t i) -> uint32_t {
    return i % (i < irs::kNormWindowDocs ? 100 : 900) == 0 ? 1 + i % 7 : 0;
  };
  duckdb::MemoryStream written;
  irs::NormColumnMeta meta;
  {
    irs::NormColumnWriter writer{
      1, kRows, [&]() -> duckdb::WriteStream& { return written; }};
    for (uint32_t i = 0; i != kRows; ++i) {
      if (value(i) != 0) {
        writer.Append(i, value(i));
      }
    }
    writer.PadTo(kRows);
    writer.Finalize();
    meta = writer.Meta();
  }
  ASSERT_EQ(meta.regions.size(), 1u);
  const auto& region = meta.regions[0];
  ASSERT_EQ(region.windows, 3u);
  const auto bytes = tests::Bytes(written);
  const auto open = [&](const irs::NormColumnMeta& meta, auto&& change) {
    auto changed = bytes;
    change(changed);
    const auto file = tests::OpenBytes(changed);
    const irs::NormColumnReader column{1, meta, file.get()};
    std::vector<uint32_t> values(kRows);
    column.Decode(0, kRows, values.data());
    const auto reader = irs::MakePersistedNormReader(column);
    for (irs::doc_id_t doc = 0; doc != kRows; ++doc) {
      reader->Get(doc);
    }
  };
  EXPECT_NO_THROW(open(meta, [](auto&) {}));

  const auto store = [](auto& to, uint64_t at, uint16_t v) {
    absl::little_endian::Store16(to.data() + at, v);
  };
  const auto window = [&](uint32_t k) {
    return region.window_offset + k * irs::kNormWindowBytes;
  };
  const struct {
    uint32_t window;
    uint32_t field;
    uint16_t value;
  } changes[] = {{0, 0, 1},      {1, 0, 0},  {2, 0, 3},  {0, 2, 0},
                 {2, 2, 0xffff}, {1, 4, 17}, {1, 4, 16}, {2, 4, 0}};
  for (const auto& c : changes) {
    EXPECT_ANY_THROW(open(
      meta, [&](auto& b) { store(b, window(c.window) + c.field, c.value); }))
      << c.window << " " << c.field << " " << c.value;
  }
  auto fewer = meta;
  fewer.regions[0].windows = 2;
  EXPECT_ANY_THROW(open(fewer, [](auto&) {}));
  auto more = meta;
  ++more.regions[0].stats.non_zero;
  EXPECT_ANY_THROW(open(more, [](auto&) {}));

  const auto starts = region.file_offset;
  const auto rows =
    starts +
    sizeof(uint16_t) * irs::NormWindowBuckets(
                         irs::kNormWindowDocs,
                         absl::little_endian::Load16(bytes.data() + window(0) +
                                                     2 * sizeof(uint16_t)));
  EXPECT_ANY_THROW(open(meta, [&](auto& b) { store(b, rows + 2, 0); }));
  EXPECT_NO_THROW(open(meta, [&](auto& b) {
    std::memset(b.data() + starts, 0xff, rows - starts);
  }));
}
