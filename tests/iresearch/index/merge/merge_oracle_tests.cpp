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
#include <cstdio>
#include <cstdlib>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/merge/merge_plan.hpp>
#include <iresearch/index/segment_meta.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "index/merge/support/segment_dump.hpp"
#include "index/merge/support/segment_gen.hpp"
#include "tests_shared.hpp"

namespace {

using namespace tests::merge;

std::unique_ptr<Writer> MakeWriter(const tests::IndexDir& dir) {
  return OpenWriter(dir,
                    WriterOptions(DEFAULT_ROW_GROUP_SIZE, SketchedColumns));
}

SegmentPtr MergeAll(const tests::IndexDir& out,
                    std::span<const irs::SegmentView* const> inputs,
                    bool& flushed, size_t threads = 1) {
  const auto field_options =
    tests::FieldOptions(SketchedColumns, DEFAULT_ROW_GROUP_SIZE);
  const irs::SegmentWriterOptions options{
    .field_options = field_options.get(),
  };
  auto merged = MergeInto(out, inputs, options, threads);
  flushed = merged != nullptr;
  return merged;
}

class MergeOracleTest : public ::testing::TestWithParam<uint64_t> {};

TEST_P(MergeOracleTest, RandomSegmentSets) {
  Generator gen{GetParam()};
  const auto dir = MemoryDir();
  auto writer = MakeWriter(dir);
  size_t next_id = 0;
  const auto segments = gen.Uniform(1, 6);
  for (size_t s = 0; s != segments; ++s) {
    WriteSegment(*writer, gen, RandomShape(gen), next_id);
  }
  const auto reader = writer->GetSnapshot();
  auto inputs = Segments(reader);
  if (inputs.empty()) {
    GTEST_SKIP() << "every document was deleted";
  }
  std::shuffle(inputs.begin(), inputs.end(), std::mt19937_64{GetParam()});
  SCOPED_TRACE(
    absl::StrCat("seed ", GetParam(), ", ", inputs.size(), " input segments"));

  const auto expected = ExpectedMerge(inputs);
  const auto out = MemoryDir();
  bool flushed = false;
  const auto merged = MergeAll(out, inputs, flushed);
  ASSERT_EQ(expected.docs != 0, flushed);
  if (!flushed) {
    return;
  }
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ(merged->Docs(), merged->LiveDocs());
  EXPECT_EQ("", FirstDifference(expected, Dump(*merged)));
}

INSTANTIATE_TEST_SUITE_P(seeds, MergeOracleTest,
                         ::testing::Range<uint64_t>(0, 24));

class ParallelMergeOracleTest
  : public ::testing::TestWithParam<std::tuple<uint64_t, size_t>> {};

TEST_P(ParallelMergeOracleTest, RandomSegmentSets) {
  const auto [seed, threads] = GetParam();
  Generator gen{seed};
  const auto dir = MemoryDir();
  auto writer = MakeWriter(dir);
  size_t next_id = 0;
  const auto segments = gen.Uniform(1, 6);
  for (size_t s = 0; s != segments; ++s) {
    WriteSegment(*writer, gen, RandomShape(gen), next_id);
  }
  const auto reader = writer->GetSnapshot();
  auto inputs = Segments(reader);
  if (inputs.empty()) {
    GTEST_SKIP() << "every document was deleted";
  }
  std::shuffle(inputs.begin(), inputs.end(), std::mt19937_64{seed});
  SCOPED_TRACE(absl::StrCat("seed ", seed, ", ", threads, " threads, ",
                            inputs.size(), " input segments"));

  const auto expected = ExpectedMerge(inputs);
  for (const bool shuffled : {false, true}) {
    SCOPED_TRACE(shuffled ? "shuffled" : "scheduled");
    const ShuffledUnits shuffle{shuffled};
    const auto out = MemoryDir();
    bool flushed = false;
    const auto merged = MergeAll(out, inputs, flushed, threads);
    ASSERT_EQ(expected.docs != 0, flushed);
    if (!flushed) {
      continue;
    }
    ASSERT_NE(nullptr, merged);
    EXPECT_EQ("", FirstDifference(expected, Dump(*merged)));
  }
}

INSTANTIATE_TEST_SUITE_P(seeds, ParallelMergeOracleTest,
                         ::testing::Combine(::testing::Range<uint64_t>(0, 24),
                                            ::testing::Values(2, 8)));

uint64_t Fnv1a(std::string_view text) {
  uint64_t hash = 14695981039346656037ULL;
  for (const auto c : text) {
    hash ^= static_cast<uint8_t>(c);
    hash *= 1099511628211ULL;
  }
  return hash;
}

struct GoldenCase {
  uint64_t seed;
  uint64_t content;
};

constexpr GoldenCase kGoldenCases[] = {
  {101, 0xa323555c28b50a15ULL},
  {202, 0x95362bbe8721b0f6ULL},
  {303, 0x73029a66f17f9c33ULL},
  {404, 0x5b9e2bddbfe5ce3cULL},
};

TEST(MergeGoldenTest, MergedContentMatchesTheRecording) {
  const bool print = std::getenv("SDB_PRINT_MERGE_GOLDEN") != nullptr;
  for (const auto& golden : kGoldenCases) {
    SCOPED_TRACE(golden.seed);
    Generator gen{golden.seed};
    const auto dir = MemoryDir();
    auto writer = MakeWriter(dir);
    size_t next_id = 0;
    for (size_t s = 0; s != 4; ++s) {
      WriteSegment(*writer, gen, RandomShape(gen), next_id);
    }
    const auto reader = writer->GetSnapshot();
    const auto inputs = Segments(reader);
    ASSERT_FALSE(inputs.empty());

    const auto out = MemoryDir();
    bool flushed = false;
    const auto merged = MergeAll(out, inputs, flushed);
    ASSERT_TRUE(flushed);
    ASSERT_NE(nullptr, merged);
    const auto content = Fnv1a(Describe(Dump(*merged)));
    if (print) {
      std::fprintf(stderr, "  {%llu, 0x%016llxULL},\n",
                   static_cast<unsigned long long>(golden.seed),
                   static_cast<unsigned long long>(content));
    }
    EXPECT_EQ(golden.content, content);
  }
}

TEST(MergeGoldenTest, ParallelMergesMatchTheRecording) {
  for (const auto& golden : kGoldenCases) {
    Generator gen{golden.seed};
    const auto dir = MemoryDir();
    auto writer = MakeWriter(dir);
    size_t next_id = 0;
    for (size_t s = 0; s != 4; ++s) {
      WriteSegment(*writer, gen, RandomShape(gen), next_id);
    }
    const auto reader = writer->GetSnapshot();
    const auto inputs = Segments(reader);
    ASSERT_FALSE(inputs.empty());
    for (const size_t threads : {2, 4, 16}) {
      SCOPED_TRACE(
        absl::StrCat("seed ", golden.seed, ", ", threads, " threads"));
      const auto out = MemoryDir();
      bool flushed = false;
      const auto merged = MergeAll(out, inputs, flushed, threads);
      ASSERT_TRUE(flushed);
      ASSERT_NE(nullptr, merged);
      EXPECT_EQ(golden.content, Fnv1a(Describe(Dump(*merged))));
    }
  }
}

uint64_t ScoredMergeBytes(std::span<const irs::SegmentView* const> inputs,
                          size_t threads = 1) {
  const auto field_options =
    tests::FieldOptions(SketchedColumns, DEFAULT_ROW_GROUP_SIZE);
  const irs::BM25 bm25;
  const irs::SegmentWriterOptions options{
    .scorer = &bm25,
    .field_options = field_options.get(),
  };
  const auto out = MemoryDir();
  const auto merged = MergeInto(out, inputs, options, threads);
  EXPECT_NE(nullptr, merged);
  if (!merged) {
    return 0;
  }
  auto files = irs::SegmentFileNames(merged->Base().Files());
  std::ranges::sort(files);
  std::string bytes;
  for (const auto& file : files) {
    if (file.ends_with(".col") || file.ends_with(".seg")) {
      continue;
    }
    EXPECT_TRUE(out.Has(file)) << file;
    bytes += irs::ViewCast<char>(irs::bytes_view{out.ReadWhole(file)});
  }
  const auto meta = out.ReadMeta(irs::FileName(merged->Base().Id()));
  const auto index =
    irs::format_utils::Serialized([&](duckdb::BinarySerializer& serializer) {
      irs::WriteSegmentIndex(serializer, meta);
    });
  bytes += irs::format_utils::View(index);
  return Fnv1a(bytes);
}

TEST(MergeGoldenTest, ScoredMergeBytesDoNotDependOnTheExecutor) {
  for (const uint64_t seed : {101, 202, 303, 404}) {
    SCOPED_TRACE(seed);
    Generator gen{seed};
    const auto dir = MemoryDir();
    auto writer = MakeWriter(dir);
    size_t next_id = 0;
    for (size_t s = 0; s != 4; ++s) {
      WriteSegment(*writer, gen, RandomShape(gen), next_id);
    }
    const auto reader = writer->GetSnapshot();
    const auto inputs = Segments(reader);
    ASSERT_FALSE(inputs.empty());
    const auto bytes = ScoredMergeBytes(inputs);
    for (const uint64_t shuffle : {1, 2, 3}) {
      const ShuffledUnits shuffled;
      EXPECT_EQ(bytes, ScoredMergeBytes(inputs, 4)) << shuffle;
    }
  }
}

}  // namespace
